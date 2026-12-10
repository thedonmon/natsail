import assert from 'node:assert/strict'
import { writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { gzipSync } from 'node:zlib'
import { build } from 'vite'

// Gzipped NATSail code, including workspace dependencies but excluding host libraries/transports.
// Each budget sits about 10% above the measured size. It is an alarm for a real regression, such as
// a dependency or a whole module leaking into a bundle, not a limit for ordinary feature growth.
// When a feature crosses one, raise it to about 10% above the new size in the same change. The
// tree-shaking assertions below are the precise guards.
const budgets = {
  '@natsail/core': 13_200,
  '@natsail/checkpoints': 1_600,
  '@natsail/session': 6_600,
  '@natsail/jetstream': 32_300,
  '@natsail/react': 23_800,
  '@natsail/rxjs': 11_200,
  '@natsail/effect': 25_000,
  '@natsail/browser-broker': 13_200,
  '@natsail/opentelemetry': 700,
}

export async function verifyConsumerBundles(consumerRoot) {
  const measurements = []
  async function bundle(name, entrySource, limit) {
    const entry = join(consumerRoot, 'bundle-entry.js')
    await writeFile(entry, entrySource)
    const result = await build({
      configFile: false,
      root: consumerRoot,
      logLevel: 'silent',
      build: {
        write: false,
        minify: 'esbuild',
        lib: { entry, formats: ['es'] },
        rollupOptions: {
          external: (id) =>
            !id.startsWith('.') && !id.startsWith('/') && !id.startsWith('@natsail/'),
          output: { inlineDynamicImports: true },
        },
      },
    })
    const outputs = (Array.isArray(result) ? result : [result]).flatMap((item) => item.output)
    const code = outputs
      .filter((item) => item.type === 'chunk')
      .map((item) => item.code)
      .join('\n')
    assert(code.length > 0, `${name} must produce a consumer bundle`)
    const gzipBytes = gzipSync(code).byteLength
    assert(gzipBytes <= limit, `${name}: ${gzipBytes} gzip bytes exceeds the ${limit} byte budget`)
    measurements.push({ name, gzipBytes, budgetBytes: limit })
    console.log(`Consumer bundle ${name}: ${gzipBytes}/${limit} gzip bytes`)
    return { code, outputs }
  }

  const packages = {}
  for (const [name, budget] of Object.entries(budgets)) {
    packages[name] = await bundle(name, `export * from '${name}'\n`, budget)
  }
  assert(
    packages['@natsail/jetstream'].code.includes('Cannot reset JetStream consumer'),
    'The JetStream bundle must carry consumer resets'
  )
  for (const name of ['@natsail/react', '@natsail/effect']) {
    assert(
      !packages[name].code.includes('Cannot reset JetStream consumer'),
      `${name} retained the JetStream processor reset controller`
    )
  }
  for (const name of ['@natsail/react', '@natsail/rxjs', '@natsail/effect']) {
    assert(
      !packages[name].code.includes('JetStreamKvBucketNotFoundError') &&
        !packages[name].code.includes('Nats-Marker-Reason'),
      `${name} retained KV session code`
    )
  }
  assert(
    packages['@natsail/jetstream'].code.includes('does not allow direct get'),
    'The JetStream bundle must carry loadEarlierJetStreamMessages'
  )
  for (const name of ['@natsail/react', '@natsail/rxjs', '@natsail/effect']) {
    assert(
      !packages[name].code.includes('does not allow direct get'),
      `${name} retained loadEarlierJetStreamMessages`
    )
  }
  assert(
    packages['@natsail/jetstream'].code.includes('Nats-Consumer-Stalled'),
    'The JetStream bundle must carry the brokered push consumer reader'
  )
  for (const name of ['@natsail/react', '@natsail/rxjs', '@natsail/effect']) {
    assert(
      !packages[name].code.includes('Nats-Consumer-Stalled'),
      `${name} retained brokered JetStream code`
    )
  }
  const codecs = await bundle(
    'core/codecs-only',
    "export { natsCodecs } from '@natsail/core'\n",
    400
  )
  assert(
    !codecs.code.includes('NatsRuntimeShutdownTimeoutError'),
    'Codec-only import retained the runtime'
  )
  assert(
    !codecs.outputs.some((item) => item.type === 'chunk' && item.imports.length > 0),
    'Codec-only import pulled in a dependency'
  )
  const runtime = await bundle(
    'core/runtime-only',
    "export { createNatsRuntime } from '@natsail/core'\n",
    9_200
  )
  assert(
    !runtime.code.includes('NatsSubjectTemplateError'),
    'Runtime-only import retained subject templates'
  )
  assert(
    !runtime.code.includes('NatsRequestManyReuseError') &&
      !runtime.code.includes('natsail.core.request.responses'),
    'Runtime-only import retained requestMany'
  )
  assert(
    !runtime.outputs.some(
      (item) =>
        item.type === 'chunk' &&
        item.imports.some((id) => /jetstream|react|rxjs|effect|opentelemetry/.test(id))
    ),
    'Core imported an optional integration'
  )
  return measurements
}
