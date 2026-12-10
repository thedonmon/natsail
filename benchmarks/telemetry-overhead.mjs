import { registerHooks } from 'node:module'
import { performance } from 'node:perf_hooks'

// Replace only the nats.js client factory so deliveries come from memory, not a server.
const realJetStream = import.meta.resolve('@nats-io/jetstream')
const fakeJetStream = `data:text/javascript,${encodeURIComponent(
  `export * from ${JSON.stringify(realJetStream)}\n` +
    'export const jetstream = (connection) => globalThis.__natsailBenchmarkJetStream(connection)\n'
)}`
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === '@nats-io/jetstream' && context.parentURL?.includes('/jetstream/dist/')) {
      return { url: fakeJetStream, shortCircuit: true }
    }
    return nextResolve(specifier, context)
  },
})

const { createNatsailTelemetryReporter, NATS_RUNTIME_ADAPTER } =
  await import('../packages/core/dist/index.js')
const { consumeJetStream } = await import('../packages/jetstream/dist/index.js')

function argument(name, fallback) {
  const prefix = `--${name}=`
  return process.argv.find((value) => value.startsWith(prefix))?.slice(prefix.length) ?? fallback
}

function positiveInteger(name, fallback) {
  const value = Number(argument(name, fallback))
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError(`--${name} must be a positive integer`)
  }
  return value
}

const messageCount = positiveInteger('messages', '200000')
const iterations = positiveInteger('iterations', '7')

function fakeMessages(count) {
  const messages = Array.from({ length: count }, (_, index) => ({
    data: new Uint8Array(0),
    info: {
      stream: 'BENCHMARK',
      streamSequence: index + 1,
      deliverySequence: index + 1,
      pending: count - index - 1,
    },
    redelivered: false,
    subject: 'benchmark.events',
  }))
  let release
  const closed = new Promise((resolve) => {
    release = resolve
  })
  return {
    async *[Symbol.asyncIterator]() {
      yield* messages
    },
    close: async () => release(),
    closed: async () => null,
    status: async function* () {
      await closed
    },
  }
}

function installClient(count, initialPending) {
  globalThis.__natsailBenchmarkJetStream = () => ({
    consumers: {
      get: async () => ({
        info: async () => ({ num_pending: initialPending }),
        consume: async () => fakeMessages(count),
        delete: async () => true,
      }),
    },
  })
}

const sinks = {
  'no-sink': () => ({ sink: undefined, events: () => 0 }),
  'no-op-sink': () => ({ sink: { record: () => undefined }, events: () => 0 }),
  'counting-sink': () => {
    let events = 0
    return {
      sink: {
        record: () => {
          events += 1
        },
      },
      events: () => events,
    }
  },
  'counting-sink-with-attributes': () => {
    let events = 0
    return {
      sink: {
        record: () => {
          events += 1
        },
      },
      attributes: { service: 'benchmark', region: 'local' },
      events: () => events,
    }
  },
}

function runtimeWith(telemetry) {
  return {
    [NATS_RUNTIME_ADAPTER]: {
      manage: (create) => create(),
      reportDiagnostic: () => undefined,
      telemetry,
    },
    connection: async () => ({}),
  }
}

async function runOnce(kind, sinkName) {
  const { sink, attributes, events } = sinks[sinkName]()
  const telemetry = createNatsailTelemetryReporter({
    ...(sink === undefined ? {} : { sink }),
    ...(attributes === undefined ? {} : { attributes }),
  })
  installClient(messageCount, kind === 'replay' ? messageCount : 0)
  let handled = 0
  const startedAt = performance.now()
  const lease = consumeJetStream(
    runtimeWith(telemetry),
    { stream: 'BENCHMARK', filter: 'benchmark.>', start: 'all', decode: () => undefined },
    () => {
      handled += 1
    }
  )
  await lease.closed
  const elapsedMs = performance.now() - startedAt
  if (handled !== messageCount) throw new Error(`Handled ${handled} of ${messageCount}`)
  return { nsPerDelivery: (elapsedMs * 1e6) / messageCount, events: events() }
}

function median(values) {
  const sorted = [...values].sort((left, right) => left - right)
  return sorted[Math.floor(sorted.length / 2)]
}

const results = []
for (const kind of ['replay', 'live']) {
  for (const sinkName of Object.keys(sinks)) await runOnce(kind, sinkName)
  const samples = Object.fromEntries(Object.keys(sinks).map((name) => [name, []]))
  const events = {}
  for (let iteration = 0; iteration < iterations; iteration += 1) {
    for (const sinkName of Object.keys(sinks)) {
      const sample = await runOnce(kind, sinkName)
      samples[sinkName].push(sample.nsPerDelivery)
      events[sinkName] = sample.events
    }
  }
  for (const sinkName of Object.keys(sinks)) {
    results.push({
      kind,
      sink: sinkName,
      messages: messageCount,
      iterations,
      medianNsPerDelivery: Math.round(median(samples[sinkName])),
      minimumNsPerDelivery: Math.round(Math.min(...samples[sinkName])),
      eventsPerDelivery: events[sinkName] / messageCount,
    })
  }
}

process.stdout.write(
  `${JSON.stringify({
    schemaVersion: 1,
    suite: 'natsail-telemetry-overhead',
    runtime: { node: process.version, platform: process.platform, architecture: process.arch },
    results,
  })}\n`
)
