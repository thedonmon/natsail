import { performance } from 'node:perf_hooks'

import { createNatsRuntime, natsCodecs } from '../packages/core/dist/index.js'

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
const iterations = positiveInteger('iterations', '5')

const encodedPayload = natsCodecs.text.encode('benchmark-payload')

function createUnboundedMessages(count) {
  const messages = Array.from({ length: count }, () => ({
    subject: 'benchmark.events',
    data: encodedPayload,
  }))
  return {
    async *[Symbol.asyncIterator]() {
      yield* messages
    },
    closed: Promise.resolve(),
    isClosed: () => false,
    unsubscribe: () => undefined,
    drain: async () => undefined,
    getPending: () => 0,
  }
}

function createUnboundedConnection(count) {
  let closed = false
  return {
    subscribe: () => createUnboundedMessages(count),
    getServer: () => 'benchmark:4222',
    status: async function* () {},
    isClosed: () => closed,
    closed: () => new Promise(() => undefined),
    close: async () => {
      closed = true
    },
    drain: async () => {
      closed = true
    },
  }
}

async function runUnboundedOnce() {
  const connection = createUnboundedConnection(messageCount)
  const runtime = createNatsRuntime({ connect: async () => connection })
  let handled = 0
  const startedAt = performance.now()
  const lease = runtime.subscribe(
    { subject: 'benchmark.events', codec: natsCodecs.text },
    () => {
      handled += 1
    }
  )
  await lease.closed
  const elapsedMs = performance.now() - startedAt
  await runtime.close()
  if (handled !== messageCount) {
    throw new Error(`Handled ${handled} of ${messageCount}`)
  }
  return { elapsedMs, nsPerMessage: (elapsedMs * 1e6) / messageCount }
}

function createBoundedConnection(count) {
  let closed = false
  const messages = Array.from({ length: count }, () => ({
    subject: 'benchmark.events',
    data: encodedPayload,
  }))
  return {
    subscribe: (_subject, opts) => {
      let resolveClosed
      const sub = {
        closed: new Promise((resolve) => {
          resolveClosed = resolve
        }),
        isClosed: () => false,
        unsubscribe: () => resolveClosed(),
        drain: async () => resolveClosed(),
        getPending: () => 0,
      }
      queueMicrotask(() => {
        for (let i = 0; i < messages.length; i += 1) {
          opts.callback(null, messages[i])
        }
        resolveClosed()
      })
      return sub
    },
    getServer: () => 'benchmark:4222',
    status: async function* () {},
    isClosed: () => closed,
    closed: () => new Promise(() => undefined),
    close: async () => {
      closed = true
    },
    drain: async () => {
      closed = true
    },
  }
}

async function runBoundedOnce() {
  const connection = createBoundedConnection(messageCount)
  const runtime = createNatsRuntime({ connect: async () => connection })
  let handled = 0
  const startedAt = performance.now()
  const lease = runtime.subscribe(
    {
      subject: 'benchmark.events',
      codec: natsCodecs.text,
      maxPending: messageCount,
      overflow: 'drop-oldest',
    },
    () => {
      handled += 1
    }
  )
  await lease.closed
  const elapsedMs = performance.now() - startedAt
  await runtime.close()
  if (handled !== messageCount) {
    throw new Error(`Handled ${handled} of ${messageCount}`)
  }
  return { elapsedMs, nsPerMessage: (elapsedMs * 1e6) / messageCount }
}

function median(values) {
  const sorted = [...values].sort((left, right) => left - right)
  return sorted[Math.floor(sorted.length / 2)]
}

async function measure(scenario, runOnce) {
  await runOnce()
  const samples = []
  for (let iteration = 0; iteration < iterations; iteration += 1) {
    const sample = await runOnce()
    samples.push(sample.nsPerMessage)
  }
  return {
    scenario,
    messages: messageCount,
    iterations,
    samplesNsPerMessage: samples.map((value) => Math.round(value)),
    medianNsPerMessage: Math.round(median(samples)),
    minimumNsPerMessage: Math.round(Math.min(...samples)),
    maximumNsPerMessage: Math.round(Math.max(...samples)),
  }
}

const results = [
  await measure('unbounded-sync', runUnboundedOnce),
  await measure('bounded-sync', runBoundedOnce),
]

process.stdout.write(
  `${JSON.stringify({
    schemaVersion: 1,
    suite: 'natsail-core-subscription-loop',
    runtime: { node: process.version, platform: process.platform, architecture: process.arch },
    results,
  })}\n`
)
