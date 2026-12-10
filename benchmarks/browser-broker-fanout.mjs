import { performance } from 'node:perf_hooks'

import {
  NATS_BROWSER_BROKER_PROTOCOL,
  NATS_BROWSER_BROKER_PROTOCOL_VERSION,
  createBrowserBrokerWorker,
} from '../packages/browser-broker/dist/index.js'
import { createSessionRegistry } from '../packages/session/dist/index.js'

function argument(name, fallback) {
  const prefix = `--${name}=`
  return process.argv.find((value) => value.startsWith(prefix))?.slice(prefix.length) ?? fallback
}

function positiveIntegers(name, fallback) {
  const values = argument(name, fallback).split(',').map(Number)
  if (values.length === 0 || values.some((value) => !Number.isSafeInteger(value) || value <= 0)) {
    throw new TypeError(`--${name} must be a comma-separated list of positive integers`)
  }
  return values
}

const tabCounts = positiveIntegers('tabs', '10,100,500')
const deliveries = positiveIntegers('deliveries', '10000')[0]
const telemetry = argument('telemetry', 'off') === 'on'
const envelope = { protocol: NATS_BROWSER_BROKER_PROTOCOL, version: NATS_BROWSER_BROKER_PROTOCOL_VERSION }
const identity = { tenant: 'benchmark', authenticationContext: 'benchmark-v1' }
const descriptor = { key: 'fanout', contract: 'fanout:v1' }
const payload = new TextEncoder().encode('x'.repeat(64))

// A tab that acknowledges every batch as soon as the worker posts it.
class FakeTabPort {
  onmessage = null
  onmessageerror = null
  #nextRequestId = 1
  #waiting = new Map()
  #onAck

  constructor(onAck) {
    this.#onAck = onAck
  }

  start() {}
  close() {}

  postMessage(message) {
    if (message.type === 'result') {
      const waiter = this.#waiting.get(message.requestId)
      if (waiter) {
        this.#waiting.delete(message.requestId)
        if (message.ok) waiter.resolve(message.result)
        else waiter.reject(new Error(message.error.message))
      } else {
        this.#onAck()
      }
      return
    }
    if (message.type === 'batch') {
      this.#dispatch({
        type: 'ack',
        requestId: this.#nextRequestId++,
        subscriptionId: message.subscriptionId,
        batchId: message.batchId,
        cursor: message.items.at(-1).cursor,
      })
    }
  }

  send(command) {
    const requestId = this.#nextRequestId++
    return new Promise((resolve, reject) => {
      this.#waiting.set(requestId, { resolve, reject })
      this.#dispatch({ ...command, requestId })
    })
  }

  #dispatch(command) {
    this.onmessage({ data: { ...envelope, ...command } })
  }
}

async function run(tabs) {
  let accept
  const sessions = createSessionRegistry()
  const host = createBrowserBrokerWorker({
    sessions,
    sweepIntervalMs: 0,
    maxTabQueueItems: 1_000_000,
    maxTabQueueBytes: 1 << 30,
    maxRetainedItems: 16,
    ...(telemetry ? { telemetry: { record: () => undefined } } : {}),
    createSource: () => (next) => {
      accept = next
      return { ready: Promise.resolve(), closed: new Promise(() => undefined), close: async () => {} }
    },
  })
  let acked = 0
  let target = 0
  let release
  const onAck = () => {
    acked += 1
    if (acked === target) release()
  }
  const ports = []
  for (let index = 0; index < tabs; index += 1) {
    const port = new FakeTabPort(onAck)
    host.connect(port)
    await port.send({
      type: 'hello',
      identity,
      credentialRevision: 1,
      credentials: new ArrayBuffer(0),
    })
    await port.send({
      type: 'attach',
      subscriptionId: 'subscription-1',
      source: descriptor,
      reattach: false,
    })
    ports.push(port)
  }

  const startedAt = performance.now()
  for (let sequence = 1; sequence <= deliveries; sequence += 1) {
    target = acked + tabs
    const settled = new Promise((resolve) => {
      release = resolve
    })
    await accept({ data: payload, cursor: { stream: 'BENCHMARK', sequence } })
    await settled
  }
  const durationMs = performance.now() - startedAt

  const stats = host.inspect()
  if (stats.subscriptionCount !== tabs || stats.queuedItems !== 0 || acked !== tabs * deliveries) {
    throw new Error(`Benchmark did not drain every delivery: ${JSON.stringify(stats)}`)
  }
  await host.close()
  await sessions.close()
  return {
    tabs,
    deliveries,
    telemetry,
    durationMs,
    nsPerDelivery: Math.round((durationMs * 1e6) / deliveries),
    nsPerTabDelivery: Math.round((durationMs * 1e6) / (deliveries * tabs)),
  }
}

const results = []
for (const tabs of tabCounts) results.push(await run(tabs))

process.stdout.write(
  `${JSON.stringify({
    schemaVersion: 1,
    suite: 'natsail-browser-broker-fanout',
    generatedAt: new Date().toISOString(),
    runtime: { node: process.version, platform: process.platform, architecture: process.arch },
    results,
  })}\n`
)
