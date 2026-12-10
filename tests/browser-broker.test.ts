import { describe, expect, it, vi } from 'vitest'

import {
  BrowserBrokerResumeRequiredError,
  createBrowserBrokerClient,
  createBrowserBrokerWorker,
  createSharedWorkerConnector,
  createTabLocalBrokerConnector,
  NATS_BROWSER_BROKER_PROTOCOL,
  NATS_BROWSER_BROKER_PROTOCOL_VERSION,
  type BrowserBrokerBatchMessage,
  type BrowserBrokerCommand,
  type BrowserBrokerCredentialSnapshot,
  type BrowserBrokerCursor,
  type BrowserBrokerDelivery,
  type BrowserBrokerErrorCode,
  type BrowserBrokerMessage,
  type BrowserBrokerResult,
  type BrowserBrokerSourceContext,
  type BrowserBrokerSourceFactory,
  type BrowserBrokerStateMessage,
  type BrowserBrokerWorkerHost,
} from '@natsail/browser-broker'
import type { NatsailTelemetryEvent, SubscriptionLease } from '@natsail/core'
import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  type ResumableReducedState,
  type SessionDefinition,
  type SessionRegistry,
} from '@natsail/session'

const identity = { tenant: 'tenant-a', authenticationContext: 'browser-user-v1' }
const descriptor = { key: 'conversation', contract: 'conversation-events:v1' }
const encoder = new TextEncoder()
const decoder = new TextDecoder()

function cursor(sequence: number): BrowserBrokerCursor {
  return { stream: 'PRIVATE_STREAM', epoch: 'epoch-1', sequence }
}

function connector(host: BrowserBrokerWorkerHost) {
  return () => {
    const channel = new MessageChannel()
    host.connect(channel.port1)
    return channel.port2
  }
}

function credentials(revision = 1): BrowserBrokerCredentialSnapshot {
  return { revision, bytes: encoder.encode(`credential-${revision}`) }
}

function controlledSource() {
  const contexts: BrowserBrokerSourceContext[] = []
  const accepts: Array<(delivery: BrowserBrokerDelivery) => Promise<void>> = []
  let opens = 0
  let closes = 0

  const factory: BrowserBrokerSourceFactory = (context) => {
    contexts.push(context)
    return (accept) => {
      opens += 1
      accepts.push(accept)
      let resolveClosed!: () => void
      const closed = new Promise<void>((resolve) => {
        resolveClosed = resolve
      })
      return {
        ready: Promise.resolve(),
        closed,
        close: async () => {
          closes += 1
          resolveClosed()
        },
      } satisfies SubscriptionLease
    }
  }

  return {
    factory,
    contexts,
    get opens() {
      return opens
    },
    get closes() {
      return closes
    },
    emit: (source: number, value: string, activeCursor?: BrowserBrokerCursor) =>
      accepts[source]!({
        data: encoder.encode(value),
        ...(activeCursor === undefined ? {} : { cursor: activeCursor }),
      }),
    deliver: (source: number, delivery: unknown) =>
      accepts[source]!(delivery as BrowserBrokerDelivery),
  }
}

function createHost(
  source: ReturnType<typeof controlledSource>,
  options: Parameters<typeof createBrowserBrokerWorker>[0] = {
    sessions: createSessionRegistry(),
    createSource: source.factory,
  }
) {
  return createBrowserBrokerWorker({
    ...options,
    sweepIntervalMs: options.sweepIntervalMs ?? 0,
  })
}

async function closeAll(
  clients: Array<{ close(): Promise<void> }>,
  hosts: BrowserBrokerWorkerHost[],
  sessions: SessionRegistry[]
) {
  await Promise.all(clients.map((client) => client.close()))
  await Promise.all(hosts.map((host) => host.close()))
  await Promise.all(sessions.map((registry) => registry.close()))
}

const protocolEnvelope = {
  protocol: NATS_BROWSER_BROKER_PROTOCOL,
  version: NATS_BROWSER_BROKER_PROTOCOL_VERSION,
}

function credentialBuffer(revision = 1): ArrayBuffer {
  return encoder.encode(`credential-${revision}`).slice().buffer
}

const settle = () => new Promise<void>((resolve) => setTimeout(resolve, 0))

// Like a subject, a key reaches every open lease: the shared source and any private ones.
function keyedSource(options: { readonly rejectCredentialUpdates?: boolean } = {}) {
  interface OpenLease {
    readonly accept: (delivery: BrowserBrokerDelivery) => Promise<void>
    readonly fail: (error: Error) => void
  }
  const live = new Map<string, Set<OpenLease>>()
  const open = (key: string) => [...(live.get(key) ?? [])]
  const failingStarts = new Map<string, BrowserBrokerDelivery>()
  const deferredStarts = new Map<string, Promise<void>>()
  const heldCloses = new Map<string, Promise<void>>()
  let starts = 0
  let closes = 0
  const factory: BrowserBrokerSourceFactory = (context) => {
    if (options.rejectCredentialUpdates) {
      context.credentials.subscribe(() => {
        throw new Error('credentials rejected')
      })
    }
    return (accept) => {
      starts += 1
      const key = context.descriptor.key
      let resolveClosed!: () => void
      let rejectClosed!: (error: Error) => void
      const closed = new Promise<void>((resolve, reject) => {
        resolveClosed = resolve
        rejectClosed = reject
      })
      const lease: OpenLease = {
        accept,
        fail: (error) => {
          live.get(key)?.delete(lease)
          rejectClosed(error)
        },
      }
      live.set(key, (live.get(key) ?? new Set()).add(lease))
      const close = async () => {
        closes += 1
        live.get(key)?.delete(lease)
        const held = heldCloses.get(key)
        heldCloses.delete(key)
        await held
        resolveClosed()
      }
      const ready = deferredStarts.get(key)
      deferredStarts.delete(key)
      if (ready) return { ready, closed, close }
      const delivery = failingStarts.get(key)
      if (delivery === undefined) return { ready: Promise.resolve(), closed, close }
      failingStarts.delete(key)
      void accept(delivery)
      return { ready: Promise.reject(new Error('source did not open')), closed, close }
    }
  }
  return {
    factory,
    get starts() {
      return starts
    },
    get closes() {
      return closes
    },
    emit: async (key: string, data: Uint8Array, activeCursor: BrowserBrokerCursor) => {
      await Promise.all(open(key).map((lease) => lease.accept({ data, cursor: activeCursor })))
    },
    fail: (key: string) => {
      for (const lease of open(key)) lease.fail(new Error('upstream failed'))
    },
    /** The next start of this source delivers one item and then fails to become ready. */
    failNextStart: (key: string, delivery: BrowserBrokerDelivery) => {
      failingStarts.set(key, delivery)
    },
    /** The next start of this source becomes ready only when the test settles it. */
    deferNextStart: (key: string) => {
      let resolve!: () => void
      let reject!: (error: Error) => void
      deferredStarts.set(
        key,
        new Promise<void>((resolvePromise, rejectPromise) => {
          resolve = resolvePromise
          reject = rejectPromise
        })
      )
      return { resolve, reject }
    },
    /** The next close of this source's lease finishes only when released. */
    holdNextClose: (key: string) => {
      let release!: () => void
      heldCloses.set(
        key,
        new Promise<void>((resolve) => {
          release = resolve
        })
      )
      return release
    },
  }
}

interface FakeTab {
  readonly port: MessagePort
  readonly results: BrowserBrokerResult[]
  readonly states: BrowserBrokerStateMessage[]
  /** Batches received and not yet acknowledged, by subscription. */
  readonly batches: Map<string, BrowserBrokerBatchMessage[]>
  /** When set, the worker's next post to this tab throws, as a closed port does. */
  broken: boolean
  /** Breaks the port at the first post this predicate matches. */
  failOn?: (message: BrowserBrokerMessage) => boolean
  /** Throws for posts this predicate matches without breaking the port. */
  throwOn?: (message: BrowserBrokerMessage) => boolean
  post(data: unknown): void
  send(command: Record<string, unknown>): Promise<BrowserBrokerResult>
  hello(revision?: number): Promise<BrowserBrokerResult>
  attach(subscriptionId: string, key: string): Promise<BrowserBrokerResult>
}

// A tab speaking the raw protocol to a real worker host through a synchronous fake port.
function fakeTab(host: BrowserBrokerWorkerHost): FakeTab {
  let nextRequestId = 1
  const waiting = new Map<number, (result: BrowserBrokerResult) => void>()
  const tab: FakeTab = {
    results: [],
    states: [],
    batches: new Map(),
    broken: false,
    port: {
      onmessage: null,
      onmessageerror: null,
      start: () => undefined,
      close: () => undefined,
      postMessage: (message: BrowserBrokerMessage) => {
        if (tab.failOn?.(message)) tab.broken = true
        if (tab.broken) throw new Error('The tab port is closed')
        if (tab.throwOn?.(message)) throw new Error('The message could not be cloned')
        if (message.type === 'result') {
          tab.results.push(message)
          waiting.get(message.requestId)?.(message)
          waiting.delete(message.requestId)
        } else if (message.type === 'batch') {
          const pending = tab.batches.get(message.subscriptionId) ?? []
          tab.batches.set(message.subscriptionId, [...pending, message])
        } else {
          tab.states.push(message)
          if (message.state === 'resume-required') tab.batches.delete(message.subscriptionId)
        }
      },
    } as unknown as MessagePort,
    post: (data) => tab.port.onmessage!.call(tab.port, { data } as MessageEvent),
    send: (command) => {
      const requestId = nextRequestId++
      return new Promise((resolve) => {
        waiting.set(requestId, resolve)
        tab.post({ ...protocolEnvelope, requestId, ...command })
      })
    },
    hello: (revision = 1) =>
      tab.send({
        type: 'hello',
        identity,
        credentialRevision: revision,
        credentials: credentialBuffer(revision),
      }),
    attach: (subscriptionId, key) =>
      tab.send({
        type: 'attach',
        subscriptionId,
        source: { key, contract: 'events:v1' },
        reattach: false,
      }),
  }
  host.connect(tab.port)
  return tab
}

// Acknowledges every batch until the worker has nothing left to send, counting what it held.
async function drainQueues(tabs: readonly FakeTab[]) {
  let queuedItems = 0
  let queuedBytes = 0
  for (const tab of tabs) {
    for (const subscriptionId of [...tab.batches.keys()]) {
      const next = () => tab.batches.get(subscriptionId)?.shift()
      for (let batch = next(); batch; batch = next()) {
        queuedItems += batch.items.length
        for (const item of batch.items) queuedBytes += item.data.byteLength
        const result = await tab.send({
          type: 'ack',
          subscriptionId,
          batchId: batch.batchId,
          cursor: batch.items.at(-1)!.cursor,
        })
        expect(result).toMatchObject({ ok: true })
      }
    }
  }
  return { queuedItems, queuedBytes }
}

function seededRandom(seed: number): () => number {
  let state = seed >>> 0
  return () => {
    state = (state + 0x6d2b79f5) >>> 0
    let value = Math.imul(state ^ (state >>> 15), 1 | state)
    value ^= value + Math.imul(value ^ (value >>> 7), 61 | value)
    return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296
  }
}

interface QueueScenarioCoverage {
  resumeRequired: number
  sourceErrors: number
  closedMidFlush: number
  detachedWithQueue: number
  reconnects: number
  failedStartsWithQueue: number
  invalidatedWithQueue: number
  brokenOnAttachState: number
  brokenOnRetainedBatch: number
}

async function runQueueScenario(seed: number, coverage: QueueScenarioCoverage): Promise<void> {
  const random = seededRandom(seed)
  const pick = <T>(values: readonly T[]): T => values[Math.floor(random() * values.length)]!
  const maxTabQueueItems = 6
  let now = 0
  const source = keyedSource({ rejectCredentialUpdates: true })
  const sessions = createSessionRegistry()
  const telemetryEnabled = seed % 2 === 0
  const gauges = new Map<string, number>()
  const host = createBrowserBrokerWorker({
    sessions,
    createSource: source.factory,
    sweepIntervalMs: 0,
    clientTimeoutMs: 1_000,
    maxTabQueueItems,
    maxTabQueueBytes: 160,
    maxBatchItems: 2,
    maxBatchBytes: 64,
    maxRetainedItems: 4,
    telemetryClock: { now: () => now },
    ...(telemetryEnabled
      ? {
          telemetry: {
            record: (event: NatsailTelemetryEvent) => {
              if (event.type === 'gauge') gauges.set(event.name, event.value)
            },
          },
        }
      : {}),
  })
  const expectQueueGauges = () => {
    if (!telemetryEnabled) return
    const stats = host.inspect()
    expect({
      queuedItems: gauges.get('natsail.browser.broker.queue.depth') ?? 0,
      queuedBytes: gauges.get('natsail.browser.broker.queue.bytes') ?? 0,
    }).toEqual({ queuedItems: stats.queuedItems, queuedBytes: stats.queuedBytes })
  }
  const keys = ['alpha', 'beta']
  let revision = 1
  interface ModelTab {
    readonly tab: FakeTab
    readonly subscriptions: Map<string, string>
    readonly acked: Map<string, BrowserBrokerCursor>
  }
  let tabs: ModelTab[] = []
  const sequences = new Map<string, number>()
  let nextSubscription = 1
  const live = () => tabs.filter((model) => !model.tab.broken)
  const lagged = (model: ModelTab, subscriptionId: string) =>
    model.tab.states.some(
      (state) => state.subscriptionId === subscriptionId && state.state === 'resume-required'
    )

  const openTab = async (): Promise<ModelTab> => {
    const model: ModelTab = { tab: fakeTab(host), subscriptions: new Map(), acked: new Map() }
    expect(await model.tab.hello(revision)).toMatchObject({ ok: true })
    tabs.push(model)
    return model
  }
  const attach = async (
    model: ModelTab,
    key: string,
    subscriptionId = `subscription-${nextSubscription++}`,
    reattach = false
  ) => {
    const resumeAfter = model.acked.get(subscriptionId)
    const result = await model.tab.send({
      type: 'attach',
      subscriptionId,
      source: { key, contract: 'events:v1' },
      reattach,
      ...(resumeAfter === undefined ? {} : { resumeAfter }),
    })
    expect(result).toMatchObject({ ok: true })
    model.subscriptions.set(subscriptionId, key)
  }
  const nextCursor = (key: string): BrowserBrokerCursor => {
    const sequence = (sequences.get(key) ?? 0) + 1
    sequences.set(key, sequence)
    return { stream: key, sequence }
  }
  const emit = async (key: string, size: number) => {
    const next = nextCursor(key)
    await source.emit(key, new Uint8Array(size).fill(next.sequence % 256), next)
    await settle()
  }
  const holdsQueue = (model: ModelTab) =>
    [...model.tab.batches.values()].some((batches) => batches.length > 0)
  const checkpoint = async () => {
    now += 5_000
    for (const model of live()) {
      expect(await model.tab.send({ type: 'heartbeat' })).toMatchObject({ ok: true })
    }
    await settle()
    await host.sweepIdleClients()
    tabs = live()
    const subscribedKeys = tabs.flatMap((model) => [...model.subscriptions.values()])
    expect(host.inspect()).toMatchObject({
      tabCount: tabs.length,
      subscriptionCount: subscribedKeys.length,
    })
    // One shared source per key, plus one private source for each subscription its log could not serve.
    const { physicalSourceCount } = host.inspect()
    expect(physicalSourceCount).toBeGreaterThanOrEqual(new Set(subscribedKeys).size)
    expect(physicalSourceCount).toBeLessThanOrEqual(subscribedKeys.length)
    const counted = host.inspect()
    const recount = await drainQueues(tabs.map((model) => model.tab))
    expect({ queuedItems: counted.queuedItems, queuedBytes: counted.queuedBytes }).toEqual(recount)
    expect(host.inspect()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    expectQueueGauges()
  }

  for (let step = 0; step < 60; step += 1) {
    const roll = random()
    if (live().length === 0 || roll < 0.1) {
      await attach(await openTab(), pick(keys))
    } else {
      const model = pick(live())
      const subscriptionIds = [...model.subscriptions.keys()]
      if (roll < 0.36) {
        await emit(pick(keys), random() < 0.08 ? 80 : 1 + Math.floor(random() * 40))
      } else if (roll < 0.52) {
        const subscriptionId = [...model.tab.batches.keys()].find(
          (id) => (model.tab.batches.get(id)?.length ?? 0) > 0
        )
        const batch = subscriptionId && model.tab.batches.get(subscriptionId)!.shift()
        if (subscriptionId && batch) {
          const ackCursor = batch.items.at(-1)!.cursor!
          const result = await model.tab.send({
            type: 'ack',
            subscriptionId,
            batchId: batch.batchId,
            cursor: ackCursor,
          })
          expect(result).toMatchObject({ ok: true })
          model.acked.set(subscriptionId, ackCursor)
        }
      } else if (roll < 0.58) {
        const missing = keys.filter(
          (key) => ![...model.subscriptions.values()].includes(key)
        )
        if (missing.length > 0) await attach(model, pick(missing))
      } else if (roll < 0.64) {
        if (subscriptionIds.length > 0) {
          const subscriptionId = pick(subscriptionIds)
          if ((model.tab.batches.get(subscriptionId)?.length ?? 0) > 0) {
            coverage.detachedWithQueue += 1
          }
          const result = await model.tab.send({ type: 'detach', subscriptionId })
          expect(result).toMatchObject({ ok: true })
          model.subscriptions.delete(subscriptionId)
          model.tab.batches.delete(subscriptionId)
        }
      } else if (roll < 0.67) {
        expect(await model.tab.send({ type: 'close' })).toMatchObject({ ok: true })
        tabs = tabs.filter((candidate) => candidate !== model)
      } else if (roll < 0.71) {
        const before = host.inspect().tabCount
        model.tab.broken = true
        if (subscriptionIds.length > 0) {
          await emit(model.subscriptions.get(pick(subscriptionIds))!, 8)
        }
        if (host.inspect().tabCount < before) coverage.closedMidFlush += 1
      } else if (roll < 0.74) {
        source.fail(pick(keys))
        await settle()
      } else if (roll < 0.77) {
        if (subscriptionIds.length > 0) {
          const result = await model.tab.send({
            type: 'restart',
            subscriptionId: pick(subscriptionIds),
          })
          expect(result).toMatchObject({ ok: true })
        }
      } else if (roll < 0.82) {
        // The source restarts, delivers to every subscriber, then never becomes ready.
        const key = pick(keys)
        if (![...model.subscriptions.values()].includes(key)) {
          source.failNextStart(key, { data: new Uint8Array(4).fill(7), cursor: nextCursor(key) })
          source.fail(key)
          await settle()
          const subscriptionId = `subscription-${nextSubscription++}`
          const result = await model.tab.send({
            type: 'attach',
            subscriptionId,
            source: { key, contract: 'events:v1' },
            reattach: true,
          })
          expect(result).toMatchObject({ ok: false, error: { code: 'source-failed' } })
          if ((model.tab.batches.get(subscriptionId)?.length ?? 0) > 0) {
            coverage.failedStartsWithQueue += 1
          }
          model.tab.batches.delete(subscriptionId)
        }
      } else if (roll < 0.86) {
        // Every open source rejects new credentials, which closes the identity on every port.
        const queued = live().some(holdsQueue)
        revision += 1
        const result = await model.tab.send({
          type: 'refresh-credentials',
          credentialRevision: revision,
          credentials: credentialBuffer(revision),
        })
        if (!result.ok) {
          expect(result).toMatchObject({ error: { code: 'source-failed' } })
          if (queued) coverage.invalidatedWithQueue += 1
          await settle()
          for (const other of live()) {
            other.subscriptions.clear()
            other.acked.clear()
            other.tab.batches.clear()
            expect(await other.tab.hello(revision)).toMatchObject({ ok: true })
          }
        }
      } else if (roll < 0.91) {
        // The port breaks while attach posts its state or replays retained history.
        const missing = keys.filter((key) => ![...model.subscriptions.values()].includes(key))
        if (missing.length > 0) {
          const key = pick(missing)
          const breaksOn = pick(['state', 'batch'] as const)
          model.tab.failOn = (message) => {
            if (message.type !== breaksOn) return false
            if (breaksOn === 'state') coverage.brokenOnAttachState += 1
            else coverage.brokenOnRetainedBatch += 1
            return true
          }
          const sequence = sequences.get(key) ?? 0
          model.tab.post({
            ...protocolEnvelope,
            requestId: 1_000_000 + step,
            type: 'attach',
            subscriptionId: `subscription-${nextSubscription++}`,
            source: { key, contract: 'events:v1' },
            reattach: true,
            ...(sequence > 2 ? { resumeAfter: { stream: key, sequence: sequence - 2 } } : {}),
          })
          await settle()
          model.tab.broken = true
        }
      } else {
        // Reconnect: the old port goes silent and a new port reattaches from acknowledged cursors.
        model.tab.broken = true
        const replacement = await openTab()
        for (const [subscriptionId, key] of model.subscriptions) {
          if (lagged(model, subscriptionId)) continue
          const acked = model.acked.get(subscriptionId)
          if (acked) replacement.acked.set(subscriptionId, acked)
          await attach(replacement, key, subscriptionId, true)
        }
        coverage.reconnects += 1
      }
    }
    await settle()
    expectQueueGauges()
    if (step % 10 === 9) await checkpoint()
  }
  await checkpoint()
  for (const model of tabs) {
    for (const state of model.tab.states) {
      if (state.state === 'resume-required') coverage.resumeRequired += 1
      if (state.state === 'error') coverage.sourceErrors += 1
    }
  }

  // Each tab's own counter decides lag: exactly maxTabQueueItems unacknowledged items fit.
  if (tabs.length === 0) await openTab()
  for (const model of tabs) await attach(model, 'gamma', `gamma-${tabs.indexOf(model)}`)
  for (let index = 0; index < maxTabQueueItems; index += 1) await emit('gamma', 1)
  expect(tabs.filter((model) => lagged(model, `gamma-${tabs.indexOf(model)}`))).toEqual([])
  await emit('gamma', 1)
  expect(tabs.filter((model) => lagged(model, `gamma-${tabs.indexOf(model)}`))).toEqual(tabs)

  // The encoded-byte bound is per tab too: four 40-byte items fill 160 bytes, a fifth lags.
  for (const model of tabs) await attach(model, 'delta', `delta-${tabs.indexOf(model)}`)
  for (let index = 0; index < 4; index += 1) await emit('delta', 40)
  expect(tabs.filter((model) => lagged(model, `delta-${tabs.indexOf(model)}`))).toEqual([])
  await emit('delta', 40)
  expect(tabs.filter((model) => lagged(model, `delta-${tabs.indexOf(model)}`))).toEqual(tabs)

  // Closing the host with items still queued releases every counter.
  for (const model of tabs) await attach(model, 'epsilon', `epsilon-${tabs.indexOf(model)}`)
  await emit('epsilon', 3)
  await emit('epsilon', 3)
  expect(host.inspect()).toMatchObject({
    queuedItems: 2 * tabs.length,
    queuedBytes: 6 * tabs.length,
  })
  expectQueueGauges()
  await host.close()
  expect(host.inspect()).toMatchObject({
    tabCount: 0,
    physicalSourceCount: 0,
    subscriptionCount: 0,
    queuedItems: 0,
    queuedBytes: 0,
  })
  expectQueueGauges()
  await sessions.close()
}

// A worker that accepts every command and lets the test post arbitrary messages back.
function fakeWorkerPort(stats: unknown = {
  tabCount: 1,
  activeConnectionCount: 0,
  physicalSourceCount: 0,
  subscriptionCount: 0,
  queuedItems: 0,
  queuedBytes: 0,
}) {
  const commands: BrowserBrokerCommand[] = []
  let port: MessagePort | undefined
  return {
    commands,
    connect: () => {
      const channel = new MessageChannel()
      port = channel.port1
      port.onmessage = (event: MessageEvent<BrowserBrokerCommand>) => {
        const command = event.data
        commands.push(command)
        if (command.type === 'attach') {
          port!.postMessage({
            ...protocolEnvelope,
            type: 'state',
            subscriptionId: command.subscriptionId,
            state: 'live',
          })
        }
        const result = command.type === 'stats' ? stats : undefined
        port!.postMessage({
          ...protocolEnvelope,
          type: 'result',
          requestId: command.requestId,
          ok: true,
          ...(result === undefined ? {} : { result }),
        })
      }
      return channel.port2
    },
    post: (message: unknown) => port!.postMessage(message),
    close: () => port?.close(),
  }
}

describe('@natsail/browser-broker', () => {
  it('answers malformed commands with exact error codes and keeps serving every tab', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
    })
    const tab = fakeTab(host)
    const bystander = fakeTab(host)
    expect(await bystander.hello()).toMatchObject({ ok: true })
    expect(await bystander.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })

    expect(await tab.attach('subscription-1', 'alpha')).toMatchObject({
      ok: false,
      error: { code: 'not-connected' },
    })
    expect(await tab.hello()).toMatchObject({ ok: true })

    const attach = {
      type: 'attach',
      subscriptionId: 'subscription-2',
      source: { key: 'alpha', contract: 'events:v1' },
      reattach: false,
    }
    const cases: Array<[string, Record<string, unknown>, BrowserBrokerErrorCode]> = [
      ['unsupported version', { version: 2, type: 'stats' }, 'protocol-version'],
      ['unknown protocol', { protocol: 'other-protocol', type: 'stats' }, 'invalid-command'],
      ['unknown command type', { type: 'subscribe' }, 'invalid-command'],
      ['ack without a batch id', { type: 'ack', subscriptionId: 'subscription-1' }, 'invalid-command'],
      [
        'ack with batch id 0',
        { type: 'ack', subscriptionId: 'subscription-1', batchId: 0 },
        'invalid-command',
      ],
      [
        'ack with a string cursor sequence',
        {
          type: 'ack',
          subscriptionId: 'subscription-1',
          batchId: 1,
          cursor: { stream: 'alpha', sequence: '1' },
        },
        'invalid-command',
      ],
      ['attach without reattach', { ...attach, reattach: undefined }, 'invalid-command'],
      ['attach with an array source', { ...attach, source: [] }, 'invalid-command'],
      [
        'attach with an empty source key',
        { ...attach, source: { key: '', contract: 'events:v1' } },
        'invalid-command',
      ],
      [
        'attach with an unsafe resume sequence',
        { ...attach, resumeAfter: { stream: 'alpha', sequence: 2 ** 53 } },
        'invalid-command',
      ],
      [
        'attach with an empty cursor epoch',
        { ...attach, resumeAfter: { stream: 'alpha', sequence: 1, epoch: '' } },
        'invalid-command',
      ],
      ['detach with a numeric subscription id', { type: 'detach', subscriptionId: 7 }, 'invalid-command'],
      [
        'publish with typed-array data',
        { type: 'publish', operation: 'send', data: new Uint8Array(1) },
        'invalid-command',
      ],
      ['request without an operation', { type: 'request', data: new ArrayBuffer(0) }, 'invalid-command'],
      [
        'refresh with a negative revision',
        { type: 'refresh-credentials', credentialRevision: -1, credentials: credentialBuffer() },
        'invalid-command',
      ],
      [
        'refresh with an unsafe revision',
        {
          type: 'refresh-credentials',
          credentialRevision: Number.MAX_SAFE_INTEGER + 1,
          credentials: credentialBuffer(),
        },
        'invalid-command',
      ],
      [
        'hello with string credentials',
        { type: 'hello', identity, credentialRevision: 1, credentials: 'credential-1' },
        'invalid-command',
      ],
      [
        'a second hello',
        { type: 'hello', identity, credentialRevision: 1, credentials: credentialBuffer() },
        'invalid-state',
      ],
    ]
    for (const [name, command, code] of cases) {
      expect(await tab.send(command), name).toMatchObject({ ok: false, error: { code } })
    }

    // Without a usable requestId the worker cannot address a reply, so it drops the command.
    const answered = tab.results.length
    for (const data of [
      null,
      'stats',
      [],
      { ...protocolEnvelope, type: 'stats' },
      { ...protocolEnvelope, type: 'stats', requestId: 0 },
      { ...protocolEnvelope, type: 'stats', requestId: '9' },
      { ...protocolEnvelope, type: 'stats', requestId: 1.5 },
      { ...protocolEnvelope, type: 'stats', requestId: 2 ** 53 },
    ]) {
      tab.post(data)
    }
    expect(await tab.send({ type: 'stats' })).toMatchObject({
      ok: true,
      result: { tabCount: 2, subscriptionCount: 1 },
    })
    expect(tab.results.slice(answered)).toHaveLength(1)

    expect(await tab.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    await source.emit('alpha', encoder.encode('still-served'), cursor(1))
    for (const receiver of [tab, bystander]) {
      const [batch] = receiver.batches.get('subscription-1')!
      expect(decoder.decode(batch!.items[0]!.data)).toBe('still-served')
    }
    expect(await drainQueues([tab, bystander])).toEqual({ queuedItems: 2, queuedBytes: 24 })

    await host.close()
    await sessions.close()
  })

  it.each([
    [
      'an unsupported protocol version',
      { ...protocolEnvelope, version: 2, type: 'state', subscriptionId: 'x', state: 'live' },
      'protocol-version',
    ],
    ['a non-object message', 'garbage', 'invalid-state'],
    [
      'a batch without items',
      { ...protocolEnvelope, type: 'batch', subscriptionId: 'subscription-1', batchId: 1, items: [] },
      'invalid-state',
    ],
    [
      'a batch item with typed-array data',
      {
        ...protocolEnvelope,
        type: 'batch',
        subscriptionId: 'subscription-1',
        batchId: 1,
        items: [{ data: new Uint8Array(1) }],
      },
      'invalid-state',
    ],
    [
      'a batch with batch id 0',
      {
        ...protocolEnvelope,
        type: 'batch',
        subscriptionId: 'subscription-1',
        batchId: 0,
        items: [{ data: new ArrayBuffer(1) }],
      },
      'invalid-state',
    ],
    [
      'an unknown source state',
      { ...protocolEnvelope, type: 'state', subscriptionId: 'subscription-1', state: 'paused' },
      'invalid-state',
    ],
    [
      'a state with a negative cursor sequence',
      {
        ...protocolEnvelope,
        type: 'state',
        subscriptionId: 'subscription-1',
        state: 'live',
        cursor: { stream: 'alpha', sequence: -1 },
      },
      'invalid-state',
    ],
    [
      'a successful result carrying an error',
      {
        ...protocolEnvelope,
        type: 'result',
        requestId: 999,
        ok: true,
        error: { code: 'unavailable', message: 'contradiction' },
      },
      'invalid-state',
    ],
    [
      'a failed result with an unknown code',
      {
        ...protocolEnvelope,
        type: 'result',
        requestId: 999,
        ok: false,
        error: { code: 'teapot', message: 'unknown' },
      },
      'invalid-state',
    ],
  ])('fails every lease on %s from the worker and stays usable', async (_name, message, code) => {
    const worker = fakeWorkerPort()
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: worker.connect,
      heartbeatIntervalMs: 0,
    })
    const first = client.createSource(descriptor)(async () => undefined)
    const second = client.createSource({ key: 'other', contract: 'events:v1' })(
      async () => undefined
    )
    await Promise.all([first.ready, second.ready])

    worker.post(message)

    await expect(first.closed).rejects.toMatchObject({ code })
    await expect(second.closed).rejects.toMatchObject({ code })
    await vi.waitFor(() =>
      expect(
        worker.commands.flatMap((command) =>
          command.type === 'detach' ? [command.subscriptionId] : []
        )
      ).toEqual([first.subscriptionId, second.subscriptionId])
    )

    await expect(client.stats()).resolves.toMatchObject({ tabCount: 1 })
    const values: string[] = []
    const replacement = client.createSource(descriptor)(async (delivery) => {
      values.push(decoder.decode(delivery.data))
    })
    await replacement.ready
    worker.post({
      ...protocolEnvelope,
      type: 'batch',
      subscriptionId: replacement.subscriptionId,
      batchId: 1,
      items: [{ data: encoder.encode('after').slice().buffer, cursor: cursor(1) }],
    })
    await vi.waitFor(() => expect(values).toEqual(['after']))
    await vi.waitFor(() =>
      expect(worker.commands).toContainEqual(
        expect.objectContaining({ type: 'ack', subscriptionId: replacement.subscriptionId })
      )
    )

    await client.close()
    worker.close()
  })

  it('keeps queue counters and gauges exact through lag, detach, tab loss, failures, and reconnects', async () => {
    const coverage: QueueScenarioCoverage = {
      resumeRequired: 0,
      sourceErrors: 0,
      closedMidFlush: 0,
      detachedWithQueue: 0,
      reconnects: 0,
      failedStartsWithQueue: 0,
      invalidatedWithQueue: 0,
      brokenOnAttachState: 0,
      brokenOnRetainedBatch: 0,
    }
    for (let seed = 1; seed <= 12; seed += 1) await runQueueScenario(seed, coverage)
    for (const [path, count] of Object.entries(coverage)) {
      expect(count, path).toBeGreaterThan(0)
    }
  })

  it.each([
    ['its connecting state', (message: BrowserBrokerMessage) => message.type === 'state'],
    ['its first retained batch', (message: BrowserBrokerMessage) => message.type === 'batch'],
  ])('drops a reattaching tab whose port breaks on %s without leaking queue counts', async (
    _name,
    failOn
  ) => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      maxBatchItems: 1,
    })
    const holder = fakeTab(host)
    expect(await holder.hello()).toMatchObject({ ok: true })
    expect(await holder.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    await source.emit('alpha', encoder.encode('one'), cursor(1))
    await source.emit('alpha', encoder.encode('two'), cursor(2))
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })

    tab.failOn = failOn
    tab.post({
      ...protocolEnvelope,
      requestId: 99,
      type: 'attach',
      subscriptionId: 'subscription-1',
      source: { key: 'alpha', contract: 'events:v1' },
      reattach: true,
    })
    await settle()

    expect(tab.broken).toBe(true)
    expect(host.inspect()).toMatchObject({
      tabCount: 1,
      subscriptionCount: 1,
      queuedItems: 2,
      queuedBytes: 6,
    })
    expect(await drainQueues([holder])).toEqual({ queuedItems: 2, queuedBytes: 6 })
    expect(host.inspect()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    await host.close()
    expect(host.inspect()).toMatchObject({ tabCount: 0, physicalSourceCount: 0, queuedItems: 0 })
    await sessions.close()
  })

  it('does not attach for a tab that closed while attach waited for idle resources', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    let releaseIdle!: () => void
    const host = createBrowserBrokerWorker({
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      closeIdleResources: () =>
        new Promise<void>((resolve) => {
          releaseIdle = resolve
        }),
    })
    const previous = fakeTab(host)
    const tab = fakeTab(host)
    expect(await previous.hello()).toMatchObject({ ok: true })
    expect(await tab.hello()).toMatchObject({ ok: true })
    expect(await previous.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    const detaching = previous.send({ type: 'detach', subscriptionId: 'subscription-1' })
    await settle()

    tab.post({
      ...protocolEnvelope,
      requestId: 99,
      type: 'attach',
      subscriptionId: 'subscription-1',
      source: { key: 'alpha', contract: 'events:v1' },
      reattach: false,
    })
    tab.broken = true
    tab.post({ ...protocolEnvelope, requestId: 100, type: 'heartbeat' })
    await settle()
    releaseIdle()
    expect(await detaching).toMatchObject({ ok: true })
    await settle()

    expect(host.inspect()).toMatchObject({
      tabCount: 1,
      physicalSourceCount: 0,
      subscriptionCount: 0,
    })
    await source.emit('alpha', encoder.encode('unclaimed'), cursor(1))
    expect(host.inspect()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    await host.close()
    await sessions.close()
  })

  it('releases a source opened for a tab that closed while the source opened', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    let tab!: FakeTab
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      createSource: (context) => {
        // Another of the tab's sources delivers to its broken port while this one opens.
        if (context.descriptor.key === 'alpha') {
          tab.broken = true
          void source.emit('beta', encoder.encode('closes-the-tab'), cursor(1))
        }
        return source.factory(context)
      },
    })
    tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })
    expect(await tab.attach('subscription-1', 'beta')).toMatchObject({ ok: true })

    tab.post({
      ...protocolEnvelope,
      requestId: 99,
      type: 'attach',
      subscriptionId: 'subscription-2',
      source: { key: 'alpha', contract: 'events:v1' },
      reattach: false,
    })
    await settle()

    expect(host.inspect()).toMatchObject({
      tabCount: 0,
      physicalSourceCount: 0,
      subscriptionCount: 0,
    })
    await source.emit('alpha', encoder.encode('unclaimed'), cursor(1))
    expect(host.inspect()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    await host.close()
    await sessions.close()
  })

  it('reports empty queue gauges after a source fails to open with deliveries queued', async () => {
    const sessions = createSessionRegistry()
    const telemetry: NatsailTelemetryEvent[] = []
    let accept!: (delivery: BrowserBrokerDelivery) => Promise<void>
    let failReady!: (error: Error) => void
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      telemetry: { record: (event) => telemetry.push(event) },
      createSource: () => (next) => {
        accept = next
        return {
          ready: new Promise<void>((_resolve, reject) => {
            failReady = reject
          }),
          closed: new Promise<void>(() => undefined),
          close: async () => undefined,
        }
      },
    })
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })
    const attaching = tab.attach('subscription-1', 'alpha')
    await settle()
    await accept({ data: encoder.encode('queued'), cursor: cursor(1) })
    expect(host.inspect()).toMatchObject({ queuedItems: 1, queuedBytes: 6 })

    failReady(new Error('source did not open'))

    expect(await attaching).toMatchObject({ ok: false, error: { code: 'source-failed' } })
    const gauge = (name: string) =>
      telemetry.filter((event) => event.type === 'gauge' && event.name === name).at(-1)
    expect(host.inspect()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    expect(gauge('natsail.browser.broker.queue.depth')).toMatchObject({ value: 0 })
    expect(gauge('natsail.browser.broker.queue.bytes')).toMatchObject({ value: 0 })
    await host.close()
    await sessions.close()
  })

  it('waits for a tab that is already closing before the host close resolves', async () => {
    const sessions = createSessionRegistry()
    let accept!: (delivery: BrowserBrokerDelivery) => Promise<void>
    let releaseSource!: () => void
    let sourceClosed = false
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      createSource: () => (next) => {
        accept = next
        return {
          ready: Promise.resolve(),
          closed: new Promise<void>(() => undefined),
          close: () =>
            new Promise<void>((resolve) => {
              releaseSource = () => {
                sourceClosed = true
                resolve()
              }
            }),
        }
      },
    })
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })
    expect(await tab.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    tab.broken = true
    await accept({ data: encoder.encode('closes-the-tab'), cursor: cursor(1) })

    let hostClosed = false
    const closing = host.close().then(() => {
      hostClosed = true
    })
    await settle()
    expect(hostClosed).toBe(false)

    releaseSource()
    await closing
    expect(sourceClosed).toBe(true)
    expect(host.inspect()).toMatchObject({
      tabCount: 0,
      physicalSourceCount: 0,
      subscriptionCount: 0,
      queuedItems: 0,
    })
    await sessions.close()
  })

  it('rejects a malformed stats result from the worker as invalid-state', async () => {
    const worker = fakeWorkerPort({ tabCount: -1 })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: worker.connect,
      heartbeatIntervalMs: 0,
    })

    await expect(client.stats()).rejects.toMatchObject({ code: 'invalid-state' })
    await expect(client.publish('still-usable')).resolves.toBeUndefined()

    await client.close()
    worker.close()
  })

  it('keeps a source alive for its opener when a racing tab closes while attaching', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({ sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const opener = fakeTab(host)
    const racer = fakeTab(host)
    expect(await opener.hello()).toMatchObject({ ok: true })
    expect(await racer.hello()).toMatchObject({ ok: true })

    // Both command queues start idle, so the racer reaches the source right after the opener yields.
    await settle()
    racer.failOn = (message) => message.type === 'state'
    const attaching = opener.attach('subscription-1', 'alpha')
    racer.post({
      ...protocolEnvelope,
      requestId: 99,
      type: 'attach',
      subscriptionId: 'subscription-1',
      source: { key: 'alpha', contract: 'events:v1' },
      reattach: false,
    })

    expect(await attaching).toMatchObject({ ok: true })
    await settle()
    expect(racer.broken).toBe(true)
    expect(host.inspect()).toMatchObject({
      tabCount: 1,
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await source.emit('alpha', encoder.encode('delivered'), cursor(1))
    expect(opener.batches.get('subscription-1')).toHaveLength(1)
    await host.close()
    await sessions.close()
  })

  it('fails both tabs that share an opening source which then fails to become ready', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({ sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const opener = fakeTab(host)
    const racer = fakeTab(host)
    expect(await opener.hello()).toMatchObject({ ok: true })
    expect(await racer.hello()).toMatchObject({ ok: true })
    await settle()
    const start = source.deferNextStart('alpha')

    const opening = opener.attach('subscription-1', 'alpha')
    await settle()
    const racing = racer.attach('subscription-1', 'alpha')
    await settle()
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 1, subscriptionCount: 2 })
    start.reject(new Error('source did not open'))

    const failed = { ok: false, error: { code: 'source-failed' } }
    expect(await opening).toMatchObject(failed)
    expect(await racing).toMatchObject(failed)
    await settle()
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 0, subscriptionCount: 0 })
    expect(source.starts).toBe(1)
    for (const tab of [opener, racer]) {
      expect(await tab.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    }
    await source.emit('alpha', encoder.encode('delivered'), cursor(1))
    for (const tab of [opener, racer]) expect(tab.batches.get('subscription-1')).toHaveLength(1)
    await host.close()
    await sessions.close()
  })

  it('restarts a source that fails while opening for a tab that joins it, keeping both tabs', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({ sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const opener = fakeTab(host)
    const racer = fakeTab(host)
    expect(await opener.hello()).toMatchObject({ ok: true })
    expect(await racer.hello()).toMatchObject({ ok: true })
    await settle()
    const start = source.deferNextStart('alpha')

    const opening = opener.attach('subscription-1', 'alpha')
    await settle()
    source.fail('alpha')
    await settle()
    expect(sessions.inspect().sessions[0]?.phase).toBe('error')
    expect(await racer.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    start.resolve()

    expect(await opening).toMatchObject({ ok: true })
    expect(source.starts).toBe(2)
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 1, subscriptionCount: 2 })
    await source.emit('alpha', encoder.encode('delivered'), cursor(1))
    for (const tab of [opener, racer]) expect(tab.batches.get('subscription-1')).toHaveLength(1)
    await host.close()
    await sessions.close()
  })

  it('opens a fresh source for a tab that attaches while the final detach tears it down', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({ sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const leaving = fakeTab(host)
    const joining = fakeTab(host)
    expect(await leaving.hello()).toMatchObject({ ok: true })
    expect(await joining.hello()).toMatchObject({ ok: true })
    expect(await leaving.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    await settle()
    const releaseClose = source.holdNextClose('alpha')

    let detached = false
    const detaching = leaving
      .send({ type: 'detach', subscriptionId: 'subscription-1' })
      .finally(() => {
        detached = true
      })
    const joined = joining.attach('subscription-1', 'alpha')

    // The old source is still closing when the joining tab attaches and receives from a new one.
    expect(await joined).toMatchObject({ ok: true })
    expect(detached).toBe(false)
    expect(source.closes).toBe(1)
    expect(source.starts).toBe(2)
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 1, subscriptionCount: 1 })
    await source.emit('alpha', encoder.encode('delivered'), cursor(1))
    expect(joining.batches.get('subscription-1')).toHaveLength(1)

    releaseClose()
    expect(await detaching).toMatchObject({ ok: true })
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 1, subscriptionCount: 1 })
    await source.emit('alpha', encoder.encode('still-delivered'), cursor(2))
    expect(joining.batches.get('subscription-1')).toHaveLength(1)
    expect(await drainQueues([joining])).toEqual({ queuedItems: 2, queuedBytes: 24 })
    await host.close()
    await sessions.close()
  })

  it('still releases idle resources when a failed source open cannot release its session', async () => {
    const registry = createSessionRegistry()
    const sessions = new Proxy(registry, {
      get(target, property) {
        if (property === 'acquire') {
          return (definition: SessionDefinition<unknown>) =>
            new Proxy(target.acquire(definition), {
              get: (handle, name) =>
                name === 'release'
                  ? () => {
                      throw new Error('release failed')
                    }
                  : Reflect.get(handle, name),
            })
        }
        const value = Reflect.get(target, property)
        return typeof value === 'function' ? value.bind(target) : value
      },
    })
    const closeIdleResources = vi.fn(async () => undefined)
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      closeIdleResources,
      createSource: () => (accept) => {
        void accept({ data: 'not-bytes' } as unknown as BrowserBrokerDelivery)
        return {
          ready: Promise.resolve(),
          closed: new Promise<void>(() => undefined),
          close: async () => undefined,
        }
      },
    })
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })

    const result = await tab.attach('subscription-1', 'alpha')

    expect(closeIdleResources).toHaveBeenCalledOnce()
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'source-failed', message: 'Source delivery data must be Uint8Array' },
    })
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 0, subscriptionCount: 0 })
    await host.close()
    await registry.close()
  })

  it('fails an attach whose live state cannot be posted to the tab', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({ sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })
    // Throws once, as postMessage does for a message it cannot clone; the port stays usable.
    tab.throwOn = (message) => message.type === 'state' && message.state === 'live'

    expect(await tab.attach('subscription-1', 'alpha')).toMatchObject({
      ok: false,
      error: { code: 'unavailable' },
    })
    await settle()
    expect(host.inspect()).toMatchObject({
      tabCount: 0,
      physicalSourceCount: 0,
      subscriptionCount: 0,
    })
    await host.close()
    await sessions.close()
  })

  it('stops a reattach whose port breaks on retained history before restarting the source', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const telemetry: NatsailTelemetryEvent[] = []
    const host = createBrowserBrokerWorker({
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      telemetry: { record: (event) => telemetry.push(event) },
    })
    const holder = fakeTab(host)
    expect(await holder.hello()).toMatchObject({ ok: true })
    expect(await holder.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    await source.emit('alpha', encoder.encode('retained'), cursor(1))
    source.fail('alpha')
    await settle()
    const startsBefore = source.starts
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })

    tab.failOn = (message) => message.type === 'batch'
    tab.post({
      ...protocolEnvelope,
      requestId: 99,
      type: 'attach',
      subscriptionId: 'subscription-1',
      source: { key: 'alpha', contract: 'events:v1' },
      reattach: true,
    })
    await settle()

    expect(tab.broken).toBe(true)
    expect(source.starts).toBe(startsBefore)
    const attachedEvents = telemetry.filter(
      (event) => event.attributes?.action === 'subscription-attached'
    )
    expect(attachedEvents).toHaveLength(1)
    expect(host.inspect()).toMatchObject({
      tabCount: 1,
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await host.close()
    await sessions.close()
  })

  it('shares one physical SessionSource for two tabs and reference-counts final teardown', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const telemetry: NatsailTelemetryEvent[] = []
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      telemetry: { record: (event) => telemetry.push(event) },
      telemetryClock: { now: () => 100 },
    })
    const first = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const second = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const firstValues: string[] = []
    const secondValues: string[] = []
    const firstLease = first.createSource(descriptor)(async (delivery) => {
      firstValues.push(decoder.decode(delivery.data))
    })
    const secondLease = second.createSource(descriptor)(async (delivery) => {
      secondValues.push(decoder.decode(delivery.data))
    })

    await Promise.all([firstLease.ready, secondLease.ready])
    host.reportConnection('opened')
    host.reportConnection('reconnected')
    expect(source.opens).toBe(1)
    expect(await first.stats()).toMatchObject({
      tabCount: 2,
      activeConnectionCount: 1,
      physicalSourceCount: 1,
      subscriptionCount: 2,
    })

    await source.emit(0, 'shared-update', cursor(1))
    await vi.waitFor(() => {
      expect(firstValues).toEqual(['shared-update'])
      expect(secondValues).toEqual(['shared-update'])
    })
    await vi.waitFor(async () => {
      expect(await first.stats()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    })

    await firstLease.close()
    expect((await second.stats()).physicalSourceCount).toBe(1)
    await secondLease.close()
    await vi.waitFor(() => expect(source.closes).toBe(1))
    expect((await second.stats()).physicalSourceCount).toBe(0)
    expect(telemetry).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ name: 'natsail.browser.broker.tabs.active' }),
        expect.objectContaining({ name: 'natsail.browser.broker.sources.active' }),
        expect.objectContaining({ name: 'natsail.browser.broker.queue.depth' }),
        expect.objectContaining({ name: 'natsail.browser.broker.queue.bytes' }),
      ])
    )
    expect(JSON.stringify(telemetry)).not.toContain('tenant-a')
    expect(JSON.stringify(telemetry)).not.toContain('conversation')
    host.reportConnection('closed')
    expect(telemetry).toContainEqual(
      expect.objectContaining({
        attributes: expect.objectContaining({ action: 'physical-connection-reconnected' }),
      })
    )

    await closeAll([first, second], [host], [sessions])
  })

  it('routes publish and request through application-authorized worker operations', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const published: Array<{ operation: string; value: string; revision: number }> = []
    const closeIdleResources = vi.fn(async () => undefined)
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      closeIdleResources,
      publish: ({ operation, data, credentials: activeCredentials }) => {
        published.push({
          operation,
          value: decoder.decode(data),
          revision: activeCredentials.current().revision,
        })
      },
      request: ({ identity: activeIdentity, operation, data }) =>
        encoder.encode(`${activeIdentity.tenant}:${operation}:${decoder.decode(data)}`),
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })

    await client.publish('send-chat', encoder.encode('hello'))
    expect(closeIdleResources).toHaveBeenCalledOnce()
    await expect(client.request('lookup-chat', encoder.encode('42'))).resolves.toEqual(
      encoder.encode('tenant-a:lookup-chat:42')
    )
    expect(closeIdleResources).toHaveBeenCalledTimes(2)
    expect(published).toEqual([{ operation: 'send-chat', value: 'hello', revision: 1 }])
    await expect(
      client.publish('send-chat', new ArrayBuffer(0) as unknown as Uint8Array)
    ).rejects.toMatchObject({ code: 'invalid-command' })

    await closeAll([client], [host], [sessions])
  })

  it('releases worker-owned resources after the final physical source closes', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const closeIdleResources = vi.fn(async () => undefined)
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      closeIdleResources,
      sweepIntervalMs: 0,
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => undefined)
    await lease.ready
    await lease.close()

    await vi.waitFor(() => expect(closeIdleResources).toHaveBeenCalledOnce())
    const replacement = client.createSource(descriptor)(async () => undefined)
    await replacement.ready
    expect(source.opens).toBe(2)

    await replacement.close()
    await vi.waitFor(() => expect(closeIdleResources).toHaveBeenCalledTimes(2))
    await closeAll([client], [host], [sessions])
  })

  it('does not close shared resources while a broker operation is in flight', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const closeIdleResources = vi.fn(async () => undefined)
    let publishStarted!: () => void
    let releasePublish!: () => void
    const started = new Promise<void>((resolve) => {
      publishStarted = resolve
    })
    const blocked = new Promise<void>((resolve) => {
      releasePublish = resolve
    })
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      closeIdleResources,
      sweepIntervalMs: 0,
      publish: async () => {
        publishStarted()
        await blocked
      },
    })
    const sourceClient = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const operationClient = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = sourceClient.createSource(descriptor)(async () => undefined)
    await lease.ready

    const publishing = operationClient.publish('send-chat')
    await started
    await lease.close()
    expect(closeIdleResources).not.toHaveBeenCalled()

    releasePublish()
    await publishing
    expect(closeIdleResources).toHaveBeenCalledOnce()

    await closeAll([sourceClient, operationClient], [host], [sessions])
  })

  it('keeps acknowledgements and liveness moving during a slow broker operation', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    let now = 0
    let publishStarted!: () => void
    let releasePublish!: () => void
    const started = new Promise<void>((resolve) => {
      publishStarted = resolve
    })
    const blocked = new Promise<void>((resolve) => {
      releasePublish = resolve
    })
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      maxTabQueueItems: 1,
      maxBatchItems: 1,
      clientTimeoutMs: 10,
      sweepIntervalMs: 0,
      telemetryClock: { now: () => now },
      publish: async () => {
        publishStarted()
        await blocked
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      values.push(decoder.decode(delivery.data))
    })
    await lease.ready

    const publishing = client.publish('slow-operation')
    await started
    await source.emit(0, 'first', cursor(1))
    await vi.waitFor(async () => expect((await client.stats()).queuedItems).toBe(0))
    await source.emit(0, 'second', cursor(2))
    await vi.waitFor(() => expect(values).toEqual(['first', 'second']))

    now = 100
    await host.sweepIdleClients()
    expect(host.inspect()).toMatchObject({ tabCount: 1, subscriptionCount: 1 })

    releasePublish()
    await publishing
    await lease.close()
    await closeAll([client], [host], [sessions])
  })

  it('preserves same-tab publish order without blocking subscription control', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const started: string[] = []
    let releaseFirst!: () => void
    const firstBlocked = new Promise<void>((resolve) => {
      releaseFirst = resolve
    })
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      publish: async (context) => {
        started.push(context.operation)
        if (context.operation === 'first') await firstBlocked
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const first = client.publish('first')
    const second = client.publish('second')

    await vi.waitFor(() => expect(started).toEqual(['first']))
    await expect(client.stats()).resolves.toMatchObject({ tabCount: 1 })
    releaseFirst()
    await Promise.all([first, second])
    expect(started).toEqual(['first', 'second'])

    await closeAll([client], [host], [sessions])
  })

  it('reopens the physical source on lease restart and keeps delivering to the same lease', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      values.push(decoder.decode(delivery.data))
    })
    await lease.ready

    await lease.restart()
    await source.emit(1, 'after-restart', cursor(1))

    await vi.waitFor(() => expect(values).toEqual(['after-restart']))
    expect(source.opens).toBe(2)
    expect(source.closes).toBe(1)
    await expect(client.restart('missing-subscription')).rejects.toMatchObject({
      code: 'subscription-missing',
    })

    await closeAll([client], [host], [sessions])
  })

  it('restarts an errored physical source when another tab attaches to it', async () => {
    const sessions = createSessionRegistry()
    const failures: Array<(error: Error) => void> = []
    let opens = 0
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      idleTeardownMs: 60_000,
      createSource: () => () => {
        opens += 1
        return {
          ready: Promise.resolve(),
          closed: new Promise<void>((_resolve, reject) => failures.push(reject)),
          close: async () => undefined,
        }
      },
    })
    const connect = connector(host)
    const first = await createBrowserBrokerClient({
      identity,
      credentials,
      connect,
      heartbeatIntervalMs: 0,
    })
    const second = await createBrowserBrokerClient({
      identity,
      credentials,
      connect,
      heartbeatIntervalMs: 0,
    })
    await first.createSource(descriptor)(async () => undefined).ready
    failures[0]!(new Error('upstream died'))
    await vi.waitFor(() => expect(sessions.inspect().sessions[0]?.phase).toBe('error'))

    const attached = second.createSource(descriptor)(async () => undefined)
    await attached.ready

    expect(opens).toBe(2)
    await closeAll([first, second], [host], [sessions])
  })

  it('connects through a SharedWorker port with module type and the requested name', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory })
    const constructed: Array<{ url: string | URL; options: WorkerOptions | undefined }> = []
    class FakeSharedWorker {
      readonly port: MessagePort
      constructor(url: string | URL, options?: WorkerOptions) {
        constructed.push({ url, options })
        const channel = new MessageChannel()
        host.connect(channel.port1)
        this.port = channel.port2
      }
    }
    vi.stubGlobal('SharedWorker', FakeSharedWorker)
    try {
      const client = await createBrowserBrokerClient({
        identity,
        credentials,
        connect: createSharedWorkerConnector('/broker.js', { name: 'broker' }),
        heartbeatIntervalMs: 0,
        strict: true,
      })

      expect(constructed).toEqual([{ url: '/broker.js', options: { type: 'module', name: 'broker' } }])
      expect(await client.stats()).toMatchObject({ tabCount: 1 })
      await closeAll([client], [host], [sessions])
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it('reports an unavailable SharedWorker instead of constructing one', () => {
    vi.stubGlobal('SharedWorker', undefined)
    try {
      expect(() => createSharedWorkerConnector('/broker.js')()).toThrowError(
        expect.objectContaining({ code: 'unavailable' })
      )
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it('removes failed source attachments instead of retaining dead host references', async () => {
    const sessions = createSessionRegistry()
    let closes = 0
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      createSource: () => () => ({
        ready: Promise.reject(new Error('source did not open')),
        closed: new Promise<void>(() => undefined),
        close: async () => {
          closes += 1
        },
      }),
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => undefined)

    await expect(lease.ready).rejects.toMatchObject({
      code: 'source-failed',
    })
    await vi.waitFor(() =>
      expect(host.inspect()).toMatchObject({ subscriptionCount: 0, physicalSourceCount: 0 })
    )
    expect(closes).toBe(1)

    await closeAll([client], [host], [sessions])
  })

  it.each([
    ['string data', { data: 'not-bytes', cursor: cursor(2) }],
    ['an invalid cursor', { data: encoder.encode('bad'), cursor: { stream: 'S', sequence: -1 } }],
  ])('fails every tab and releases a live source that delivers %s', async (_name, invalid) => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory })
    const clients = await Promise.all(
      [0, 1].map(() =>
        createBrowserBrokerClient({
          identity,
          credentials,
          connect: connector(host),
          heartbeatIntervalMs: 0,
        })
      )
    )
    const values: string[][] = [[], []]
    const outcomes: unknown[] = []
    const leases = clients.map((client, index) =>
      client.createSource(descriptor)(async (delivery) => {
        values[index]!.push(decoder.decode(delivery.data))
      })
    )
    for (const lease of leases) {
      lease.closed.then(
        () => outcomes.push('closed'),
        (error: unknown) => outcomes.push((error as { code?: string }).code)
      )
    }
    await Promise.all(leases.map((lease) => lease.ready))
    await source.emit(0, 'valid', cursor(1))
    await vi.waitFor(() => expect(values).toEqual([['valid'], ['valid']]))

    await source.deliver(0, invalid)

    await vi.waitFor(() => expect(outcomes).toEqual(['source-failed', 'source-failed']))
    await vi.waitFor(() =>
      expect(host.inspect()).toMatchObject({
        physicalSourceCount: 0,
        subscriptionCount: 0,
        queuedItems: 0,
        queuedBytes: 0,
      })
    )
    expect(source.closes).toBe(1)
    expect(values).toEqual([['valid'], ['valid']])

    const reopened = clients[0]!.createSource(descriptor)(async (delivery) => {
      values[0]!.push(decoder.decode(delivery.data))
    })
    await reopened.ready
    expect(source.opens).toBe(2)
    await source.emit(1, 'fresh', cursor(1))
    await vi.waitFor(() => expect(values[0]).toEqual(['valid', 'fresh']))

    await reopened.close()
    await closeAll(clients, [host], [sessions])
  })

  it('fails an attach with source-failed when its source fails before becoming ready', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({ sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const tab = fakeTab(host)
    expect(await tab.hello()).toMatchObject({ ok: true })
    expect(await tab.attach('subscription-1', 'beta')).toMatchObject({ ok: true })
    const start = source.deferNextStart('alpha')

    const attaching = tab.attach('subscription-2', 'alpha')
    await settle()
    await source.emit('alpha', 'not-bytes' as unknown as Uint8Array, cursor(1))
    start.resolve()

    expect(await attaching).toMatchObject({ ok: false, error: { code: 'source-failed' } })
    expect(tab.states).toContainEqual(
      expect.objectContaining({ subscriptionId: 'subscription-2', state: 'error' })
    )
    expect(host.inspect()).toMatchObject({
      tabCount: 1,
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await source.emit('beta', encoder.encode('healthy'), cursor(1))
    expect(tab.batches.get('subscription-1')).toHaveLength(1)
    await host.close()
    await sessions.close()
  })

  it('keeps the port and healthy leases when a reattached source fails before becoming ready', async () => {
    const firstSource = keyedSource()
    const firstSessions = createSessionRegistry()
    const firstHost = createBrowserBrokerWorker({
      sessions: firstSessions,
      createSource: firstSource.factory,
      sweepIntervalMs: 0,
    })
    const secondSource = keyedSource()
    const secondSessions = createSessionRegistry()
    const secondHost = createBrowserBrokerWorker({
      sessions: secondSessions,
      createSource: secondSource.factory,
      sweepIntervalMs: 0,
    })
    let activeHost = firstHost
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: () => connector(activeHost)(),
      heartbeatIntervalMs: 0,
    })
    const failing = client.createSource({ key: 'alpha', contract: 'events:v1' })(
      async () => undefined
    )
    const received: string[] = []
    const healthy = client.createSource({ key: 'beta', contract: 'events:v1' })(async (delivery) => {
      received.push(decoder.decode(delivery.data))
    })
    await Promise.all([failing.ready, healthy.ready])
    const start = secondSource.deferNextStart('alpha')

    activeHost = secondHost
    const reconnecting = client.reconnect()
    await vi.waitFor(() => expect(secondSource.starts).toBe(1))
    await secondSource.emit('alpha', 'not-bytes' as unknown as Uint8Array, cursor(1))
    start.resolve()

    await expect(reconnecting).resolves.toBeUndefined()
    await expect(failing.closed).rejects.toMatchObject({ code: 'source-failed' })
    await secondSource.emit('beta', encoder.encode('after-reconnect'), cursor(1))
    await vi.waitFor(() => expect(received).toEqual(['after-reconnect']))
    await expect(client.stats()).resolves.toMatchObject({ tabCount: 1, subscriptionCount: 1 })

    await healthy.close()
    await closeAll([client], [firstHost, secondHost], [firstSessions, secondSessions])
  })

  it('reports a failed source once when a tab hook re-enters it during the error post', async () => {
    const source = keyedSource()
    const sessions = createSessionRegistry()
    const telemetry: NatsailTelemetryEvent[] = []
    const host = createBrowserBrokerWorker({
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 0,
      telemetry: { record: (event) => telemetry.push(event) },
    })
    const first = fakeTab(host)
    const second = fakeTab(host)
    for (const tab of [first, second]) {
      expect(await tab.hello()).toMatchObject({ ok: true })
      expect(await tab.attach('subscription-1', 'alpha')).toMatchObject({ ok: true })
    }
    let reentered = false
    first.failOn = (message) => {
      if (!reentered && message.type === 'state' && message.state === 'error') {
        reentered = true
        void source.emit('alpha', 'still-not-bytes' as unknown as Uint8Array, cursor(2))
        first.post({
          ...protocolEnvelope,
          requestId: 99,
          type: 'attach',
          subscriptionId: 'subscription-2',
          source: { key: 'alpha', contract: 'events:v1' },
          reattach: false,
        })
      }
      return false
    }

    await source.emit('alpha', 'not-bytes' as unknown as Uint8Array, cursor(1))
    await settle()

    expect(reentered).toBe(true)
    expect(
      telemetry.filter((event) => event.attributes?.action === 'physical-source-failed')
    ).toHaveLength(1)
    for (const tab of [first, second]) {
      expect(tab.states.filter((state) => state.state === 'error')).toHaveLength(1)
    }
    // The re-entrant attach opened a fresh source instead of joining the failed one.
    expect(first.results.find((result) => result.requestId === 99)).toMatchObject({ ok: true })
    expect(source.starts).toBe(2)
    expect(host.inspect()).toMatchObject({ physicalSourceCount: 1, subscriptionCount: 1 })
    await source.emit('alpha', encoder.encode('fresh'), cursor(3))
    expect(first.batches.get('subscription-2')).toHaveLength(1)
    await host.close()
    await sessions.close()
  })

  it('releases a source whose initial broker snapshot is invalid', async () => {
    const sessions = createSessionRegistry()
    let closes = 0
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      createSource: () => (accept) => {
        void accept({ data: 'not-bytes' } as unknown as BrowserBrokerDelivery)
        return {
          ready: Promise.resolve(),
          closed: new Promise<void>(() => undefined),
          close: async () => {
            closes += 1
          },
        }
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => undefined)

    await expect(lease.ready).rejects.toMatchObject({
      code: 'source-failed',
    })
    await vi.waitFor(() =>
      expect(host.inspect()).toMatchObject({ subscriptionCount: 0, physicalSourceCount: 0 })
    )
    expect(closes).toBe(1)

    await closeAll([client], [host], [sessions])
  })

  it('releases worker resources when a source factory throws before attachment', async () => {
    const sessions = createSessionRegistry()
    const closeIdleResources = vi.fn(async () => undefined)
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      closeIdleResources,
      createSource: () => {
        throw new Error('source factory failed')
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => undefined)

    await expect(lease.ready).rejects.toMatchObject({
      code: 'source-failed',
    })
    await vi.waitFor(() => expect(closeIdleResources).toHaveBeenCalledOnce())
    expect(host.inspect()).toMatchObject({ subscriptionCount: 0, physicalSourceCount: 0 })

    await closeAll([client], [host], [sessions])
  })

  it('detaches a subscription when its downstream accept handler fails', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => {
      throw new Error('downstream failed')
    })
    await lease.ready
    await source.emit(0, 'failure', cursor(1))

    await expect(lease.closed).rejects.toThrow('downstream failed')
    await vi.waitFor(() =>
      expect(host.inspect()).toMatchObject({ subscriptionCount: 0, physicalSourceCount: 0 })
    )

    await closeAll([client], [host], [sessions])
  })

  it('rejects a conflicting contract without opening another physical source', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const first = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const second = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const accepted = first.createSource(descriptor)(async () => undefined)
    await accepted.ready
    const conflicting = second.createSource({ ...descriptor, contract: 'conversation-events:v2' })(
      async () => undefined
    )

    await expect(conflicting.ready).rejects.toMatchObject({
      code: 'contract-mismatch',
    })
    expect(source.opens).toBe(1)
    await closeAll([first, second], [host], [sessions])
  })

  it('keeps tenant and authentication context in immutable physical source identity', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const mutableIdentity = { ...identity }
    const first = await createBrowserBrokerClient({
      identity: mutableIdentity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    mutableIdentity.tenant = 'mutated-after-connect'
    const second = await createBrowserBrokerClient({
      identity: { tenant: 'tenant-b', authenticationContext: 'browser-user-v1' },
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const third = await createBrowserBrokerClient({
      identity: { tenant: 'tenant-a', authenticationContext: 'browser-admin-v1' },
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const leases = [first, second, third].map((client) =>
      client.createSource(descriptor)(async () => undefined)
    )

    await Promise.all(leases.map((lease) => lease.ready))
    expect(source.opens).toBe(3)
    expect(source.contexts.map((context) => context.identity)).toEqual([
      identity,
      { tenant: 'tenant-b', authenticationContext: 'browser-user-v1' },
      { tenant: 'tenant-a', authenticationContext: 'browser-admin-v1' },
    ])
    await Promise.all(leases.map((lease) => lease.close()))
    await closeAll([first, second, third], [host], [sessions])
  })

  it('uses the configured idle delay before final physical source teardown', async () => {
    vi.useFakeTimers()
    try {
      const source = controlledSource()
      const sessions = createSessionRegistry()
      const host = createHost(source, {
        sessions,
        createSource: source.factory,
        idleTeardownMs: 25,
        sweepIntervalMs: 0,
      })
      const client = await createBrowserBrokerClient({
        identity,
        credentials,
        connect: connector(host),
        heartbeatIntervalMs: 0,
      })
      const lease = client.createSource(descriptor)(async () => undefined)
      await lease.ready
      await lease.close()

      await vi.advanceTimersByTimeAsync(24)
      expect(source.closes).toBe(0)
      expect(host.inspect().physicalSourceCount).toBe(1)
      await vi.advanceTimersByTimeAsync(1)
      expect(source.closes).toBe(1)
      expect(host.inspect().physicalSourceCount).toBe(0)

      await closeAll([client], [host], [sessions])
    } finally {
      vi.useRealTimers()
    }
  })

  it('bounds each tab independently and explicitly fails only a lagging tab', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const telemetry: NatsailTelemetryEvent[] = []
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      maxTabQueueItems: 2,
      maxTabQueueBytes: 64,
      maxBatchItems: 1,
      maxRetainedItems: 2,
      sweepIntervalMs: 0,
      telemetry: { record: (event) => telemetry.push(event) },
      telemetryClock: { now: () => 200 },
    })
    const slow = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const fast = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    let releaseSlow!: () => void
    const slowGate = new Promise<void>((resolve) => {
      releaseSlow = resolve
    })
    const fastCursors: number[] = []
    const slowLease = slow.createSource(descriptor)(async () => slowGate)
    const fastLease = fast.createSource(descriptor)(async (delivery) => {
      fastCursors.push(delivery.cursor!.sequence)
    })
    await Promise.all([slowLease.ready, fastLease.ready])

    for (let sequence = 1; sequence <= 3; sequence += 1) {
      await source.emit(0, `event-${sequence}`, cursor(sequence))
      await vi.waitFor(() => expect(fastCursors).toHaveLength(sequence))
      await vi.waitFor(async () => {
        const stats = await fast.stats()
        expect(stats.queuedItems).toBeLessThanOrEqual(2)
      })
    }

    await expect(slowLease.closed).rejects.toBeInstanceOf(BrowserBrokerResumeRequiredError)
    expect(fastCursors).toEqual([1, 2, 3])
    expect(telemetry).toContainEqual(
      expect.objectContaining({
        type: 'counter',
        name: 'natsail.browser.broker.events',
        attributes: expect.objectContaining({ action: 'tab-lagged' }),
      })
    )
    releaseSlow()
    await Promise.all([slowLease.close(), fastLease.close()])
    await closeAll([slow, fast], [host], [sessions])
  })

  it('applies queue bounds across every source owned by one tab', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      maxTabQueueItems: 1,
      maxTabQueueBytes: 64,
      maxBatchItems: 1,
      sweepIntervalMs: 0,
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    let releaseFirst!: () => void
    let firstStarted!: () => void
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve
    })
    const firstAccepted = new Promise<void>((resolve) => {
      firstStarted = resolve
    })
    const firstValues: string[] = []
    const firstLease = client.createSource({ key: 'first', contract: 'events:v1' })(async (
      delivery
    ) => {
      firstStarted()
      await firstGate
      firstValues.push(decoder.decode(delivery.data))
    })
    const secondLease = client.createSource({ key: 'second', contract: 'events:v1' })(
      async () => undefined
    )
    await Promise.all([firstLease.ready, secondLease.ready])

    await source.emit(0, 'first-event', cursor(1))
    await firstAccepted
    expect(host.inspect().queuedItems).toBe(1)
    await source.emit(1, 'second-event', cursor(1))

    await expect(secondLease.closed).rejects.toBeInstanceOf(BrowserBrokerResumeRequiredError)
    expect(host.inspect().queuedItems).toBe(1)
    releaseFirst()
    await vi.waitFor(() => expect(firstValues).toEqual(['first-event']))
    await vi.waitFor(() => expect(host.inspect().queuedItems).toBe(0))

    await Promise.all([firstLease.close(), secondLease.close()])
    await closeAll([client], [host], [sessions])
  })

  it('applies the hard batch-byte bound even to one oversized delivery', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      maxTabQueueItems: 10,
      maxTabQueueBytes: 64,
      maxBatchBytes: 5,
      sweepIntervalMs: 0,
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => undefined)
    await lease.ready
    await source.emit(0, 'six123', cursor(1))

    await expect(lease.closed).rejects.toBeInstanceOf(BrowserBrokerResumeRequiredError)
    expect(host.inspect()).toMatchObject({ queuedItems: 0, queuedBytes: 0 })
    await lease.close()
    await closeAll([client], [host], [sessions])
  })

  it('refreshes credentials and resumes from each tab cursor after worker replacement', async () => {
    const firstSource = controlledSource()
    const firstSessions = createSessionRegistry()
    const firstHost = createHost(firstSource, {
      sessions: firstSessions,
      createSource: firstSource.factory,
      sweepIntervalMs: 0,
    })
    const secondSource = controlledSource()
    const secondSessions = createSessionRegistry()
    const secondHost = createHost(secondSource, {
      sessions: secondSessions,
      createSource: secondSource.factory,
      sweepIntervalMs: 0,
    })
    let activeHost = firstHost
    let revision = 1
    const client = await createBrowserBrokerClient({
      identity,
      credentials: () => credentials(revision),
      connect: () => connector(activeHost)(),
      heartbeatIntervalMs: 0,
    })
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      values.push(decoder.decode(delivery.data))
    })
    await lease.ready
    await firstSource.emit(0, 'before-restart', cursor(1))
    await vi.waitFor(() => expect(values).toEqual(['before-restart']))
    await vi.waitFor(async () => expect((await client.stats()).queuedItems).toBe(0))

    revision = 2
    await client.refreshCredentials()
    expect(firstSource.contexts[0]!.credentials.current()).toMatchObject({ revision: 2 })

    activeHost = secondHost
    await client.reconnect()
    expect(secondSource.contexts[0]!.resumeAfter).toEqual(cursor(1))
    await secondSource.emit(0, 'after-restart', cursor(2))
    await vi.waitFor(() => expect(values).toEqual(['before-restart', 'after-restart']))

    await lease.close()
    await closeAll([client], [firstHost, secondHost], [firstSessions, secondSessions])
  })

  it('says hello again when a relaunched worker realm receives the existing port', async () => {
    const firstSource = controlledSource()
    const firstSessions = createSessionRegistry()
    const firstHost = createHost(firstSource, {
      sessions: firstSessions,
      createSource: firstSource.factory,
    })
    const secondSource = controlledSource()
    const secondSessions = createSessionRegistry()
    const secondHost = createHost(secondSource, {
      sessions: secondSessions,
      createSource: secondSource.factory,
    })
    let activeHost = firstHost
    let firstPort: MessagePort | undefined
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: () => {
        const channel = new MessageChannel()
        activeHost.connect(channel.port1)
        firstPort ??= channel.port1
        return channel.port2
      },
      heartbeatIntervalMs: 10,
    })
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      values.push(decoder.decode(delivery.data))
    })
    await lease.ready
    await firstSource.emit(0, 'before-relaunch', cursor(1))
    await vi.waitFor(() => expect(values).toEqual(['before-relaunch']))

    // WebKit relaunches the worker and hands it the tab's existing port; only heartbeats flow.
    activeHost = secondHost
    secondHost.connect(firstPort!)
    await vi.waitFor(() => expect(secondSource.opens).toBe(1))
    await secondSource.emit(0, 'after-relaunch', cursor(2))
    await vi.waitFor(() => expect(values).toEqual(['before-relaunch', 'after-relaunch']))

    await lease.close()
    await closeAll([client], [firstHost, secondHost], [firstSessions, secondSessions])
  })

  it('fails and removes active leases when worker replacement cannot connect', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    let replacementFails = false
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: () => {
        if (replacementFails) throw new Error('replacement unavailable')
        return connector(host)()
      },
      heartbeatIntervalMs: 0,
    })
    const lease = client.createSource(descriptor)(async () => undefined)
    await lease.ready

    replacementFails = true
    await expect(client.reconnect()).rejects.toMatchObject({
      code: 'unavailable',
    })
    await expect(lease.closed).rejects.toMatchObject({
      code: 'unavailable',
    })
    await expect(lease.close()).resolves.toBeUndefined()

    await closeAll([client], [host], [sessions])
  })

  it('isolates one source-specific reattach failure during worker replacement', async () => {
    const firstSource = controlledSource()
    const firstSessions = createSessionRegistry()
    const firstHost = createHost(firstSource, {
      sessions: firstSessions,
      createSource: firstSource.factory,
      sweepIntervalMs: 0,
    })
    const replacementSource = controlledSource()
    const replacementSessions = createSessionRegistry()
    const replacementHost = createHost(replacementSource, {
      sessions: replacementSessions,
      createSource: (context) => {
        if (context.descriptor.key === 'rejected') {
          return () => ({
            ready: Promise.reject(new Error('source is not authorized')),
            closed: new Promise<void>(() => undefined),
            close: async () => undefined,
          })
        }
        return replacementSource.factory(context)
      },
      sweepIntervalMs: 0,
    })
    let activeHost = firstHost
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: () => connector(activeHost)(),
      heartbeatIntervalMs: 0,
    })
    const rejected = client.createSource({ key: 'rejected', contract: 'events:v1' })(
      async () => undefined
    )
    const received: string[] = []
    const healthy = client.createSource({ key: 'healthy', contract: 'events:v1' })(async (
      event
    ) => {
      received.push(decoder.decode(event.data))
    })
    await Promise.all([rejected.ready, healthy.ready])

    activeHost = replacementHost
    await expect(client.reconnect()).resolves.toBeUndefined()
    await expect(rejected.closed).rejects.toMatchObject({
      code: 'source-failed',
    })
    expect(replacementHost.inspect()).toMatchObject({
      tabCount: 1,
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await replacementSource.emit(0, 'still-live', cursor(1))
    await vi.waitFor(() => expect(received).toEqual(['still-live']))

    await Promise.all([rejected.close(), healthy.close()])
    await closeAll([client], [firstHost, replacementHost], [firstSessions, replacementSessions])
  })

  it('notifies every credential subscriber and closes only the rejected identity', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    let revision = 1
    const client = await createBrowserBrokerClient({
      identity,
      credentials: () => credentials(revision),
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const otherClient = await createBrowserBrokerClient({
      identity: { tenant: 'tenant-b', authenticationContext: 'browser-user-v1' },
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const first = client.createSource({ key: 'first', contract: 'events:v1' })(
      async () => undefined
    )
    const second = client.createSource({ key: 'second', contract: 'events:v1' })(
      async () => undefined
    )
    const other = otherClient.createSource({ key: 'other', contract: 'events:v1' })(
      async () => undefined
    )
    await Promise.all([first.ready, second.ready, other.ready])
    const observed: string[] = []
    source.contexts[0]!.credentials.subscribe((snapshot) => {
      snapshot.bytes.fill(0)
      throw new Error('listener failed')
    })
    source.contexts[1]!.credentials.subscribe((snapshot) =>
      observed.push(`${snapshot.revision}:${decoder.decode(snapshot.bytes)}`)
    )

    revision = 2
    await expect(client.refreshCredentials()).rejects.toMatchObject({
      code: 'source-failed',
    })
    expect(observed).toEqual(['2:credential-2'])
    await expect(first.closed).rejects.toMatchObject({
      code: 'source-failed',
    })
    await expect(second.closed).rejects.toMatchObject({
      code: 'source-failed',
    })
    expect(host.inspect()).toMatchObject({
      tabCount: 1,
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })

    await Promise.all([first.close(), second.close(), other.close()])
    await closeAll([client, otherClient], [host], [sessions])
  })

  it('never acknowledges an accepted batch into a replacement worker generation', async () => {
    const firstSource = controlledSource()
    const firstSessions = createSessionRegistry()
    const firstHost = createHost(firstSource, {
      sessions: firstSessions,
      createSource: firstSource.factory,
      sweepIntervalMs: 0,
    })
    const secondSource = controlledSource()
    const secondSessions = createSessionRegistry()
    const secondHost = createHost(secondSource, {
      sessions: secondSessions,
      createSource: secondSource.factory,
      sweepIntervalMs: 0,
    })
    let activeHost = firstHost
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: () => connector(activeHost)(),
      heartbeatIntervalMs: 0,
    })
    let releaseOld!: () => void
    let oldStarted!: () => void
    let releaseReplacement!: () => void
    let replacementStarted!: () => void
    const oldGate = new Promise<void>((resolve) => {
      releaseOld = resolve
    })
    const oldAccepted = new Promise<void>((resolve) => {
      oldStarted = resolve
    })
    const replacementGate = new Promise<void>((resolve) => {
      releaseReplacement = resolve
    })
    const replacementAccepted = new Promise<void>((resolve) => {
      replacementStarted = resolve
    })
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      const value = decoder.decode(delivery.data)
      if (value === 'old') {
        oldStarted()
        await oldGate
      } else {
        replacementStarted()
        await replacementGate
      }
      values.push(value)
    })
    await lease.ready
    await firstSource.emit(0, 'old', cursor(1))
    await oldAccepted

    activeHost = secondHost
    await client.reconnect()
    expect(secondSource.contexts[0]!.resumeAfter).toBeUndefined()
    await secondSource.emit(0, 'replacement', cursor(1))
    releaseOld()
    await replacementAccepted

    expect(secondHost.inspect().queuedItems).toBe(1)
    releaseReplacement()
    await vi.waitFor(() => expect(values).toEqual(['old', 'replacement']))
    await vi.waitFor(() => expect(secondHost.inspect().queuedItems).toBe(0))

    await lease.close()
    await closeAll([client], [firstHost, secondHost], [firstSessions, secondSessions])
  })

  it('replays retained unacknowledged history when a tab reconnects to the same worker', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    let releaseFirst!: () => void
    let firstStarted!: () => void
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve
    })
    const started = new Promise<void>((resolve) => {
      firstStarted = resolve
    })
    let calls = 0
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      calls += 1
      if (calls === 1) {
        firstStarted()
        await firstGate
      }
      values.push(decoder.decode(delivery.data))
    })
    await lease.ready
    await source.emit(0, 'unacknowledged', cursor(1))
    await started

    await client.reconnect()
    releaseFirst()
    await vi.waitFor(() => expect(values).toEqual(['unacknowledged', 'unacknowledged']))

    await lease.close()
    await closeAll([client], [host], [sessions])
  })

  it('reopens a private source from the start when reconnect history was truncated', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      maxRetainedItems: 1,
      maxBatchItems: 1,
      sweepIntervalMs: 0,
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    let releaseFirst!: () => void
    let firstStarted!: () => void
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve
    })
    const started = new Promise<void>((resolve) => {
      firstStarted = resolve
    })
    const values: string[] = []
    const lease = client.createSource(descriptor)(async (delivery) => {
      firstStarted()
      await firstGate
      values.push(decoder.decode(delivery.data))
    })
    await lease.ready
    await source.emit(0, 'first', cursor(1))
    await started
    await source.emit(0, 'second', cursor(2))

    // Nothing was applied yet, and the log lost 'first', so the lease gets a source of its own.
    await client.reconnect()
    releaseFirst()
    expect(source.contexts.map((context) => context.resumeAfter)).toEqual([undefined, undefined])
    // The replaced port still holds the shared source until the worker sweeps it.
    await expect(client.stats()).resolves.toMatchObject({
      physicalSourceCount: 2,
      subscriptionCount: 2,
    })
    await source.emit(1, 'replayed', cursor(1))
    await vi.waitFor(() => expect(values).toEqual(['first', 'replayed']))

    await lease.close()
    await expect(client.stats()).resolves.toMatchObject({
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await closeAll([client], [host], [sessions])
  })

  it('uses an explicit tab-local fallback unless strict SharedWorker mode is requested', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const events: NatsailTelemetryEvent[] = []
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const closeHost = vi.spyOn(host, 'close')
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: () => {
        throw new Error('SharedWorker unavailable')
      },
      fallback: createTabLocalBrokerConnector(() => host),
      heartbeatIntervalMs: 0,
      telemetry: { record: (event) => events.push(event) },
      telemetryClock: { now: () => 300 },
    })
    expect(client.mode).toBe('tab-local')
    expect(events).toContainEqual(
      expect.objectContaining({
        name: 'natsail.browser.broker.events',
        attributes: expect.objectContaining({ action: 'fallback' }),
      })
    )

    await expect(
      createBrowserBrokerClient({
        identity,
        credentials,
        connect: () => {
          throw new Error('SharedWorker unavailable')
        },
        fallback: createTabLocalBrokerConnector(() => host),
        strict: true,
        heartbeatIntervalMs: 0,
      })
    ).rejects.toMatchObject({ code: 'unavailable' })
    await client.close()
    expect(closeHost).toHaveBeenCalledTimes(1)
    await sessions.close()
  })

  it('closes a tab-local host when client authentication fails', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, {
      sessions,
      createSource: source.factory,
      sweepIntervalMs: 10,
    })
    const closeHost = vi.spyOn(host, 'close')

    await expect(
      createBrowserBrokerClient({
        identity,
        credentials: () => ({ revision: -1, bytes: new Uint8Array() }),
        connect: () => {
          throw new Error('SharedWorker unavailable')
        },
        fallback: createTabLocalBrokerConnector(() => host),
        heartbeatIntervalMs: 0,
      })
    ).rejects.toMatchObject({ code: 'invalid-command' })
    expect(closeHost).toHaveBeenCalledTimes(1)
    await sessions.close()
  })

  it('rejects invalid credential bytes before sending them to a worker', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })

    await expect(
      createBrowserBrokerClient({
        identity,
        credentials: () =>
          ({
            revision: 1,
            bytes: new ArrayBuffer(0),
          }) as unknown as BrowserBrokerCredentialSnapshot,
        connect: connector(host),
        heartbeatIntervalMs: 0,
      })
    ).rejects.toMatchObject({ code: 'invalid-command' })
    await closeAll([], [host], [sessions])
  })

  it('rejects conflicting bytes for the same identity and credential revision', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const first = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })

    await expect(
      createBrowserBrokerClient({
        identity,
        credentials: () => ({ revision: 1, bytes: encoder.encode('different-credential') }),
        connect: connector(host),
        heartbeatIntervalMs: 0,
      })
    ).rejects.toMatchObject({ code: 'credentials-stale' })
    await closeAll([first], [host], [sessions])
  })

  it('does not reopen or attach sources after client close', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, sweepIntervalMs: 0 })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const sourceBeforeClose = client.createSource(descriptor)
    await client.close()

    await expect(client.connect()).rejects.toMatchObject({
      code: 'invalid-state',
    })
    await expect(client.reconnect()).rejects.toMatchObject({
      code: 'invalid-state',
    })
    expect(() => client.createSource(descriptor)).toThrow(
      expect.objectContaining({ code: 'invalid-state' })
    )
    const lease = sourceBeforeClose(async () => undefined)
    await expect(lease.ready).rejects.toMatchObject({
      code: 'invalid-state',
    })
    await expect(lease.closed).rejects.toMatchObject({
      code: 'invalid-state',
    })
    await closeAll([], [host], [sessions])
  })

  it('starts a lease after the cursor it is given and keeps no cursor between leases', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const brokered = client.createSource(descriptor)
    const first = brokered(async () => undefined)
    await first.ready
    await source.emit(0, 'one', cursor(1))
    await source.emit(0, 'two', cursor(2))
    await first.close()
    await expect(client.stats()).resolves.toMatchObject({ physicalSourceCount: 0 })

    const resumed = brokered(async () => undefined, { after: cursor(2) })
    await resumed.ready
    // Called with only accept, a lease starts from the start. The shared source opened after a
    // cursor cannot serve that, so the lease gets a private source.
    const fresh = brokered(async () => undefined)
    await fresh.ready
    expect(source.contexts.map((context) => context.resumeAfter)).toEqual([
      undefined,
      cursor(2),
      undefined,
    ])
    await expect(client.stats()).resolves.toMatchObject({
      physicalSourceCount: 2,
      subscriptionCount: 2,
    })

    await fresh.close()
    expect(source.closes).toBe(2)
    await expect(client.stats()).resolves.toMatchObject({
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await resumed.close()
    await closeAll([client], [host], [sessions])
  })

  it('reports a resumed lease ready only after it applied the history replayed for it', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory, maxBatchItems: 1 })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const brokered = client.createSource(descriptor)
    const keeper = brokered(async () => undefined)
    await keeper.ready
    await source.emit(0, 'one', cursor(1))
    await source.emit(0, 'two', cursor(2))
    await source.emit(0, 'three', cursor(3))

    const applied: string[] = []
    const resumed = brokered(
      async (delivery) => {
        await settle()
        applied.push(decoder.decode(delivery.data))
      },
      { after: cursor(1) }
    )
    await expect(resumed.ready.then(() => [...applied])).resolves.toEqual(['two', 'three'])
    expect(source.opens).toBe(1)

    await Promise.all([keeper.close(), resumed.close()])
    await closeAll([client], [host], [sessions])
  })

  it('rebuilds a reducer from the start once when its source cannot resume after the cursor', async () => {
    const contexts: BrowserBrokerSourceContext[] = []
    const accepts: Array<(delivery: BrowserBrokerDelivery) => Promise<void>> = []
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      createSource: (context) => {
        contexts.push(context)
        return (accept) => {
          accepts.push(accept)
          return {
            ready: context.resumeAfter
              ? Promise.reject(new BrowserBrokerResumeRequiredError(context.resumeAfter))
              : Promise.resolve(),
            closed: new Promise<void>(() => undefined),
            close: async () => undefined,
          }
        }
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const chat = createResumableReducingSessionSource(client.createSource(descriptor), {
      initial: () => [] as string[],
      reduce: (state, delivery) => [...state, decoder.decode(delivery.data)],
      cursor: (delivery) => delivery.cursor,
      cursorLost: (error) => error instanceof BrowserBrokerResumeRequiredError,
    })
    const published: Array<ResumableReducedState<string[], BrowserBrokerCursor>> = []
    const lease = chat(async (value) => void published.push(value), {
      state: ['one', 'two'],
      cursor: cursor(2),
    })

    await lease.ready
    await accepts.at(-1)!({ data: encoder.encode('rebuilt'), cursor: cursor(1) })
    await vi.waitFor(() =>
      expect(published.at(-1)).toEqual({ phase: 'live', data: ['rebuilt'], cursor: cursor(1) })
    )
    expect(contexts.map((context) => context.resumeAfter)).toEqual([cursor(2), undefined])

    await lease.close()
    await closeAll([client], [host], [sessions])
  })
  it('joins a source without cursors live, never replaying what it already delivered', async () => {
    const source = controlledSource()
    const sessions = createSessionRegistry()
    const host = createHost(source, { sessions, createSource: source.factory })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const brokered = client.createSource(descriptor)
    const first = brokered(async () => undefined)
    await first.ready
    await source.emit(0, 'm1')
    await source.emit(0, 'm2')

    const received: string[] = []
    const second = brokered(async (delivery) => void received.push(decoder.decode(delivery.data)))
    await second.ready
    await source.emit(0, 'm3')
    await vi.waitFor(() => expect(received).toEqual(['m3']))
    expect(source.opens).toBe(1)

    await Promise.all([first.close(), second.close()])
    await closeAll([client], [host], [sessions])
  })

  it('keeps acknowledgements flowing while a resumed tab waits for its source to be ready', async () => {
    const contexts: BrowserBrokerSourceContext[] = []
    const accepts: Array<(delivery: BrowserBrokerDelivery) => Promise<void>> = []
    const readiness: Array<() => void> = []
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      maxBatchItems: 1,
      maxTabQueueItems: 2,
      createSource: (context) => {
        contexts.push(context)
        return (accept) => {
          accepts.push(accept)
          return {
            // Like a JetStream source, ready waits until the backlog after the cursor is read.
            ready: new Promise<void>((resolve) => readiness.push(resolve)),
            closed: new Promise<void>(() => undefined),
            close: async () => undefined,
          }
        }
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const received: string[] = []
    const lease = client.createSource(descriptor)(
      async (delivery) => void received.push(decoder.decode(delivery.data)),
      { after: cursor(1) }
    )
    await vi.waitFor(() => expect(accepts).toHaveLength(1))
    for (let sequence = 2; sequence <= 6; sequence += 1) {
      await accepts[0]!({ data: encoder.encode(`m${sequence}`), cursor: cursor(sequence) })
      await settle()
    }
    readiness[0]!()

    await lease.ready
    expect(received).toEqual(['m2', 'm3', 'm4', 'm5', 'm6'])
    await lease.close()
    await closeAll([client], [host], [sessions])
  })

  it('shares the rebuilt source when the source a resume opened failed', async () => {
    const contexts: BrowserBrokerSourceContext[] = []
    const sessions = createSessionRegistry()
    const host = createBrowserBrokerWorker({
      sessions,
      sweepIntervalMs: 0,
      idleTeardownMs: 60_000,
      createSource: (context) => {
        contexts.push(context)
        return () => ({
          ready: context.resumeAfter
            ? Promise.reject(new BrowserBrokerResumeRequiredError(context.resumeAfter))
            : Promise.resolve(),
          closed: new Promise<void>(() => undefined),
          close: async () => undefined,
        })
      },
    })
    const client = await createBrowserBrokerClient({
      identity,
      credentials,
      connect: connector(host),
      heartbeatIntervalMs: 0,
    })
    const chat = createResumableReducingSessionSource(client.createSource(descriptor), {
      initial: () => [] as string[],
      reduce: (state, delivery) => [...state, decoder.decode(delivery.data)],
      cursor: (delivery) => delivery.cursor,
      cursorLost: (error) => error instanceof BrowserBrokerResumeRequiredError,
    })
    const lease = chat(async () => undefined, { state: ['one'], cursor: cursor(1) })
    await lease.ready

    // A second tab starting fresh shares the rebuilt source instead of opening its own.
    const other = client.createSource(descriptor)(async () => undefined)
    await other.ready
    expect(contexts.map((context) => context.resumeAfter)).toEqual([cursor(1), undefined])
    await expect(client.stats()).resolves.toMatchObject({ physicalSourceCount: 1 })

    await Promise.all([lease.close(), other.close()])
    await closeAll([client], [host], [sessions])
  })
})
