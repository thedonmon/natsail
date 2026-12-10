import { createNatsailTelemetryReporter } from '@natsail/core'
import type {
  NatsailTelemetryAttributes,
  NatsailTelemetryClock,
  NatsailTelemetryGaugeName,
  NatsailTelemetryReporter,
  NatsailTelemetrySink,
} from '@natsail/core'
import { defineSession } from '@natsail/session'
import type { SessionHandle, SessionRegistry } from '@natsail/session'

import { MutableCredentials } from './credentials.js'
import {
  BrowserBrokerError,
  BrowserBrokerResumeRequiredError,
  NATS_BROWSER_BROKER_PROTOCOL_VERSION,
  cloneIdentity,
  copyBuffer,
  copyBytes,
  copyCursor,
  cursorsEqual,
  envelope,
  identityKey,
  parseBrowserBrokerCommand,
  parseCursor,
  sourceKey,
  type BrowserBrokerBatchMessage,
  type BrowserBrokerCommand,
  type BrowserBrokerCursor,
  type BrowserBrokerDelivery,
  type BrowserBrokerIdentity,
  type BrowserBrokerMessage,
  type BrowserBrokerOperationContext,
  type BrowserBrokerPublishHandler,
  type BrowserBrokerRequestHandler,
  type BrowserBrokerResult,
  type BrowserBrokerSourceDescriptor,
  type BrowserBrokerSourceFactory,
  type BrowserBrokerStateMessage,
  type BrowserBrokerStats,
} from './protocol.js'

import { nonNegativeInteger, positiveInteger } from './validation.js'

interface LogEntry {
  readonly data: Uint8Array
  readonly cursor?: BrowserBrokerCursor
}

interface InflightBatch {
  readonly id: number
  readonly entries: readonly LogEntry[]
  readonly items: number
  readonly bytes: number
  readonly cursor?: BrowserBrokerCursor
}

interface HostSubscription {
  readonly id: string
  readonly client: HostClient
  readonly source: PhysicalSource
  /**
   * Retained entries this subscription starts with, sent before `pending`. They count in the queue
   * totals, but the shared log already holds them, so they never make the tab lag.
   */
  replay: LogEntry[]
  replayBytes: number
  pending: LogEntry[]
  pendingBytes: number
  inflight: InflightBatch | undefined
  nextBatchId: number
  lastCursor: BrowserBrokerCursor | undefined
  resumeRequired: boolean
  /** Items queued before the source was ready that the tab has yet to acknowledge before live. */
  catchUp: number | undefined
}

interface HostClient {
  readonly port: MessagePort
  readonly subscriptions: Map<string, HostSubscription>
  identity?: BrowserBrokerIdentity
  credentialKey?: string
  lastSeenAt: number
  queuedCommands: number
  queuedItems: number
  queuedBytes: number
  /** The part of `queuedItems` and `queuedBytes` that subscriptions are replaying from a log. */
  replayItems: number
  replayBytes: number
  readonly activeCommands: Set<Promise<void>>
  closing: boolean
  closed: boolean
  closeDone: Promise<void> | undefined
  publishPending: Promise<void>
  pending: Promise<void>
}

interface PhysicalSource {
  readonly key: string
  readonly identityKey: string
  readonly identity: BrowserBrokerIdentity
  readonly descriptor: BrowserBrokerSourceDescriptor
  readonly handle: SessionHandle<BrowserBrokerDelivery>
  readonly subscriptions: Set<HostSubscription>
  readonly unsubscribe: () => void
  /** False for a source opened for one subscription whose start the shared log could not serve. */
  readonly shared: boolean
  /** The cursor the source opened after; its log starts there instead of at the source's start. */
  readonly openedAfter: BrowserBrokerCursor | undefined
  /** True when the newest delivery had no cursor, so the source has nothing to resume after. */
  cursorless: boolean
  log: LogEntry[]
  logBytes: number
  logTruncated: boolean
  lastValueRevision: number
  idleTimer: ReturnType<typeof setTimeout> | undefined
  closed: boolean
}

export interface BrowserBrokerWorkerOptions {
  readonly sessions: SessionRegistry
  readonly createSource: BrowserBrokerSourceFactory
  /** Optional application-authorized publish mapping for tab operation keys. */
  readonly publish?: BrowserBrokerPublishHandler
  /** Optional application-authorized request mapping for tab operation keys. */
  readonly request?: BrowserBrokerRequestHandler
  /**
   * Releases and resets worker-owned runtime resources after the final physical
   * source closes, and when the broker host closes. A later operation waits for
   * this hook before asking the application to lazily recreate those resources.
   */
  readonly closeIdleResources?: () => void | Promise<void>
  /** Per-tab outstanding item limit, including the one in-flight batch. Defaults to 256. */
  readonly maxTabQueueItems?: number
  /** Per-tab outstanding encoded-byte limit. Defaults to 1 MiB. */
  readonly maxTabQueueBytes?: number
  /** Shared retained source-log item limit. Defaults to 1,024. */
  readonly maxRetainedItems?: number
  /** Shared retained source-log byte limit. Defaults to 4 MiB. */
  readonly maxRetainedBytes?: number
  /** Maximum items transferred in one per-tab batch. Defaults to 64. */
  readonly maxBatchItems?: number
  /** Maximum bytes transferred in one per-tab batch. Defaults to 256 KiB. */
  readonly maxBatchBytes?: number
  /** Delay after the final detach before releasing the physical source. Defaults to 0. */
  readonly idleTeardownMs?: number
  /** Closes tabs that stop heartbeating after this duration. Defaults to 30 seconds. */
  readonly clientTimeoutMs?: number
  /** Host heartbeat sweep interval. Set to 0 for an externally driven sweep. Defaults to 10 seconds. */
  readonly sweepIntervalMs?: number
  readonly telemetry?: NatsailTelemetrySink
  readonly telemetryAttributes?: NatsailTelemetryAttributes
  readonly telemetryClock?: NatsailTelemetryClock
}

export interface BrowserBrokerWorkerHost {
  connect(port: MessagePort): void
  /** Reports lifecycle of the caller-owned upstream runtime connection. */
  reportConnection(state: 'opened' | 'closed' | 'reconnected'): void
  inspect(): BrowserBrokerStats
  sweepIdleClients(at?: number): Promise<void>
  close(): Promise<void>
}

const browserBrokerAttributes = Object.freeze({ source: 'browser-broker' })

class DefaultBrowserBrokerWorkerHost implements BrowserBrokerWorkerHost {
  private readonly clients = new Map<MessagePort, HostClient>()
  private readonly sources = new Map<string, PhysicalSource>()
  /** Sources that belong to one subscription. They are never in `sources`, so no tab can find them. */
  private readonly privateSources = new Set<PhysicalSource>()
  private privateSourceNumber = 0
  private readonly credentialStores = new Map<string, MutableCredentials>()
  private readonly telemetry: NatsailTelemetryReporter
  private readonly maxTabQueueItems: number
  private readonly maxTabQueueBytes: number
  private readonly maxRetainedItems: number
  private readonly maxRetainedBytes: number
  private readonly maxBatchItems: number
  private readonly maxBatchBytes: number
  private readonly idleTeardownMs: number
  private readonly clientTimeoutMs: number
  private readonly sweepTimer?: ReturnType<typeof setInterval>
  private activeConnections = 0
  private activeOperations = 0
  private queuedItems = 0
  private queuedBytes = 0
  private closed = false
  private resourcesActive = false
  private idleResourceClose: Promise<void> | undefined

  constructor(private readonly options: BrowserBrokerWorkerOptions) {
    this.maxTabQueueItems = positiveInteger(options.maxTabQueueItems, 256, 'maxTabQueueItems')
    this.maxTabQueueBytes = positiveInteger(
      options.maxTabQueueBytes,
      1024 * 1024,
      'maxTabQueueBytes'
    )
    this.maxRetainedItems = positiveInteger(options.maxRetainedItems, 1024, 'maxRetainedItems')
    this.maxRetainedBytes = positiveInteger(
      options.maxRetainedBytes,
      4 * 1024 * 1024,
      'maxRetainedBytes'
    )
    this.maxBatchItems = positiveInteger(options.maxBatchItems, 64, 'maxBatchItems')
    this.maxBatchBytes = positiveInteger(options.maxBatchBytes, 256 * 1024, 'maxBatchBytes')
    this.idleTeardownMs = nonNegativeInteger(options.idleTeardownMs, 0, 'idleTeardownMs')
    this.clientTimeoutMs = positiveInteger(options.clientTimeoutMs, 30_000, 'clientTimeoutMs')
    const sweepIntervalMs = nonNegativeInteger(options.sweepIntervalMs, 10_000, 'sweepIntervalMs')
    this.telemetry = createNatsailTelemetryReporter({
      ...(options.telemetry === undefined ? {} : { sink: options.telemetry }),
      ...(options.telemetryClock === undefined ? {} : { clock: options.telemetryClock }),
      ...(options.telemetryAttributes === undefined
        ? {}
        : { attributes: options.telemetryAttributes }),
    })
    if (sweepIntervalMs > 0) {
      this.sweepTimer = setInterval(() => {
        void this.sweepIdleClients()
      }, sweepIntervalMs)
    }
  }

  connect(port: MessagePort): void {
    if (this.closed) throw new BrowserBrokerError('invalid-state', 'The browser broker is closed')
    if (this.clients.has(port)) {
      throw new BrowserBrokerError('invalid-state', 'The MessagePort is already connected')
    }
    const client: HostClient = {
      port,
      subscriptions: new Map(),
      lastSeenAt: this.now(),
      queuedCommands: 0,
      queuedItems: 0,
      queuedBytes: 0,
      replayItems: 0,
      replayBytes: 0,
      activeCommands: new Set(),
      closing: false,
      closed: false,
      closeDone: undefined,
      publishPending: Promise.resolve(),
      pending: Promise.resolve(),
    }
    this.clients.set(port, client)
    port.onmessage = (event: MessageEvent<unknown>) => {
      if (this.closed || client.closed || client.closing) return
      client.lastSeenAt = this.now()
      client.queuedCommands += 1
      const execute = () => this.receive(client, event.data)
      const type =
        typeof event.data === 'object' && event.data !== null
          ? (event.data as Record<string, unknown>).type
          : undefined
      if (type === 'close') client.closing = true
      // An ack never waits behind an attach that is waiting for its source to be ready: that
      // attach's own replay needs the acks to keep flowing.
      if (type === 'publish' || type === 'request' || type === 'heartbeat' || type === 'ack') {
        const predecessor = type === 'publish' ? client.publishPending : Promise.resolve()
        const active = predecessor.then(execute).finally(() => {
          client.queuedCommands -= 1
        })
        if (type === 'publish') client.publishPending = active.catch(() => undefined)
        client.activeCommands.add(active)
        void active.finally(() => client.activeCommands.delete(active)).catch(() => undefined)
        return
      }
      client.pending = client.pending
        .then(execute)
        .finally(() => {
          client.queuedCommands -= 1
        })
        .catch(() => undefined)
    }
    port.onmessageerror = () => {
      void this.enqueueClientClose(client)
    }
    port.start()
  }

  reportConnection(state: 'opened' | 'closed' | 'reconnected'): void {
    if (state === 'opened') this.activeConnections += 1
    if (state === 'closed') this.activeConnections = Math.max(0, this.activeConnections - 1)
    this.telemetryEvent(`physical-connection-${state}`)
    this.telemetryGauge('natsail.browser.broker.connections.active', this.activeConnections)
  }

  inspect(): BrowserBrokerStats {
    let subscriptionCount = 0
    for (const source of this.allSources()) subscriptionCount += source.subscriptions.size
    return {
      tabCount: this.tabCount(),
      activeConnectionCount: this.activeConnections,
      physicalSourceCount: this.sourceCount(),
      subscriptionCount,
      queuedItems: this.queuedItems,
      queuedBytes: this.queuedBytes,
    }
  }

  async sweepIdleClients(at = this.now()): Promise<void> {
    await Promise.all(
      [...this.clients.values()]
        .filter(
          (client) => client.queuedCommands === 0 && at - client.lastSeenAt >= this.clientTimeoutMs
        )
        .map((client) => this.enqueueClientClose(client))
    )
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    if (this.sweepTimer) clearInterval(this.sweepTimer)
    try {
      await Promise.all(
        [...this.clients.values()].flatMap((client) => [client.pending, ...client.activeCommands])
      )
      await Promise.all([...this.clients.values()].map((client) => this.closeClient(client)))
      await Promise.all(this.allSources().map((source) => this.teardownSource(source)))
      await this.closeIdleResources()
    } finally {
      for (const store of this.credentialStores.values()) store.dispose()
      this.credentialStores.clear()
    }
  }

  private async receive(client: HostClient, value: unknown): Promise<void> {
    if (this.closed || client.closed) return
    let command: BrowserBrokerCommand
    try {
      command = parseBrowserBrokerCommand(value)
    } catch (error) {
      const candidate = typeof value === 'object' && value !== null ? value : {}
      const rawId = (candidate as Record<string, unknown>).requestId
      if (Number.isSafeInteger(rawId) && (rawId as number) > 0) {
        this.postFailure(client, rawId as number, error)
      }
      return
    }

    try {
      const handled = await this.handleCommand(client, command)
      this.postResult(client, command.requestId, handled.result, handled.transfers)
    } catch (error) {
      this.postFailure(client, command.requestId, error)
    }
  }

  private async handleCommand(
    client: HostClient,
    command: BrowserBrokerCommand
  ): Promise<{ readonly result?: unknown; readonly transfers?: Transferable[] }> {
    if (command.type === 'hello') {
      await this.hello(client, command)
      return { result: { protocolVersion: NATS_BROWSER_BROKER_PROTOCOL_VERSION } }
    }
    if (command.type === 'close') {
      await Promise.all([...client.activeCommands])
      await this.closeClient(client)
      return {}
    }
    if (!client.identity || !client.credentialKey) {
      throw new BrowserBrokerError('not-connected', 'hello must be the first command on a port')
    }

    switch (command.type) {
      case 'attach':
        await this.attach(client, command)
        return {}
      case 'detach':
        await this.detach(client, command.subscriptionId)
        return {}
      case 'ack':
        this.ack(client, command)
        return {}
      case 'refresh-credentials': {
        const incoming = new Uint8Array(command.credentials)
        let listenerFailure: unknown
        try {
          listenerFailure = this.credentialStores
            .get(client.credentialKey)!
            .update(command.credentialRevision, incoming)
        } finally {
          incoming.fill(0)
        }
        if (listenerFailure !== undefined) {
          await this.invalidateIdentity(client, client.credentialKey)
          throw new BrowserBrokerError(
            'source-failed',
            'A source rejected the refreshed credentials; the broker identity was closed'
          )
        }
        return {}
      }
      case 'publish': {
        if (!this.options.publish) {
          throw new BrowserBrokerError('unavailable', 'Brokered publish is not configured')
        }
        await this.withResources(async () => {
          await this.options.publish!(
            this.operationContext(client, command.operation, command.data)
          )
          this.telemetryEvent('publish')
        })
        return {}
      }
      case 'request': {
        if (!this.options.request) {
          throw new BrowserBrokerError('unavailable', 'Brokered request is not configured')
        }
        const response = await this.withResources(() =>
          this.options.request!(this.operationContext(client, command.operation, command.data))
        )
        if (!(response instanceof Uint8Array)) {
          throw new BrowserBrokerError('source-failed', 'Brokered request must return Uint8Array')
        }
        const result = copyBuffer(response)
        this.telemetryEvent('request')
        return { result, transfers: [result] }
      }
      case 'restart':
        await this.restart(client, command.subscriptionId)
        return {}
      case 'stats':
        return { result: this.inspect() }
      case 'heartbeat':
        return {}
      default:
        throw new BrowserBrokerError('invalid-command', 'Unexpected hello command')
    }
  }

  private async hello(
    client: HostClient,
    command: Extract<BrowserBrokerCommand, { type: 'hello' }>
  ): Promise<void> {
    if (client.identity) {
      if (identityKey(client.identity) !== identityKey(command.identity)) {
        throw new BrowserBrokerError(
          'identity-mismatch',
          'Tenant and authentication context are immutable on a broker port'
        )
      }
      throw new BrowserBrokerError('invalid-state', 'hello was already accepted on this port')
    }
    const identity = cloneIdentity(command.identity)
    const key = identityKey(identity)
    const incoming = new Uint8Array(command.credentials)
    let store = this.credentialStores.get(key)
    let listenerFailure: unknown
    try {
      if (!store) {
        store = new MutableCredentials(command.credentialRevision, incoming)
        this.credentialStores.set(key, store)
      } else {
        listenerFailure = store.accept(command.credentialRevision, incoming)
      }
    } finally {
      incoming.fill(0)
    }
    if (listenerFailure !== undefined) {
      await this.invalidateIdentity(client, key)
      throw new BrowserBrokerError(
        'source-failed',
        'A source rejected the refreshed credentials; the broker identity was closed'
      )
    }
    client.identity = identity
    client.credentialKey = key
    this.telemetryEvent('tab-connected')
    this.recordTabTelemetry()
  }

  private async attach(
    client: HostClient,
    command: Extract<BrowserBrokerCommand, { type: 'attach' }>
  ): Promise<void> {
    await this.awaitIdleResources()
    this.assertOpenClient(client)
    if (client.subscriptions.has(command.subscriptionId)) {
      throw new BrowserBrokerError(
        'subscription-exists',
        `Subscription ${command.subscriptionId} already exists`
      )
    }
    const identity = client.identity!
    const shared = this.sources.get(sourceKey(identity, command.source))
    if (shared && shared.descriptor.contract !== command.source.contract) {
      throw new BrowserBrokerError(
        'contract-mismatch',
        `Source ${command.source.key} is active with a different contract`
      )
    }
    const retained = shared && this.retainedAfter(shared, command.resumeAfter)
    let source: PhysicalSource
    let created = false
    if (shared && retained) {
      source = shared
    } else {
      // The shared log cannot serve this start, so this subscription gets a source of its own.
      const opened = this.openSource(identity, command.source, command.resumeAfter, !shared)
      if ('error' in opened) {
        await opened.released
        await this.closeIdleResources().catch(() => {
          this.telemetryEvent('idle-resource-close-failed')
        })
        throw opened.error
      }
      source = opened.source
      created = true
      // The source factory can close this tab synchronously, before it holds a subscription.
      if (client.closed) {
        await this.scheduleTeardown(source)
        this.assertOpenClient(client)
      }
    }
    if (source.idleTimer) {
      clearTimeout(source.idleTimer)
      source.idleTimer = undefined
    }

    const subscription: HostSubscription = {
      id: command.subscriptionId,
      client,
      source,
      replay: [],
      replayBytes: 0,
      pending: [],
      pendingBytes: 0,
      inflight: undefined,
      nextBatchId: 1,
      lastCursor: copyCursor(command.resumeAfter),
      resumeRequired: false,
      catchUp: undefined,
    }
    client.subscriptions.set(subscription.id, subscription)
    source.subscriptions.add(subscription)
    // A new source's log holds only what it delivered after this subscription's start.
    this.replay(subscription, created ? source.log : retained!)
    this.postState(subscription, 'connecting')
    this.assertAttached(subscription)
    this.flush(subscription)
    this.assertAttached(subscription)
    this.telemetryEvent('subscription-attached')

    try {
      const snapshot = source.handle.getSnapshot()
      if (!created && snapshot.phase === 'error') {
        await this.restartSource(source)
        this.assertAttached(subscription)
      }
      await source.handle.ready
      this.assertAttached(subscription)
      if (!subscription.resumeRequired) {
        subscription.catchUp =
          subscription.replay.length +
          subscription.pending.length +
          (subscription.inflight?.items ?? 0)
        this.postLiveWhenCaughtUp(subscription)
        this.flush(subscription)
        this.assertAttached(subscription)
      }
      this.recordQueueTelemetry()
    } catch (error) {
      if (client.subscriptions.get(subscription.id) === subscription) {
        client.subscriptions.delete(subscription.id)
        source.subscriptions.delete(subscription)
        this.dropQueue(subscription)
        if (source.subscriptions.size === 0) await this.scheduleTeardown(source)
      }
      throw error
    }
  }

  /**
   * The shared log entries a subscription needs to continue after `resumeAfter`, or from the
   * source's start without one. Undefined when the log no longer holds all of them.
   */
  private retainedAfter(
    source: PhysicalSource,
    resumeAfter: BrowserBrokerCursor | undefined
  ): readonly LogEntry[] | undefined {
    // A source without cursors has no history to replay or reopen from, so a tab joins it live.
    if (source.cursorless) return resumeAfter === undefined ? [] : undefined
    const complete = !source.logTruncated
    if (resumeAfter === undefined) {
      return complete && source.openedAfter === undefined ? source.log : undefined
    }
    const index = source.log.findIndex((entry) => cursorsEqual(entry.cursor, resumeAfter))
    if (index >= 0) return source.log.slice(index + 1)
    return complete && cursorsEqual(source.openedAfter, resumeAfter) ? source.log : undefined
  }

  // Live waits until the tab acknowledged every item queued before the source was ready.
  private postLiveWhenCaughtUp(subscription: HostSubscription): void {
    if (subscription.catchUp === undefined || subscription.catchUp > 0) return
    subscription.catchUp = undefined
    this.postState(subscription, 'live', undefined, subscription.lastCursor)
  }

  // Synchronous so the source is registered and gains its first subscription in one turn; no other
  // tab can find it half-open or tear it down before the opener attaches.
  private openSource(
    identity: BrowserBrokerIdentity,
    descriptor: BrowserBrokerSourceDescriptor,
    resumeAfter: BrowserBrokerCursor | undefined,
    shared: boolean
  ):
    | { readonly source: PhysicalSource }
    | { readonly error: unknown; readonly released: Promise<void> } {
    this.resourcesActive = true
    // A shared key is a JSON array followed by the descriptor key, so a private key never matches one.
    const key = shared
      ? sourceKey(identity, descriptor)
      : `private\u0000${(this.privateSourceNumber += 1)}\u0000${sourceKey(identity, descriptor)}`
    let handle: SessionHandle<BrowserBrokerDelivery> | undefined
    let physical: PhysicalSource | undefined
    let unsubscribe: () => void = () => undefined
    try {
      const credentials = this.credentialStores.get(identityKey(identity))
      if (!credentials) throw new BrowserBrokerError('not-connected', 'Credentials are unavailable')
      const source = this.options.createSource({
        identity: cloneIdentity(identity),
        descriptor: Object.freeze({ ...descriptor }),
        credentials,
        ...(resumeAfter === undefined ? {} : { resumeAfter: copyCursor(resumeAfter) }),
      })
      handle = this.options.sessions.acquire(
        defineSession({ key, contract: descriptor.contract, source })
      )
      physical = {
        key,
        identityKey: identityKey(identity),
        identity: cloneIdentity(identity),
        descriptor: Object.freeze({ ...descriptor }),
        handle,
        subscriptions: new Set(),
        unsubscribe: () => unsubscribe(),
        shared,
        openedAfter: copyCursor(resumeAfter),
        cursorless: false,
        log: [],
        logBytes: 0,
        logTruncated: false,
        lastValueRevision: 0,
        idleTimer: undefined,
        closed: false,
      }
      unsubscribe = handle.subscribe(() => this.observeSource(physical!))
      if (shared) this.sources.set(key, physical)
      else this.privateSources.add(physical)
      this.syncSource(physical)
      this.telemetryEvent('physical-source-opened')
      this.telemetryGauge('natsail.browser.broker.sources.active', this.sourceCount())
      return { source: physical }
    } catch (error) {
      if (physical) {
        physical.closed = true
        if (this.sources.get(key) === physical) this.sources.delete(key)
        this.privateSources.delete(physical)
      }
      // Cleanup runs deferred so a throwing registry cannot replace the open failure.
      const opened = handle
      const released = Promise.resolve()
        .then(() => {
          unsubscribe()
          return opened?.release()
        })
        .catch(() => {
          this.telemetryEvent('physical-source-release-failed')
        })
      return { error, released }
    }
  }

  // The session isolates listener throws, so an invalid live delivery must fail the source here.
  private observeSource(source: PhysicalSource): void {
    try {
      this.syncSource(source)
    } catch {
      this.failSource(source)
    }
  }

  // Unregisters before any post or telemetry, so a synchronous hook cannot re-enter or reuse it.
  private failSource(source: PhysicalSource): void {
    if (source.closed) return
    this.unregisterSource(source)
    const subscriptions = [...source.subscriptions]
    for (const subscription of subscriptions) {
      const client = subscription.client
      if (client.subscriptions.get(subscription.id) === subscription) {
        client.subscriptions.delete(subscription.id)
      }
      source.subscriptions.delete(subscription)
      this.dropQueue(subscription, false)
    }
    this.recordQueueTelemetry()
    this.telemetryEvent('physical-source-failed')
    for (const subscription of subscriptions) {
      this.postState(subscription, 'error', 'source-error', subscription.lastCursor)
    }
    void this.releaseSource(source).catch(() => {
      this.telemetryEvent('idle-resource-close-failed')
    })
  }

  private syncSource(source: PhysicalSource): void {
    if (!source || source.closed) return
    const snapshot = source.handle.getSnapshot()
    if (snapshot.valueRevision > source.lastValueRevision && snapshot.value !== undefined) {
      source.lastValueRevision = snapshot.valueRevision
      this.appendDelivery(source, snapshot.value)
    }
    if (snapshot.phase === 'error') {
      // A source that cannot continue after its cursor lets each tab rebuild from the start.
      const state =
        snapshot.error instanceof BrowserBrokerError && snapshot.error.code === 'resume-required'
          ? 'resume-required'
          : 'error'
      for (const subscription of source.subscriptions) {
        this.postState(subscription, state, 'source-error', subscription.lastCursor)
      }
    } else if (snapshot.phase === 'closed') {
      for (const subscription of source.subscriptions) {
        this.postState(subscription, 'closed', undefined, subscription.lastCursor)
      }
    }
  }

  private appendDelivery(source: PhysicalSource, delivery: BrowserBrokerDelivery): void {
    if (!(delivery.data instanceof Uint8Array)) {
      throw new BrowserBrokerError('source-failed', 'Source delivery data must be Uint8Array')
    }
    if (delivery.cursor !== undefined) parseCursor(delivery.cursor)
    const entry: LogEntry = {
      data: copyBytes(delivery.data),
      ...(delivery.cursor === undefined ? {} : { cursor: copyCursor(delivery.cursor) }),
    }
    source.cursorless = entry.cursor === undefined
    source.log.push(entry)
    source.logBytes += entry.data.byteLength
    while (source.log.length > this.maxRetainedItems || source.logBytes > this.maxRetainedBytes) {
      const removed = source.log.shift()
      if (!removed) break
      source.logBytes -= removed.data.byteLength
      source.logTruncated = true
    }
    for (const subscription of source.subscriptions) this.enqueue(subscription, entry)
    this.recordQueueTelemetry()
  }

  private replay(subscription: HostSubscription, entries: readonly LogEntry[]): void {
    let bytes = 0
    for (const entry of entries) bytes += entry.data.byteLength
    subscription.replay = [...entries]
    subscription.replayBytes = bytes
    subscription.client.replayItems += entries.length
    subscription.client.replayBytes += bytes
    this.trackQueue(subscription.client, entries.length, bytes)
  }

  private enqueue(subscription: HostSubscription, entry: LogEntry): void {
    if (subscription.resumeRequired || !this.attached(subscription)) return
    const client = subscription.client
    const bytes = entry.data.byteLength
    if (
      bytes > this.maxBatchBytes ||
      client.queuedItems - client.replayItems + 1 > this.maxTabQueueItems ||
      client.queuedBytes - client.replayBytes + bytes > this.maxTabQueueBytes
    ) {
      this.requireResume(subscription)
      return
    }
    subscription.pending.push(entry)
    subscription.pendingBytes += bytes
    this.trackQueue(client, 1, bytes)
    this.flush(subscription)
  }

  // Queue counters change only here, so the delivery, flush, and ack paths never walk subscriptions.
  private trackQueue(client: HostClient, items: number, bytes: number): void {
    client.queuedItems += items
    client.queuedBytes += bytes
    this.queuedItems += items
    this.queuedBytes += bytes
  }

  private dropQueue(subscription: HostSubscription, record = true): void {
    const client = subscription.client
    client.replayItems -= subscription.replay.length
    client.replayBytes -= subscription.replayBytes
    this.trackQueue(
      client,
      -(
        subscription.replay.length +
        subscription.pending.length +
        (subscription.inflight?.items ?? 0)
      ),
      -(subscription.replayBytes + subscription.pendingBytes + (subscription.inflight?.bytes ?? 0))
    )
    subscription.replay = []
    subscription.replayBytes = 0
    subscription.pending = []
    subscription.pendingBytes = 0
    subscription.inflight = undefined
    if (record) this.recordQueueTelemetry()
  }

  // A post to a broken port closes its client synchronously, detaching subscriptions mid-operation.
  private attached(subscription: HostSubscription): boolean {
    const client = subscription.client
    return !client.closed && client.subscriptions.get(subscription.id) === subscription
  }

  private assertOpenClient(client: HostClient): void {
    if (client.closed) throw new BrowserBrokerError('unavailable', 'The broker port closed')
  }

  // A closed client means the port failed; a detach on an open client means the source failed.
  private assertAttached(subscription: HostSubscription): void {
    if (this.attached(subscription)) return
    this.assertOpenClient(subscription.client)
    throw new BrowserBrokerError('source-failed', 'The physical broker source failed')
  }

  private requireResume(subscription: HostSubscription): void {
    subscription.resumeRequired = true
    subscription.catchUp = undefined
    this.dropQueue(subscription)
    this.postState(subscription, 'resume-required', 'lagged', subscription.lastCursor)
    this.telemetryEvent('tab-lagged')
  }

  private flush(subscription: HostSubscription): void {
    if (
      subscription.resumeRequired ||
      subscription.inflight !== undefined ||
      subscription.replay.length + subscription.pending.length === 0
    ) {
      return
    }
    const entries: LogEntry[] = []
    let bytes = 0
    while (entries.length < this.maxBatchItems) {
      const replayed = subscription.replay.length > 0
      const next = replayed ? subscription.replay[0] : subscription.pending[0]
      if (!next) break
      if (entries.length > 0 && bytes + next.data.byteLength > this.maxBatchBytes) break
      if (replayed) {
        // In flight, the entry is part of the tab queue like any other.
        subscription.replay.shift()
        subscription.replayBytes -= next.data.byteLength
        subscription.client.replayItems -= 1
        subscription.client.replayBytes -= next.data.byteLength
      } else {
        subscription.pending.shift()
        subscription.pendingBytes -= next.data.byteLength
      }
      entries.push(next)
      bytes += next.data.byteLength
    }
    const cursor = copyCursor(entries.at(-1)?.cursor)
    const inflight: InflightBatch = {
      id: subscription.nextBatchId,
      entries,
      items: entries.length,
      bytes,
      ...(cursor === undefined ? {} : { cursor }),
    }
    subscription.nextBatchId += 1
    subscription.inflight = inflight

    const items = entries.map((entry) => {
      const data = copyBuffer(entry.data)
      return {
        data,
        ...(entry.cursor === undefined ? {} : { cursor: copyCursor(entry.cursor) }),
      }
    })
    const message: BrowserBrokerBatchMessage = {
      ...envelope(),
      type: 'batch',
      subscriptionId: subscription.id,
      batchId: inflight.id,
      items,
    }
    this.post(
      subscription.client,
      message,
      items.map((item) => item.data)
    )
  }

  private ack(client: HostClient, command: Extract<BrowserBrokerCommand, { type: 'ack' }>): void {
    const subscription = this.subscription(client, command.subscriptionId)
    const inflight = subscription.inflight
    if (!inflight || inflight.id !== command.batchId) {
      throw new BrowserBrokerError('invalid-state', 'The acknowledgement batch is not in flight')
    }
    if (!cursorsEqual(inflight.cursor, command.cursor)) {
      throw new BrowserBrokerError('invalid-state', 'The acknowledgement cursor does not match')
    }
    subscription.lastCursor = copyCursor(command.cursor)
    subscription.inflight = undefined
    this.trackQueue(client, -inflight.items, -inflight.bytes)
    if (subscription.catchUp !== undefined) {
      subscription.catchUp -= inflight.items
      this.postLiveWhenCaughtUp(subscription)
    }
    this.flush(subscription)
    this.recordQueueTelemetry()
  }

  private async restart(client: HostClient, subscriptionId: string): Promise<void> {
    const subscription = this.subscription(client, subscriptionId)
    await this.restartSource(subscription.source)
  }

  private async restartSource(source: PhysicalSource): Promise<void> {
    this.telemetryEvent('physical-source-reconnect')
    await source.handle.restart()
  }

  private subscription(client: HostClient, subscriptionId: string): HostSubscription {
    const subscription = client.subscriptions.get(subscriptionId)
    if (!subscription) {
      throw new BrowserBrokerError(
        'subscription-missing',
        `Subscription ${subscriptionId} does not exist`
      )
    }
    return subscription
  }

  private async detach(client: HostClient, subscriptionId: string): Promise<void> {
    const subscription = this.subscription(client, subscriptionId)
    client.subscriptions.delete(subscriptionId)
    subscription.source.subscriptions.delete(subscription)
    this.dropQueue(subscription)
    this.telemetryEvent('subscription-detached')
    if (subscription.source.subscriptions.size === 0) {
      await this.scheduleTeardown(subscription.source)
    }
  }

  private async scheduleTeardown(source: PhysicalSource): Promise<void> {
    if (source.closed || source.idleTimer) return
    // No other tab can attach to a private source, so it closes with its subscription. A source
    // that cannot resume after its cursor never recovers, and a later tab must not find it in
    // place of a new one.
    if (
      this.idleTeardownMs === 0 ||
      !source.shared ||
      source.handle.getSnapshot().error instanceof BrowserBrokerResumeRequiredError
    ) {
      await this.teardownSource(source)
      return
    }
    source.idleTimer = setTimeout(() => {
      source.idleTimer = undefined
      if (source.subscriptions.size === 0) void this.teardownSource(source)
    }, this.idleTeardownMs)
  }

  private async teardownSource(source: PhysicalSource): Promise<void> {
    if (source.closed) return
    this.unregisterSource(source)
    await this.releaseSource(source)
  }

  private unregisterSource(source: PhysicalSource): void {
    source.closed = true
    if (source.idleTimer) clearTimeout(source.idleTimer)
    source.unsubscribe()
    if (this.sources.get(source.key) === source) this.sources.delete(source.key)
    this.privateSources.delete(source)
  }

  private async releaseSource(source: PhysicalSource): Promise<void> {
    await source.handle.release().catch(() => undefined)
    source.log = []
    source.logBytes = 0
    this.telemetryEvent('physical-source-closed')
    this.telemetryGauge('natsail.browser.broker.sources.active', this.sourceCount())
    this.cleanupCredentials(source.identityKey)
    if (this.sourceCount() === 0) await this.closeIdleResources()
  }

  private operationContext(
    client: HostClient,
    operation: string,
    data: ArrayBuffer
  ): BrowserBrokerOperationContext {
    return {
      identity: cloneIdentity(client.identity!),
      operation,
      data: new Uint8Array(data),
      credentials: this.credentialStores.get(client.credentialKey!)!,
    }
  }

  private async awaitIdleResources(): Promise<void> {
    await this.idleResourceClose?.catch(() => undefined)
  }

  private async withResources<T>(operation: () => T | Promise<T>): Promise<T> {
    await this.awaitIdleResources()
    this.resourcesActive = true
    this.activeOperations += 1
    try {
      return await operation()
    } finally {
      this.activeOperations -= 1
      if (this.activeOperations === 0 && this.sourceCount() === 0) {
        await this.closeIdleResources().catch(() => {
          this.telemetryEvent('idle-resource-close-failed')
        })
      }
    }
  }

  private closeIdleResources(): Promise<void> {
    if (
      !this.resourcesActive ||
      !this.options.closeIdleResources ||
      this.sourceCount() > 0 ||
      this.activeOperations > 0
    ) {
      return Promise.resolve()
    }
    if (this.idleResourceClose) return this.idleResourceClose
    const closing = Promise.resolve().then(() => this.options.closeIdleResources!())
    this.idleResourceClose = closing
    void closing.then(
      () => {
        this.resourcesActive = false
        if (this.idleResourceClose === closing) this.idleResourceClose = undefined
      },
      () => {
        if (this.idleResourceClose === closing) this.idleResourceClose = undefined
      }
    )
    return closing
  }

  private closeClient(client: HostClient): Promise<void> {
    client.closeDone ??= this.finishClientClose(client)
    return client.closeDone
  }

  private async finishClientClose(client: HostClient): Promise<void> {
    if (client.closed) return
    client.closing = true
    client.closed = true
    for (const subscription of [...client.subscriptions.values()]) {
      await this.detach(client, subscription.id).catch(() => undefined)
    }
    this.clients.delete(client.port)
    client.port.onmessage = null
    client.port.onmessageerror = null
    if (client.identity) {
      this.telemetryEvent('tab-disconnected')
      this.recordTabTelemetry()
    }
    if (client.credentialKey) this.cleanupCredentials(client.credentialKey)
  }

  private async invalidateIdentity(current: HostClient, key: string): Promise<void> {
    const invalidate = async (client: HostClient) => {
      if (client.credentialKey !== key) return
      const subscriptions = [...client.subscriptions.values()]
      for (const subscription of subscriptions) {
        this.postState(subscription, 'error', 'source-error', subscription.lastCursor)
        await this.detach(client, subscription.id).catch(() => undefined)
      }
      delete client.identity
      delete client.credentialKey
      this.telemetryEvent('identity-closed')
    }
    const invalidations = [...this.clients.values()]
      .filter((client) => client.credentialKey === key)
      .map((client) => {
        if (client === current) return invalidate(client)
        const queued = client.pending.then(() => invalidate(client))
        client.pending = queued.catch(() => undefined)
        return queued
      })
    await Promise.all(invalidations)
    this.cleanupCredentials(key)
    this.recordTabTelemetry()
  }

  private enqueueClientClose(client: HostClient): Promise<void> {
    if (client.closeDone) return client.closeDone
    client.closing = true
    const close = client.pending
      .then(() => Promise.all([...client.activeCommands]))
      .then(() => this.closeClient(client))
    client.pending = close.catch(() => undefined)
    return close
  }

  private cleanupCredentials(key: string): void {
    const usedByClient = [...this.clients.values()].some((client) => client.credentialKey === key)
    const usedBySource = this.allSources().some((source) => source.identityKey === key)
    if (usedByClient || usedBySource) return
    this.credentialStores.get(key)?.dispose()
    this.credentialStores.delete(key)
  }

  private postResult(
    client: HostClient,
    id: number,
    result?: unknown,
    transfers: Transferable[] = []
  ): void {
    if (client.closed && result !== undefined) return
    const message: BrowserBrokerResult = {
      ...envelope(),
      type: 'result',
      requestId: id,
      ok: true,
      ...(result === undefined ? {} : { result }),
    }
    this.post(client, message, transfers)
  }

  private postFailure(client: HostClient, id: number, error: unknown): void {
    const failure =
      error instanceof BrowserBrokerError
        ? error
        : new BrowserBrokerError(
            'source-failed',
            error instanceof Error ? error.message : String(error)
          )
    const message: BrowserBrokerResult = {
      ...envelope(),
      type: 'result',
      requestId: id,
      ok: false,
      error: { code: failure.code, message: failure.message },
    }
    this.post(client, message)
  }

  private postState(
    subscription: HostSubscription,
    state: BrowserBrokerStateMessage['state'],
    reason?: BrowserBrokerStateMessage['reason'],
    cursor?: BrowserBrokerCursor
  ): void {
    this.post(subscription.client, {
      ...envelope(),
      type: 'state',
      subscriptionId: subscription.id,
      state,
      ...(reason === undefined ? {} : { reason }),
      ...(cursor === undefined ? {} : { cursor: copyCursor(cursor) }),
    } satisfies BrowserBrokerStateMessage)
  }

  private telemetryEvent(action: string): void {
    if (!this.telemetry.enabled) return
    this.telemetry.counter('natsail.browser.broker.events', 1, {
      action,
      source: 'browser-broker',
    })
  }

  private telemetryGauge(name: NatsailTelemetryGaugeName, value: number): void {
    this.telemetry.gauge(name, value, browserBrokerAttributes)
  }

  private recordQueueTelemetry(): void {
    if (!this.telemetry.enabled) return
    this.telemetryGauge('natsail.browser.broker.queue.depth', this.queuedItems)
    this.telemetryGauge('natsail.browser.broker.queue.bytes', this.queuedBytes)
  }

  private recordTabTelemetry(): void {
    if (!this.telemetry.enabled) return
    this.telemetryGauge('natsail.browser.broker.tabs.active', this.tabCount())
  }

  private allSources(): PhysicalSource[] {
    return [...this.sources.values(), ...this.privateSources]
  }

  private sourceCount(): number {
    return this.sources.size + this.privateSources.size
  }

  private tabCount(): number {
    let count = 0
    for (const client of this.clients.values()) if (client.identity !== undefined) count += 1
    return count
  }

  private post(
    client: HostClient,
    message: BrowserBrokerMessage,
    transfers: Transferable[] = []
  ): void {
    try {
      client.port.postMessage(message, transfers)
    } catch {
      void this.closeClient(client)
    }
  }

  private now(): number {
    return this.telemetry.now()
  }
}

/** Creates the protocol-v1 host that belongs in a SharedWorker global scope. */
export function createBrowserBrokerWorker(
  options: BrowserBrokerWorkerOptions
): BrowserBrokerWorkerHost {
  return new DefaultBrowserBrokerWorkerHost(options)
}
