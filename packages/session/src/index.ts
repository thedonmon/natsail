import { createNatsailTelemetryReporter, createNatsailWorkController } from '@natsail/core'
import type {
  CoreSubscriptionOptions,
  NatsailTelemetryAttributes,
  NatsailTelemetryClock,
  NatsailTelemetryReporter,
  NatsailTelemetrySink,
  NatsailWorkBudget,
  NatsRuntime,
  SubscriptionLease,
} from '@natsail/core'

export type SessionPhase = 'connecting' | 'live' | 'closed' | 'error'

export interface SessionSnapshot<T> {
  phase: SessionPhase
  revision: number
  /** Increments only when the source delivers a value. */
  valueRevision: number
  value?: T
  error?: unknown
}

export type SessionListener = () => void

export type SessionSource<T> = (accept: (value: T) => Promise<void>) => SubscriptionLease

export type SessionReducer<Value, State> = (state: State, value: Value) => State | Promise<State>

export interface NatsailReducingSessionOptions {
  /** Yields between serial reducer applications after this cooperative slice is consumed. */
  readonly workBudget?: NatsailWorkBudget
  /** Adapter-owned reporter used only for low-cardinality work-yield measurements. */
  readonly telemetry?: NatsailTelemetryReporter
}

/** One validated logical source shared by every framework adapter. */
export interface SessionDefinition<T> {
  readonly key: string
  /** Stable description of every source option that affects delivery semantics. */
  readonly contract: string
  readonly source: SessionSource<T>
}

export class SessionContractMismatchError extends Error {
  readonly name = 'SessionContractMismatchError'

  constructor(
    readonly key: string,
    readonly activeContract: string,
    readonly requestedContract: string
  ) {
    super(
      `NATS session ${key} is already active with contract ${activeContract}; requested ${requestedContract}`
    )
  }
}

export interface SessionInspection {
  readonly key: string
  readonly contract?: string
  readonly phase: SessionPhase
  readonly references: number
  readonly revision: number
  readonly valueRevision: number
  readonly idle: boolean
}

export interface SessionRegistryInspection {
  readonly closed: boolean
  readonly activeSessions: number
  readonly sessions: readonly SessionInspection[]
}

export type SessionRegistryEventType =
  | 'opened'
  | 'retained'
  | 'released'
  | 'restarting'
  | 'updated'
  | 'closed'
  /** A snapshot listener threw. Other listeners and the source are unaffected. */
  | 'listener-failed'

/** One session's lifecycle, reference, or snapshot change. */
export interface SessionLifecycleEvent {
  readonly type: SessionRegistryEventType
  readonly key: string
  readonly contract?: string
  readonly at: number
  readonly phase: SessionPhase
  readonly references: number
  readonly revision: number
  readonly valueRevision: number
  /** The session error, or the listener's error for `listener-failed`. */
  readonly error?: unknown
}

/** A slow `events` reader lost its oldest events; `inspect()` returns current state. */
export interface SessionRegistryOverflowEvent {
  readonly type: 'overflow'
  readonly at: number
  readonly dropped: number
  readonly capacity: number
}

export type SessionRegistryEvent = SessionLifecycleEvent | SessionRegistryOverflowEvent

export interface SessionHandle<T> {
  readonly key: string
  readonly ready: Promise<void>
  getSnapshot(): SessionSnapshot<T>
  subscribe(listener: SessionListener): () => void
  /** Reopens this logical source while preserving its shared handle and latest value. */
  restart(): Promise<void>
  release(): Promise<void>
}

export interface SessionRegistry {
  acquire<T>(definition: SessionDefinition<T>): SessionHandle<T>
  acquire<T>(key: string, source: SessionSource<T>): SessionHandle<T>
  /** Restarts an active logical session by key. */
  restart(key: string): Promise<void>
  /** Multicasts lifecycle and reference-count changes for leak and recovery diagnostics. */
  readonly events: AsyncIterable<SessionRegistryEvent>
  /** Returns a point-in-time view of every active logical session. */
  inspect(): SessionRegistryInspection
  close(): Promise<void>
}

export interface SessionRegistryOptions {
  /** Delay before closing a session with no callers. Defaults to 0. */
  idleCloseMs?: number
  /** Per-iterator `events` capacity. Oldest events are dropped with an `overflow` event. Defaults to 256. */
  maxBufferedEvents?: number
  /** Optional synchronous measurement sink. Session keys and contracts are never included. */
  telemetry?: NatsailTelemetrySink
  /** Low-cardinality primitive attributes added to each session measurement. */
  telemetryAttributes?: NatsailTelemetryAttributes
  /** Monotonic telemetry clock override, primarily for deterministic hosts and tests. */
  telemetryClock?: NatsailTelemetryClock
}

type Deferred<T> = {
  promise: Promise<T>
  resolve(value: T | PromiseLike<T>): void
  reject(reason: unknown): void
}

function deferred<T>(): Deferred<T> {
  let resolve!: Deferred<T>['resolve']
  let reject!: Deferred<T>['reject']
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

/** Freezes a validated session identity that React and RxJS can share safely. */
export function defineSession<T>(definition: SessionDefinition<T>): SessionDefinition<T> {
  if (definition.key.length === 0) throw new TypeError('Session definition key must not be empty')
  if (definition.contract.length === 0) {
    throw new TypeError('Session definition contract must not be empty')
  }
  return Object.freeze({ ...definition })
}

/** Adapts one Core NATS subscription into a shareable session source. */
export function createCoreSessionSource<T>(
  runtime: NatsRuntime,
  options: CoreSubscriptionOptions<T>
): SessionSource<T> {
  return (accept) => runtime.subscribe(options, accept)
}

/** Folds every source delivery serially before publishing the next snapshot. */
export function createReducingSessionSource<Value, State>(
  source: SessionSource<Value>,
  initialState: () => State,
  reducer: SessionReducer<Value, State>,
  options: NatsailReducingSessionOptions = {}
): SessionSource<State> {
  return (accept) => {
    let state = initialState()
    let pending = Promise.resolve()
    const work =
      options.workBudget === undefined
        ? undefined
        : createNatsailWorkController(options.workBudget, options.telemetry, 'session')

    return source((value) => {
      const update = pending.then(async () => {
        state = await reducer(state, value)
        await work?.checkpoint()
        await accept(state)
      })
      pending = update.catch(() => undefined)
      return update
    })
  }
}

/** Where a resumable source starts a lease: after a cursor, or a full replay from its configured start. */
export type SessionSourceStart<Cursor> = 'start' | { readonly after: Cursor }

/** A source that can continue after a cursor its consumer applied. */
export type ResumableSessionSource<Value, Cursor> = (
  accept: (value: Value) => Promise<void>,
  start: SessionSourceStart<Cursor>
) => SubscriptionLease

export interface ResumableSessionReducer<Value, State, Cursor> {
  readonly initial: () => State
  readonly reduce: SessionReducer<Value, State>
  /** The cursor of one delivery, or `undefined` when it has none. */
  readonly cursor: (value: Value) => Cursor | undefined
  /** True when a lease failed because the source can no longer continue after its cursor. */
  readonly cursorLost: (error: unknown) => boolean
}

/** One published state: `replaying` until the source lease is ready, then `live`. */
export interface ResumableReducedState<State, Cursor> {
  readonly phase: 'replaying' | 'live'
  readonly data: State
  /** The cursor of the newest delivery folded into `data`. */
  readonly cursor?: Cursor
}

/**
 * Folds a resumable source and keeps the newest state and cursor as one pair across leases, so
 * a later lease continues from that state after that cursor. When the cursor is lost, the lease
 * drops the pair and rebuilds from `initial()` with a full replay, publishing `replaying` and
 * then `live`. Only one state value is held.
 */
export function createResumableReducingSessionSource<Value, State, Cursor>(
  source: ResumableSessionSource<Value, Cursor>,
  reducer: ResumableSessionReducer<Value, State, Cursor>
): SessionSource<ResumableReducedState<State, Cursor>> {
  let pair: { readonly state: State; readonly cursor: Cursor } | undefined
  let newest: object | undefined

  return (accept) => {
    const owner = {}
    newest = owner
    const readyState = deferred<void>()
    const closedState = deferred<void>()
    let readySettled = false
    let closing = false
    let attempt: SubscriptionLease | undefined
    let generation = 0
    let state: State
    let cursor: Cursor | undefined
    let live = false
    let pending = Promise.resolve()

    const publish = (phase: 'replaying' | 'live') =>
      accept({ phase, data: state, ...(cursor === undefined ? {} : { cursor }) })
    const settleReady = (error?: unknown) => {
      if (readySettled) return
      readySettled = true
      if (error === undefined) readyState.resolve()
      else readyState.reject(error)
    }
    const fail = (error: unknown) => {
      settleReady(error)
      closedState.reject(error)
    }

    const open = () => {
      const current = ++generation
      const resumed = newest === owner && pair !== undefined
      state = resumed ? pair!.state : reducer.initial()
      cursor = resumed ? pair!.cursor : undefined
      live = false
      pending = Promise.resolve()
      void publish('replaying')
      const lease = source(
        (value) => {
          if (current !== generation) return Promise.resolve()
          const update = pending.then(async () => {
            if (current !== generation) return
            const next = await reducer.reduce(state, value)
            if (current !== generation) return
            state = next
            cursor = reducer.cursor(value) ?? cursor
            // The state and its cursor change together, so a later lease resumes consistently.
            if (newest === owner && cursor !== undefined) pair = { state, cursor }
            if (live) await publish('live')
          })
          pending = update.catch(() => undefined)
          return update
        },
        resumed ? { after: pair!.cursor } : 'start'
      )
      attempt = lease
      const failed = (error: unknown) => {
        if (current !== generation || closing) return
        // A resumed attempt rebuilds once; a full replay that loses its cursor cannot do better.
        if (resumed && reducer.cursorLost(error)) {
          if (newest === owner) pair = undefined
          void lease.close().catch(() => undefined)
          open()
          return
        }
        fail(error)
      }
      lease.ready.then(async () => {
        await pending
        if (current !== generation || closing) return
        live = true
        await publish('live')
        settleReady()
      }, failed)
      lease.closed.then(() => {
        if (current === generation) closedState.resolve()
      }, failed)
    }

    open()
    void readyState.promise.catch(() => undefined)
    void closedState.promise.catch(() => undefined)
    return {
      ready: readyState.promise,
      closed: closedState.promise,
      close: async () => {
        closing = true
        await attempt?.close()
        settleReady()
        closedState.resolve()
      },
    }
  }
}

class SharedSession<T> {
  private snapshot: SessionSnapshot<T> = {
    phase: 'connecting',
    revision: 0,
    valueRevision: 0,
  }
  private readonly listeners = new Set<SessionListener>()
  private lease?: SubscriptionLease
  private currentReady: Promise<void>
  private closePromise?: Promise<void>
  private restartPromise: Promise<void> | undefined
  private references = 0
  private generation = 0
  private closeRequested = false

  constructor(
    readonly key: string,
    readonly contract: string | undefined,
    private readonly source: SessionSource<T>,
    private readonly events: SessionEventStream,
    private readonly telemetry: NatsailTelemetryReporter
  ) {
    this.currentReady = this.start()
    void this.currentReady.catch(() => undefined)
  }

  get ready(): Promise<void> {
    return this.currentReady
  }

  retain(): void {
    this.references += 1
    this.recordReference('retained')
    this.report('retained')
  }

  release(): number {
    this.references -= 1
    this.recordReference('released-reference')
    this.report('released')
    return this.references
  }

  inspect(idle: boolean): SessionInspection {
    return {
      key: this.key,
      ...(this.contract === undefined ? {} : { contract: this.contract }),
      phase: this.snapshot.phase,
      references: this.references,
      revision: this.snapshot.revision,
      valueRevision: this.snapshot.valueRevision,
      idle,
    }
  }

  getSnapshot(): SessionSnapshot<T> {
    return this.snapshot
  }

  subscribe(listener: SessionListener): () => void {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  close(): Promise<void> {
    this.closeRequested = true
    this.closePromise ??= (async () => {
      try {
        await (this.lease?.close() ?? Promise.resolve())
      } finally {
        this.generation += 1
        if (this.snapshot.phase !== 'closed') {
          this.update({
            ...this.snapshot,
            phase: 'closed',
            revision: this.snapshot.revision + 1,
          })
        }
        this.telemetry.counter('natsail.session.lifecycle', 1, {
          action: 'closed',
          phase: 'closed',
          source: 'session',
        })
        this.report('closed')
      }
    })()
    return this.closePromise
  }

  restart(): Promise<void> {
    if (this.closeRequested) {
      return Promise.reject(new Error('The NATS session is closed'))
    }

    if (!this.restartPromise) {
      this.telemetry.counter('natsail.session.lifecycle', 1, {
        action: 'restarting',
        phase: 'reconnecting',
        source: 'session',
      })
      this.report('restarting')
      this.restartPromise = this.restartSession().finally(() => {
        this.restartPromise = undefined
      })
      this.currentReady = this.restartPromise
    }
    return this.restartPromise
  }

  private async start(): Promise<void> {
    const generation = ++this.generation
    try {
      const lease = this.source(async (value) => this.accept(generation, value))
      this.lease = lease
      void lease.closed.then(
        () => this.finish(generation, 'closed'),
        (error: unknown) => this.finish(generation, 'error', error)
      )

      await lease.ready
      if (generation !== this.generation || this.closeRequested) return
      // A lease that already closed or failed stays terminal.
      if (this.snapshot.phase === 'closed' || this.snapshot.phase === 'error') return
      this.update({
        ...this.snapshot,
        phase: 'live',
        revision: this.snapshot.revision + 1,
      })
    } catch (error) {
      this.finish(generation, 'error', error)
      throw error
    }
  }

  private async restartSession(): Promise<void> {
    const previous = this.lease
    this.generation += 1
    const { error: _error, ...current } = this.snapshot
    this.update({
      ...current,
      phase: 'connecting',
      revision: this.snapshot.revision + 1,
    })
    if (previous) {
      await previous.close().catch(() => undefined)
    }
    if (this.closeRequested) {
      throw new Error('The NATS session is closed')
    }

    this.currentReady = this.start()
    void this.currentReady.catch(() => undefined)
    return this.currentReady
  }

  private async accept(generation: number, value: T): Promise<void> {
    if (generation !== this.generation) return
    if (this.snapshot.phase === 'closed' || this.snapshot.phase === 'error') {
      return
    }

    this.update({
      phase: this.snapshot.phase,
      revision: this.snapshot.revision + 1,
      valueRevision: this.snapshot.valueRevision + 1,
      value,
    })
  }

  private finish(generation: number, phase: 'closed' | 'error', error?: unknown): void {
    if (generation !== this.generation || this.closeRequested) return
    if (this.snapshot.phase === 'closed' || this.snapshot.phase === 'error') {
      return
    }

    this.update({
      ...this.snapshot,
      phase,
      revision: this.snapshot.revision + 1,
      ...(error === undefined ? {} : { error }),
    })
  }

  private update(snapshot: SessionSnapshot<T>): void {
    const previousPhase = this.snapshot.phase
    this.snapshot = snapshot
    if (previousPhase !== snapshot.phase) {
      this.telemetry.counter('natsail.session.lifecycle', 1, {
        action: 'phase-change',
        phase: snapshot.phase,
        source: 'session',
      })
    }
    this.report('updated')
    for (const listener of this.listeners) {
      try {
        listener()
      } catch (error) {
        this.report('listener-failed', error)
      }
    }
  }

  private report(type: SessionRegistryEventType, listenerError?: unknown): void {
    if (!this.events.observed) return
    const error = type === 'listener-failed' ? listenerError : this.snapshot.error
    this.events.emit({
      type,
      key: this.key,
      ...(this.contract === undefined ? {} : { contract: this.contract }),
      at: Date.now(),
      phase: this.snapshot.phase,
      references: this.references,
      revision: this.snapshot.revision,
      valueRevision: this.snapshot.valueRevision,
      ...(error === undefined ? {} : { error }),
    })
  }

  private recordReference(action: 'retained' | 'released-reference'): void {
    this.telemetry.counter('natsail.session.references', 1, { action, source: 'session' })
    this.telemetry.gauge('natsail.session.references.active', this.references, {
      source: 'session',
    })
  }
}

type QueuedSessionEvent = {
  event: SessionLifecycleEvent
  previous: QueuedSessionEvent | undefined
  next: QueuedSessionEvent | undefined
}

/** Unread events in order; a merged `updated` moves to the tail in O(1). */
class SessionEventQueue {
  size = 0
  private head: QueuedSessionEvent | undefined
  private tail: QueuedSessionEvent | undefined
  private readonly newest = new Map<string, QueuedSessionEvent>()

  /** Merges into the key's pending update when that is still its newest queued event. */
  mergeUpdate(event: SessionLifecycleEvent): boolean {
    const newest = this.newest.get(event.key)
    if (newest?.event.type !== 'updated') return false
    newest.event = event
    this.unlink(newest)
    this.link(newest)
    return true
  }

  push(event: SessionLifecycleEvent): void {
    const queued: QueuedSessionEvent = { event, previous: undefined, next: undefined }
    this.link(queued)
    this.newest.set(event.key, queued)
  }

  shift(): SessionLifecycleEvent | undefined {
    const queued = this.head
    if (!queued) return undefined
    this.unlink(queued)
    if (this.newest.get(queued.event.key) === queued) this.newest.delete(queued.event.key)
    return queued.event
  }

  clear(): void {
    this.head = undefined
    this.tail = undefined
    this.newest.clear()
    this.size = 0
  }

  private link(queued: QueuedSessionEvent): void {
    queued.previous = this.tail
    queued.next = undefined
    if (this.tail) this.tail.next = queued
    else this.head = queued
    this.tail = queued
    this.size += 1
  }

  private unlink(queued: QueuedSessionEvent): void {
    if (queued.previous) queued.previous.next = queued.next
    else this.head = queued.next
    if (queued.next) queued.next.previous = queued.previous
    else this.tail = queued.previous
    queued.previous = undefined
    queued.next = undefined
    this.size -= 1
  }
}

type SessionEventSubscriber = {
  readonly queue: SessionEventQueue
  /** Pending `next()` calls, resolved in call order. Non-empty only while the queue is empty. */
  readonly waiting: Deferred<IteratorResult<SessionRegistryEvent, undefined>>[]
  closed: boolean
  dropped: number
}

class SessionEventStream implements AsyncIterable<SessionRegistryEvent> {
  private readonly subscribers = new Set<SessionEventSubscriber>()
  private closed = false

  constructor(private readonly capacity = 256) {}

  get observed(): boolean {
    return this.subscribers.size > 0
  }

  [Symbol.asyncIterator](): AsyncIterator<SessionRegistryEvent> {
    const subscriber: SessionEventSubscriber = {
      queue: new SessionEventQueue(),
      waiting: [],
      closed: this.closed,
      dropped: 0,
    }
    if (!subscriber.closed) this.subscribers.add(subscriber)

    return {
      next: () => {
        if (subscriber.dropped > 0) {
          const dropped = subscriber.dropped
          subscriber.dropped = 0
          return Promise.resolve({
            done: false,
            value: { type: 'overflow', at: Date.now(), dropped, capacity: this.capacity },
          })
        }
        const event = subscriber.queue.shift()
        if (event) return Promise.resolve({ done: false, value: event })
        if (subscriber.closed) return Promise.resolve({ done: true, value: undefined })
        const waiting = deferred<IteratorResult<SessionRegistryEvent, undefined>>()
        subscriber.waiting.push(waiting)
        return waiting.promise
      },
      return: async () => {
        subscriber.queue.clear()
        subscriber.dropped = 0
        this.remove(subscriber)
        return { done: true, value: undefined }
      },
    }
  }

  emit(event: SessionLifecycleEvent): void {
    if (this.closed) return
    for (const subscriber of this.subscribers) {
      const waiting = subscriber.waiting.shift()
      if (waiting) {
        waiting.resolve({ done: false, value: event })
        continue
      }
      // Only snapshot updates merge, and never past another event for the same key.
      if (event.type === 'updated' && subscriber.queue.mergeUpdate(event)) continue
      if (subscriber.queue.size === this.capacity) {
        subscriber.queue.shift()
        subscriber.dropped = Math.min(Number.MAX_SAFE_INTEGER, subscriber.dropped + 1)
      }
      subscriber.queue.push(event)
    }
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    for (const subscriber of this.subscribers) this.remove(subscriber)
  }

  private remove(subscriber: SessionEventSubscriber): void {
    subscriber.closed = true
    this.subscribers.delete(subscriber)
    for (const waiting of subscriber.waiting.splice(0)) {
      waiting.resolve({ done: true, value: undefined })
    }
  }
}

class DefaultSessionRegistry implements SessionRegistry {
  private readonly sessions = new Map<string, SharedSession<unknown>>()
  private readonly cleanupTimers = new Map<string, ReturnType<typeof setTimeout>>()
  private closePromise?: Promise<void>
  private closeRequested = false
  private readonly eventStream: SessionEventStream
  private readonly telemetry: NatsailTelemetryReporter

  readonly events: AsyncIterable<SessionRegistryEvent>

  constructor(private readonly options: SessionRegistryOptions) {
    this.eventStream = new SessionEventStream(options.maxBufferedEvents)
    this.events = this.eventStream
    this.telemetry = createNatsailTelemetryReporter({
      ...(options.telemetry === undefined ? {} : { sink: options.telemetry }),
      ...(options.telemetryClock === undefined ? {} : { clock: options.telemetryClock }),
      ...(options.telemetryAttributes === undefined
        ? {}
        : { attributes: options.telemetryAttributes }),
    })
  }

  acquire<T>(definition: SessionDefinition<T>): SessionHandle<T>
  acquire<T>(key: string, source: SessionSource<T>): SessionHandle<T>
  acquire<T>(
    definitionOrKey: SessionDefinition<T> | string,
    sourceArgument?: SessionSource<T>
  ): SessionHandle<T> {
    if (this.closeRequested) {
      throw new Error('The session registry is closed')
    }

    const key = typeof definitionOrKey === 'string' ? definitionOrKey : definitionOrKey.key
    const contract = typeof definitionOrKey === 'string' ? undefined : definitionOrKey.contract
    const source = typeof definitionOrKey === 'string' ? sourceArgument! : definitionOrKey.source

    let session = this.sessions.get(key) as SharedSession<T> | undefined
    if (!session) {
      session = new SharedSession(key, contract, source, this.eventStream, this.telemetry)
      this.sessions.set(key, session as SharedSession<unknown>)
      this.recordLifecycle('opened', 'connecting')
      this.recordActiveSessions()
      if (this.eventStream.observed) {
        this.eventStream.emit({
          type: 'opened',
          key,
          ...(contract === undefined ? {} : { contract }),
          at: Date.now(),
          phase: session.getSnapshot().phase,
          references: 0,
          revision: session.getSnapshot().revision,
          valueRevision: session.getSnapshot().valueRevision,
        })
      }
    } else if (contract !== session.contract) {
      throw new SessionContractMismatchError(
        key,
        session.contract ?? '<unvalidated>',
        contract ?? '<unvalidated>'
      )
    }
    const cleanupTimer = this.cleanupTimers.get(key)
    if (cleanupTimer) {
      clearTimeout(cleanupTimer)
      this.cleanupTimers.delete(key)
    }
    session.retain()

    let released = false
    return {
      key,
      get ready() {
        return session.ready
      },
      getSnapshot: () => session.getSnapshot(),
      subscribe: (listener) => session.subscribe(listener),
      restart: () => session.restart(),
      release: async () => {
        if (released) {
          return
        }
        released = true

        if (session.release() === 0) {
          await this.releaseIdleSession(key, session)
        }
      },
    }
  }

  restart(key: string): Promise<void> {
    if (this.closeRequested) {
      return Promise.reject(new Error('The session registry is closed'))
    }
    const session = this.sessions.get(key)
    if (!session) {
      return Promise.reject(new Error(`No active NATS session exists for key ${key}`))
    }
    return session.restart()
  }

  close(): Promise<void> {
    this.closeRequested = true
    this.closePromise ??= this.closeRegistry()
    return this.closePromise
  }

  inspect(): SessionRegistryInspection {
    const sessions = [...this.sessions.entries()].map(([key, session]) =>
      session.inspect(this.cleanupTimers.has(key))
    )
    return {
      closed: this.closeRequested,
      activeSessions: sessions.length,
      sessions,
    }
  }

  private async closeRegistry(): Promise<void> {
    for (const timer of this.cleanupTimers.values()) {
      clearTimeout(timer)
    }
    this.cleanupTimers.clear()
    const sessions = [...this.sessions.values()]
    this.sessions.clear()
    await Promise.allSettled(sessions.map((session) => session.close()))
    this.recordActiveSessions()
    this.eventStream.close()
  }

  private async releaseIdleSession<T>(key: string, session: SharedSession<T>): Promise<void> {
    const idleCloseMs = this.options.idleCloseMs ?? 0
    if (idleCloseMs === 0) {
      this.sessions.delete(key)
      try {
        await session.close()
      } finally {
        this.recordActiveSessions()
      }
      return
    }

    const timer = setTimeout(() => {
      this.cleanupTimers.delete(key)
      if (this.sessions.get(key) === session) {
        this.sessions.delete(key)
        void session
          .close()
          .finally(() => {
            this.recordActiveSessions()
          })
          .catch(() => undefined)
      }
    }, idleCloseMs)
    this.cleanupTimers.set(key, timer)
  }

  private recordLifecycle(
    action: 'opened' | 'restarting' | 'closed',
    phase: NatsailTelemetryAttributes['phase']
  ): void {
    this.telemetry.counter('natsail.session.lifecycle', 1, {
      action,
      ...(phase === undefined ? {} : { phase }),
      source: 'session',
    })
  }

  private recordActiveSessions(): void {
    this.telemetry.gauge('natsail.session.active', this.sessions.size, { source: 'session' })
  }
}

/** Starts both lifetimes' cleanup; the runtime owns the shutdown deadline. */
export async function closeNatsResources({
  runtime,
  sessions,
}: {
  readonly runtime: Pick<NatsRuntime, 'close'>
  readonly sessions: Pick<SessionRegistry, 'close'>
}): Promise<void> {
  await Promise.all([
    Promise.resolve().then(() => sessions.close()),
    Promise.resolve().then(() => runtime.close()),
  ])
}

export function createSessionRegistry(options: SessionRegistryOptions = {}): SessionRegistry {
  const capacity = options.maxBufferedEvents
  if (capacity !== undefined && (!Number.isSafeInteger(capacity) || capacity <= 0)) {
    throw new TypeError('NATSail session maxBufferedEvents must be a positive safe integer')
  }
  return new DefaultSessionRegistry(options)
}
