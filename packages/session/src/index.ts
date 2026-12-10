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
  /**
   * `false` closes this session when its last handle releases, even in a registry created with
   * `retain`, and never resumes it from a kept checkpoint. Every acquire of a key must agree.
   */
  readonly retain?: false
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

/** A closed session the registry kept to resume. */
export interface SessionCheckpointInspection {
  readonly key: string
  readonly contract: string
  /** `Date.now()` when the session closed and was kept. */
  readonly keptAt: number
  readonly revision: number
  readonly valueRevision: number
}

export interface SessionRegistryInspection {
  readonly closed: boolean
  readonly activeSessions: number
  readonly sessions: readonly SessionInspection[]
  /** Kept sessions, oldest first. Empty unless the registry has `retain`. */
  readonly checkpoints: readonly SessionCheckpointInspection[]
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
  /** A resumable session closed and the registry kept its value and checkpoint. */
  | 'checkpoint-kept'
  /** An acquire resumed a kept session. */
  | 'checkpoint-used'
  /** A kept session was dropped; `reason` says why. */
  | 'checkpoint-evicted'

/** Why a kept session was dropped without being resumed. */
export type SessionCheckpointEvictionReason = 'capacity' | 'expired' | 'contract-mismatch'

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
  /** Set on `checkpoint-evicted`. */
  readonly reason?: SessionCheckpointEvictionReason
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
  /**
   * The snapshot a new acquire of this key and contract would start from, without acquiring:
   * the active session's snapshot, or a kept one waiting to resume. The same object is returned
   * until it changes, so a renderer can show it before it holds a handle.
   */
  peek<T>(key: string, contract?: string): SessionSnapshot<T> | undefined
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
  /**
   * Keeps the last value and checkpoint of a resumable session that closes, so the next acquire
   * of the same key and contract shows that value at once and resumes after the checkpoint.
   * Off by default. Only validated definitions (with a contract) are kept.
   */
  retain?: SessionRetainOptions
}

export interface SessionRetainOptions {
  /** Most sessions kept at once; the oldest is evicted first. Defaults to 8. */
  readonly maxEntries?: number
  /** How long a kept session can still be resumed. Defaults to 300000 (five minutes). */
  readonly maxAgeMs?: number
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
  if (definition.retain !== undefined && definition.retain !== false) {
    throw new TypeError('Session definition retain must be false or omitted')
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

/** Where a cursor source starts a lease: from its configured start, or after a cursor. */
export type SessionSourceStart<Cursor> = 'start' | { readonly after: Cursor }

/** A source whose deliveries carry cursors it can resume after. */
export type CursorSessionSource<Value, Cursor> = (
  accept: (value: Value) => Promise<void>,
  start: SessionSourceStart<Cursor>
) => SubscriptionLease

/** A lease the registry can stop while keeping a checkpoint to resume from later. */
export interface ResumableSubscriptionLease<Checkpoint> extends SubscriptionLease {
  /**
   * Stops delivery, applies every value already received, and closes the lease. Resolves with a
   * checkpoint consistent with the last value the lease published, or `undefined` when the lease
   * failed or has nothing to keep.
   */
  suspend(): Promise<Checkpoint | undefined>
}

/**
 * A session source that can open after a checkpoint one of its own leases returned. It is also a
 * plain `SessionSource`, so it works with every registry; a registry with `retain` resumes it.
 */
export type ResumableSessionSource<T, Checkpoint> = (
  accept: (value: T) => Promise<void>,
  checkpoint?: Checkpoint
) => ResumableSubscriptionLease<Checkpoint>

export interface ResumableSessionReducer<Value, State, Cursor> {
  readonly initial: () => State
  readonly reduce: SessionReducer<Value, State>
  /** The cursor of one delivery. A delivery with no cursor is not applied. */
  readonly cursor: (value: Value) => Cursor | undefined
  /** True when a lease failed because its source can no longer continue after the cursor. */
  readonly cursorLost: (error: unknown) => boolean
}

/**
 * One published state: `replaying` (from the start) or `resuming` (from a kept checkpoint) until
 * the source lease is ready, then `live`.
 */
export interface ResumableReducedState<State, Cursor> {
  readonly phase: 'replaying' | 'resuming' | 'live'
  readonly data: State
  /** The cursor of the newest delivery folded into `data`. */
  readonly cursor?: Cursor
}

/** A reduced state and the cursor of the newest delivery folded into it. */
export interface ResumableReducerCheckpoint<State, Cursor> {
  readonly state: State
  readonly cursor: Cursor
}

type ReducedPair<State, Cursor> = { readonly state: State; readonly cursor?: Cursor }

/**
 * Folds a cursor source serially and keeps the state and its cursor as one pair. A lease opened
 * with a checkpoint continues from its state after its cursor. If that resumed lease loses its
 * cursor, it rebuilds once from `initial()` with `'start'`.
 */
export function createResumableReducingSessionSource<Value, State, Cursor>(
  source: CursorSessionSource<Value, Cursor>,
  reducer: ResumableSessionReducer<Value, State, Cursor>
): ResumableSessionSource<
  ResumableReducedState<State, Cursor>,
  ResumableReducerCheckpoint<State, Cursor>
> {
  return (accept, checkpoint) => {
    let pair: ReducedPair<State, Cursor> = checkpoint
      ? { state: checkpoint.state, cursor: checkpoint.cursor }
      : { state: reducer.initial() }
    // Bumped by every new attempt and by close, so stale work cannot touch the pair.
    let generation = 0
    let stopped = false
    let failed = false
    let live = false
    let pending = Promise.resolve()
    let inner: SubscriptionLease | undefined
    let suspension: Promise<ResumableReducerCheckpoint<State, Cursor> | undefined> | undefined
    // Each settles once; later resolve or reject calls are no-ops.
    const ready = deferred<void>()
    const closed = deferred<void>()
    void ready.promise.catch(() => undefined)
    void closed.promise.catch(() => undefined)

    const enqueue = (task: () => Promise<void>) => {
      const update = pending.then(task)
      pending = update.catch(() => undefined)
      return update
    }
    const drain = async () => {
      let current: Promise<void>
      do {
        current = pending
        await current
      } while (current !== pending)
    }
    const fail = (error: unknown) => {
      if (failed || stopped) return
      failed = true
      generation += 1
      ready.reject(error)
      closed.reject(error)
      void inner?.close().catch(() => undefined)
    }
    const publish = async (phase: ResumableReducedState<State, Cursor>['phase']) => {
      const next = pair
      try {
        await accept({
          phase,
          data: next.state,
          ...(next.cursor === undefined ? {} : { cursor: next.cursor }),
        })
      } catch (error) {
        fail(error)
        throw error
      }
    }

    const open = (start: SessionSourceStart<Cursor>) => {
      const current = ++generation
      const active = () => current === generation && !failed
      live = false
      // Handed to `accept` synchronously, before the source can deliver, so a resumed value never
      // shows as live while the source is not ready. Later work and `drain` still wait for it.
      if (!stopped) {
        const replaying = publish(start === 'start' ? 'replaying' : 'resuming')
        pending = Promise.all([pending, replaying]).then(
          () => undefined,
          () => undefined
        )
        // A synchronous `accept` failure already failed the lease; open no source for it.
        if (failed) return
      }
      const lease = source((value) => {
        if (!active() || stopped) return Promise.resolve()
        return enqueue(async () => {
          if (!active()) return
          // The cursor is known before the state changes, so the pair moves as one.
          const cursor = reducer.cursor(value)
          if (cursor === undefined) return
          const state = await reducer.reduce(pair.state, value)
          if (!active()) return
          pair = { state, cursor }
          if (live && !stopped) await publish('live')
        })
      }, start)
      inner = lease

      const lost = (error: unknown) => {
        if (!active() || stopped) return
        try {
          // Only the resumed attempt rebuilds; the rebuild opens with 'start', so it cannot loop.
          if (start !== 'start' && reducer.cursorLost(error)) {
            void lease.close().catch(() => undefined)
            pair = { state: reducer.initial() }
            open('start')
            return
          }
        } catch (rebuildError) {
          fail(rebuildError)
          return
        }
        fail(error)
      }
      lease.ready.then(() => {
        void enqueue(async () => {
          if (!active() || stopped) return
          live = true
          await publish('live')
          ready.resolve()
        }).catch(() => undefined)
      }, lost)
      lease.closed.then(() => {
        void enqueue(async () => {
          if (!active() || stopped) return
          // Closed first, so a lease that closes before it is ready never shows as live.
          closed.resolve()
          ready.resolve()
        })
      }, lost)
    }

    open(checkpoint ? { after: checkpoint.cursor } : 'start')

    const finish = () => {
      ready.resolve()
      closed.resolve()
    }
    return {
      ready: ready.promise,
      closed: closed.promise,
      close: async () => {
        if (!stopped) {
          stopped = true
          generation += 1
        }
        try {
          await inner?.close()
        } finally {
          finish()
        }
      },
      suspend: () =>
        (suspension ??= (async () => {
          if (stopped) return undefined
          stopped = true
          try {
            await inner?.close()
            // Values the source handed over before the stop are folded, not dropped.
            await drain()
            if (failed) return undefined
            const { state, cursor } = pair
            if (cursor === undefined) return undefined
            // The last value matches the checkpoint and is no longer live until a resume is ready.
            try {
              await publish('resuming')
            } catch {
              return undefined
            }
            return { state, cursor }
          } finally {
            generation += 1
            finish()
          }
        })()),
    }
  }
}

/** What a registry keeps from a resumable session that closed. */
interface KeptSession<T> {
  readonly contract: string
  /** What `peek()` shows before the session is acquired again. */
  readonly snapshot: SessionSnapshot<T>
  readonly value: T
  readonly checkpoint: unknown
  readonly revision: number
  readonly valueRevision: number
  readonly keptAt: number
}

/** A session of the same key that is still closing; `take` claims what it kept, once closed. */
interface PendingKeptSession<T> {
  readonly closed: Promise<unknown>
  take(): KeptSession<T> | undefined
}

type ResumeSource = (
  accept: (value: unknown) => Promise<void>,
  checkpoint?: unknown
) => SubscriptionLease & Partial<Pick<ResumableSubscriptionLease<unknown>, 'suspend'>>

class SharedSession<T> {
  private snapshot: SessionSnapshot<T> = {
    phase: 'connecting',
    revision: 0,
    valueRevision: 0,
  }
  private readonly listeners = new Set<SessionListener>()
  private lease: SubscriptionLease | undefined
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
    private readonly telemetry: NatsailTelemetryReporter,
    /** False when the definition opted out of the registry's `retain`. */
    readonly retainable: boolean,
    /** A kept session to resume, or a closing session of this key that may still keep one. */
    resume?: KeptSession<T> | PendingKeptSession<T>
  ) {
    if (resume && 'take' in resume) {
      this.currentReady = this.startAfter(resume)
    } else {
      if (resume) {
        // The kept value shows at once; the phase stays non-live until the resumed source is ready.
        this.snapshot = {
          phase: 'connecting',
          revision: resume.revision + 1,
          valueRevision: resume.valueRevision,
          value: resume.value,
        }
      }
      this.currentReady = this.start(resume?.checkpoint)
    }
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

  /** True when closing now can keep a checkpoint: a validated, healthy, resumable lease. */
  get keepable(): boolean {
    return (
      this.retainable &&
      this.contract !== undefined &&
      this.restartPromise === undefined &&
      this.snapshot.phase !== 'error' &&
      this.snapshot.phase !== 'closed' &&
      typeof (this.lease as ReturnType<ResumeSource> | undefined)?.suspend === 'function'
    )
  }

  /** Closes the session; with `keep`, a keepable lease is suspended and what it kept returned. */
  close(keep = false): Promise<KeptSession<T> | undefined> {
    this.closeRequested = true
    if (this.closePromise) return this.closePromise.then(() => undefined)
    // Only the first caller gets what was kept; the stored promise holds nothing, so a released
    // handle does not pin an evicted value or checkpoint.
    const closing = (async (): Promise<KeptSession<T> | undefined> => {
      try {
        const lease = this.lease as ReturnType<ResumeSource> | undefined
        if (!keep || !this.keepable) {
          await (lease?.close() ?? Promise.resolve())
          return undefined
        }
        const checkpoint = await lease!.suspend!()
        if (checkpoint === undefined || this.snapshot.valueRevision === 0) return undefined
        return {
          contract: this.contract!,
          snapshot: {
            phase: 'connecting',
            revision: this.snapshot.revision,
            valueRevision: this.snapshot.valueRevision,
            value: this.snapshot.value as T,
          },
          value: this.snapshot.value as T,
          checkpoint,
          revision: this.snapshot.revision,
          valueRevision: this.snapshot.valueRevision,
          keptAt: Date.now(),
        }
      } finally {
        this.generation += 1
        this.lease = undefined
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
    this.closePromise = closing.then(
      () => undefined,
      () => undefined
    )
    return closing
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

  /** Waits for the closing session's kept state, shows it, then opens after its checkpoint. */
  private async startAfter(pending: PendingKeptSession<T>): Promise<void> {
    const generation = this.generation
    await pending.closed
    // A session that closed while waiting leaves the checkpoint for the next acquire.
    if (this.closeRequested) return
    // A restart here makes the checkpoint stale, so it is claimed and dropped.
    const kept = pending.take()
    if (generation !== this.generation) return
    if (kept) {
      this.update({
        phase: this.snapshot.phase,
        revision: this.snapshot.revision + 1,
        valueRevision: this.snapshot.valueRevision + 1,
        value: kept.value,
      })
    }
    return this.start(kept?.checkpoint)
  }

  private async start(checkpoint?: unknown): Promise<void> {
    const generation = ++this.generation
    try {
      // A plain source never receives a checkpoint, so its call is unchanged.
      const lease =
        checkpoint === undefined
          ? this.source(async (value) => this.accept(generation, value))
          : (this.source as ResumeSource)(
              async (value) => this.accept(generation, value as T),
              checkpoint
            )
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
  /** Kept sessions in the order they were kept. */
  private readonly kept = new Map<string, KeptSession<unknown>>()
  /** Sessions still suspending; settles once what they kept is in `kept`. */
  private readonly closing = new Map<string, Promise<void>>()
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
    const retainable = typeof definitionOrKey === 'string' || definitionOrKey.retain !== false

    let session = this.sessions.get(key) as SharedSession<T> | undefined
    if (!session) {
      session = new SharedSession(
        key,
        contract,
        source,
        this.eventStream,
        this.telemetry,
        retainable,
        this.resumeFor<T>(key, contract, retainable)
      )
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
    } else if (contract !== session.contract || retainable !== session.retainable) {
      const named = (value: string | undefined, keeps: boolean) =>
        `${value ?? '<unvalidated>'}${keeps ? '' : ' (retain: false)'}`
      throw new SessionContractMismatchError(
        key,
        named(session.contract, session.retainable),
        named(contract, retainable)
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

  peek<T>(key: string, contract?: string): SessionSnapshot<T> | undefined {
    const active = this.sessions.get(key)
    if (active)
      return active.contract === contract ? (active.getSnapshot() as SessionSnapshot<T>) : undefined
    const kept = this.kept.get(key)
    if (!kept || kept.contract !== contract) return undefined
    const maxAgeMs = this.options.retain?.maxAgeMs ?? 300_000
    return Date.now() - kept.keptAt < maxAgeMs ? (kept.snapshot as SessionSnapshot<T>) : undefined
  }

  inspect(): SessionRegistryInspection {
    const sessions = [...this.sessions.entries()].map(([key, session]) =>
      session.inspect(this.cleanupTimers.has(key))
    )
    this.evictExpired()
    return {
      closed: this.closeRequested,
      activeSessions: sessions.length,
      sessions,
      checkpoints: [...this.kept.entries()].map(([key, kept]) => ({
        key,
        contract: kept.contract,
        keptAt: kept.keptAt,
        revision: kept.revision,
        valueRevision: kept.valueRevision,
      })),
    }
  }

  private async closeRegistry(): Promise<void> {
    for (const timer of this.cleanupTimers.values()) {
      clearTimeout(timer)
    }
    this.cleanupTimers.clear()
    this.kept.clear()
    this.closing.clear()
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
        await this.closeIdle(key, session)
      } finally {
        this.recordActiveSessions()
      }
      return
    }

    const timer = setTimeout(() => {
      this.cleanupTimers.delete(key)
      if (this.sessions.get(key) === session) {
        this.sessions.delete(key)
        void this.closeIdle(key, session)
          .finally(() => {
            this.recordActiveSessions()
          })
          .catch(() => undefined)
      }
    }, idleCloseMs)
    this.cleanupTimers.set(key, timer)
  }

  /** Closes a released session, keeping what a resumable one returns when `retain` is on. */
  private closeIdle<T>(key: string, session: SharedSession<T>): Promise<void> {
    if (this.options.retain === undefined || !session.keepable) {
      return session.close().then(() => undefined)
    }
    const closed = session.close(true).then((kept) => {
      if (kept && !this.closeRequested) this.keep(key, kept)
    })
    const settled = closed.catch(() => undefined)
    this.closing.set(key, settled)
    void settled.then(() => {
      if (this.closing.get(key) === settled) this.closing.delete(key)
    })
    return closed
  }

  /** What a new session for this key resumes from, if anything. */
  private resumeFor<T>(
    key: string,
    contract: string | undefined,
    retainable: boolean
  ): KeptSession<T> | PendingKeptSession<T> | undefined {
    if (this.options.retain === undefined) return undefined
    const take = () => (retainable ? this.take<T>(key, contract) : undefined)
    const closing = this.closing.get(key)
    // The closing session may still keep a checkpoint; open after it rather than beside it.
    if (closing) return { closed: closing, take }
    return take()
  }

  private take<T>(key: string, contract: string | undefined): KeptSession<T> | undefined {
    this.evictExpired()
    const kept = this.kept.get(key)
    if (!kept) return undefined
    if (kept.contract !== contract) {
      this.evict(key, kept, 'contract-mismatch')
      return undefined
    }
    this.kept.delete(key)
    this.reportKept('checkpoint-used', key, kept)
    return kept as KeptSession<T>
  }

  private keep(key: string, kept: KeptSession<unknown>): void {
    this.kept.delete(key)
    this.kept.set(key, kept)
    this.reportKept('checkpoint-kept', key, kept)
    this.evictExpired()
    const maxEntries = this.options.retain?.maxEntries ?? 8
    for (const [oldestKey, oldest] of this.kept) {
      if (this.kept.size <= maxEntries) break
      this.evict(oldestKey, oldest, 'capacity')
    }
  }

  private evictExpired(): void {
    const maxAgeMs = this.options.retain?.maxAgeMs ?? 300_000
    const now = Date.now()
    for (const [key, kept] of this.kept) {
      if (now - kept.keptAt < maxAgeMs) continue
      this.evict(key, kept, 'expired')
    }
  }

  private evict(
    key: string,
    kept: KeptSession<unknown>,
    reason: SessionCheckpointEvictionReason
  ): void {
    this.kept.delete(key)
    this.reportKept('checkpoint-evicted', key, kept, reason)
  }

  private reportKept(
    type: 'checkpoint-kept' | 'checkpoint-used' | 'checkpoint-evicted',
    key: string,
    kept: KeptSession<unknown>,
    reason?: SessionCheckpointEvictionReason
  ): void {
    if (!this.eventStream.observed) return
    this.eventStream.emit({
      type,
      key,
      contract: kept.contract,
      at: Date.now(),
      phase: 'closed',
      references: 0,
      revision: kept.revision,
      valueRevision: kept.valueRevision,
      ...(reason === undefined ? {} : { reason }),
    })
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
  const maxEntries = options.retain?.maxEntries
  if (maxEntries !== undefined && (!Number.isSafeInteger(maxEntries) || maxEntries <= 0)) {
    throw new TypeError('NATSail session retain.maxEntries must be a positive safe integer')
  }
  const maxAgeMs = options.retain?.maxAgeMs
  if (maxAgeMs !== undefined && !(maxAgeMs > 0)) {
    throw new TypeError('NATSail session retain.maxAgeMs must be a positive number')
  }
  return new DefaultSessionRegistry(options)
}
