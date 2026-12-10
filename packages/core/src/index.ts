import type {
  Msg,
  MsgHdrs,
  NatsConnection,
  Payload,
  PublishOptions,
  Status,
  Subscription,
} from '@nats-io/nats-core'

export type { NatsConnection } from '@nats-io/nats-core'

export interface NatsHandlerContext {
  /** Aborted on explicit cancellation or expiry of the runtime shutdown grace period. */
  readonly signal: AbortSignal
}

export type MessageHandler<T> = (
  value: T,
  message: Msg,
  context: NatsHandlerContext
) => void | Promise<void>

/** Encodes and decodes one application payload without exposing text or byte plumbing. */
export interface NatsPayloadCodec<T> {
  encode(value: T): Uint8Array
  decode(data: Uint8Array): T
}

const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

const bytesCodec: NatsPayloadCodec<Uint8Array> = Object.freeze({
  encode: (value: Uint8Array) => value,
  decode: (data: Uint8Array) => data,
})

const textCodec: NatsPayloadCodec<string> = Object.freeze({
  encode: (value: string) => textEncoder.encode(value),
  decode: (data: Uint8Array) => textDecoder.decode(data),
})

function createJsonCodec<T>(): NatsPayloadCodec<T> {
  return Object.freeze({
    encode(value: T) {
      const serialized = JSON.stringify(value)
      if (serialized === undefined) {
        throw new TypeError('The NATS JSON codec cannot encode this value')
      }
      return textCodec.encode(serialized)
    },
    decode(data: Uint8Array) {
      return JSON.parse(textCodec.decode(data)) as T
    },
  })
}

/** Built-in payload codecs. Supply any `NatsPayloadCodec` when an application needs another format. */
export const natsCodecs = Object.freeze({
  bytes: bytesCodec,
  text: textCodec,
  json: createJsonCodec,
})

type PayloadDecoding<T, Message, Decoded = T> =
  | { codec: NatsPayloadCodec<T>; decode?: never }
  | { codec?: never; decode: (message: Message) => Decoded }

export type CoreSubscriptionOverflowPolicy = 'drop-oldest' | 'close'

export interface CoreSubscriptionBaseOptions {
  subject: string
  queue?: string
  signal?: AbortSignal
  /** Maximum unread messages buffered for this subscription. Counts against `limits.maxBufferedMessages`. */
  maxPending?: number
  /** Policy when `maxPending` is full. Required with `maxPending`, and only valid with it. */
  overflow?: CoreSubscriptionOverflowPolicy
}

export interface CoreSubscriptionInspection {
  readonly pending: number
  /** Received messages that will never reach the handler. Always 0 without `maxPending`. */
  readonly dropped: number
}

export interface CoreSubscriptionLease extends SubscriptionLease {
  /** Returns current queued message count and total dropped messages. */
  inspect(): CoreSubscriptionInspection
}

export class NatsSubscriptionOverflowError extends Error {
  readonly name = 'NatsSubscriptionOverflowError'
  readonly code = 'core-subscription-overflow' as const

  constructor(
    readonly subject: string,
    readonly maxPending: number
  ) {
    super(`Core NATS subscription on "${subject}" exceeded maxPending limit (${maxPending})`)
  }
}

export type CoreSubscriptionOptions<T> = CoreSubscriptionBaseOptions & PayloadDecoding<T, Msg>

export {
  defineSubject,
  NatsSubjectTemplateError,
  wildcard,
  type NatsSubjectTemplateErrorCode,
  type SubjectDefinition,
  type SubjectParams,
  type SubjectSubscribeParams,
  type SubjectWildcard,
} from './subject-template.js'

export interface CoreRequestBaseOptions {
  subject: string
  data?: Payload
  /** Maximum time to wait for one response. Defaults to 5 seconds. */
  timeoutMs?: number
  headers?: MsgHdrs
  signal?: AbortSignal
}

export type CoreRequestOptions<T> = CoreRequestBaseOptions & PayloadDecoding<T, Msg, T | Promise<T>>

/** Options for scatter-gather requests over Core NATS using `requestMany(runtime, options)`. */
export interface CoreRequestManyBaseOptions<T> {
  subject: string
  data?: Payload
  /** Required positive safe-integer cap on responses gathered. */
  maxResponses: number
  /** Maximum time in milliseconds to gather responses. Defaults to 5 seconds. */
  timeoutMs?: number
  /** Optional idle timeout in ms after each response before ending. Must be < `timeoutMs`. */
  stallMs?: number
  headers?: MsgHdrs
  signal?: AbortSignal
  /**
   * Stops gathering at the first decoded response where this returns true. That response is
   * still yielded. If it throws, iteration fails with the thrown error.
   */
  until?: (value: T, message: Msg) => boolean
}

export type CoreRequestManyOptions<T> = CoreRequestManyBaseOptions<T> &
  PayloadDecoding<T, Msg, T | Promise<T>>

/** Thrown when an iterable returned by `requestMany()` is iterated a second time. */
export class NatsRequestManyReuseError extends Error {
  readonly name = 'NatsRequestManyReuseError'
  readonly code = 'request-many-reused' as const

  constructor() {
    super('A requestMany() iterable sends one request and can be iterated only once')
  }
}

export class NatsRuntimeRequestAbortedError extends Error {
  readonly name = 'NatsRuntimeRequestAbortedError'
  readonly code = 'request-aborted' as const

  constructor() {
    super('The NATS request was aborted')
  }
}

export interface SubscriptionLease {
  /** Resolves after NATS registers the subscription. */
  readonly ready: Promise<void>
  /** Resolves when the subscription stops. Rejects after a processing error. */
  readonly closed: Promise<void>
  /** Stops delivery. Calls after the first call have no effect. */
  close(): Promise<void>
}

export interface RuntimeResource {
  readonly closed: Promise<void>
  close(): Promise<void>
  /** Cancels unfinished work when the runtime's shutdown grace period expires. */
  abort?(reason: Error): void
}

export interface RuntimeResourceAllocation {
  jetStreamConsumers?: number
  bufferedMessages?: number
  bufferedBytes?: number
}

export interface NatsRuntimeAdapter {
  /** Registers an optional adapter resource with the runtime lifecycle. */
  manage<T extends RuntimeResource>(create: () => T, allocation?: RuntimeResourceAllocation): T
  /** Reports structured diagnostics from optional runtime adapters. */
  reportDiagnostic(diagnostic: NatsRuntimeDiagnostic): void
  /** Shared, failure-isolated measurement path for runtime adapter packages. */
  readonly telemetry: NatsailTelemetryReporter
}

/** Adapter packages use this symbol to join the runtime lifecycle. */
export const NATS_RUNTIME_ADAPTER: unique symbol = Symbol('@natsail/core/runtime-adapter')

export type NatsRuntimeConnectionState =
  | 'idle'
  | 'connecting'
  | 'connected'
  | 'disconnected'
  | 'reconnecting'
  | 'closed'

export interface NatsRuntimeStatusEvent {
  readonly type: 'status'
  readonly state: NatsRuntimeConnectionState
  readonly at: number
  readonly server?: string
}

export type NatsRuntimeDiagnosticSource = 'connection' | 'jetstream' | 'runtime'
export type NatsRuntimeDiagnosticLevel = 'info' | 'warning' | 'error'

export interface NatsRuntimeDiagnosticEvent {
  readonly type: 'diagnostic'
  readonly source: NatsRuntimeDiagnosticSource
  readonly code: string
  readonly level: NatsRuntimeDiagnosticLevel
  readonly message: string
  readonly at: number
  readonly error?: Error
  readonly details?: Readonly<Record<string, unknown>>
}

export type NatsRuntimeDiagnostic = Omit<NatsRuntimeDiagnosticEvent, 'at' | 'type'>
export type NatsRuntimeEvent = NatsRuntimeStatusEvent | NatsRuntimeDiagnosticEvent

export type NatsailTelemetryOutcome = 'success' | 'failure'

/**
 * Deliberately small, low-cardinality dimensions emitted by NATSail itself.
 * Application identifiers, subjects, payloads, credentials, session keys,
 * stream names, and consumer names are never included.
 */
export type NatsailTelemetryAttributeValue = string | number | boolean
export type NatsailTelemetryAttributes = Readonly<Record<string, NatsailTelemetryAttributeValue>>

export type NatsailTelemetryCounterName =
  | 'natsail.batch.flushes'
  | 'natsail.browser.broker.events'
  | 'natsail.buffer.signals'
  | 'natsail.connection.attempts'
  | 'natsail.connection.transitions'
  | 'natsail.core.request.responses'
  | 'natsail.jetstream.acknowledgements'
  | 'natsail.jetstream.deliveries'
  | 'natsail.jetstream.recoveries'
  | 'natsail.runtime.resource.operations'
  | 'natsail.session.lifecycle'
  | 'natsail.session.references'
  | 'natsail.work.yields'

export type NatsailTelemetryGaugeName =
  | 'natsail.browser.broker.connections.active'
  | 'natsail.browser.broker.queue.bytes'
  | 'natsail.browser.broker.queue.depth'
  | 'natsail.browser.broker.sources.active'
  | 'natsail.browser.broker.tabs.active'
  | 'natsail.jetstream.replay.remaining'
  | 'natsail.runtime.capacity.limit'
  | 'natsail.runtime.capacity.used'
  | 'natsail.runtime.resources.active'
  | 'natsail.session.active'
  | 'natsail.session.references.active'

export type NatsailTelemetryDurationName =
  | 'natsail.checkpoint.operation.duration'
  | 'natsail.connection.attempt.duration'
  | 'natsail.connection.recovery.duration'
  | 'natsail.core.publish.duration'
  | 'natsail.core.request.duration'
  | 'natsail.jetstream.handler.duration'
  | 'natsail.jetstream.replay.duration'

interface NatsailTelemetryEventBase {
  /** Monotonic clock value supplied by the runtime host. */
  readonly at: number
  readonly attributes?: NatsailTelemetryAttributes | undefined
}

export type NatsailTelemetryEvent =
  | (NatsailTelemetryEventBase & {
      readonly type: 'counter'
      readonly name: NatsailTelemetryCounterName
      readonly value: number
    })
  | (NatsailTelemetryEventBase & {
      readonly type: 'gauge'
      readonly name: NatsailTelemetryGaugeName
      readonly value: number
    })
  | (NatsailTelemetryEventBase & {
      readonly type: 'duration'
      readonly name: NatsailTelemetryDurationName
      readonly durationMs: number
    })

/** Synchronous, dependency-free destination for NATSail measurements. */
export interface NatsailTelemetrySink {
  /**
   * Called inline with the observed operation. Implementations should enqueue
   * measurements and avoid blocking I/O; NATSail cannot preempt a blocking sink.
   */
  record(event: NatsailTelemetryEvent): void
}

/** Injectable monotonic clock used by telemetry duration measurements. */
export interface NatsailTelemetryClock {
  now(): number
}

/** Adapter-facing reporter. Every method is safe to call, even when the sink or clock throws. */
export interface NatsailTelemetryReporter {
  /** False without a sink. Measurement methods then return without reading the clock. */
  readonly enabled: boolean
  /** Reads the clock. A throwing or non-finite clock reads as 0. */
  now(): number
  counter(
    name: NatsailTelemetryCounterName,
    value: number,
    attributes?: NatsailTelemetryAttributes
  ): void
  gauge(
    name: NatsailTelemetryGaugeName,
    value: number,
    attributes?: NatsailTelemetryAttributes
  ): void
  /** Records the time elapsed since `startedAt`, a value returned by `now()`. */
  duration(
    name: NatsailTelemetryDurationName,
    startedAt: number,
    attributes?: NatsailTelemetryAttributes
  ): void
}

export interface NatsailTelemetryReporterOptions {
  readonly sink?: NatsailTelemetrySink
  readonly clock?: NatsailTelemetryClock
  /** Low-cardinality primitive attributes added to every event. */
  readonly attributes?: NatsailTelemetryAttributes
}

const defaultTelemetryClock: NatsailTelemetryClock = {
  now: () => globalThis.performance?.now() ?? Date.now(),
}

/** Creates the failure-isolated reporter shared by Core, sessions, and adapter packages. */
export function createNatsailTelemetryReporter(
  options: NatsailTelemetryReporterOptions = {}
): NatsailTelemetryReporter {
  const { sink, clock = defaultTelemetryClock } = options
  const enabled = sink !== undefined
  const base = options.attributes && Object.freeze({ ...options.attributes })
  const merged = new WeakMap<NatsailTelemetryAttributes, NatsailTelemetryAttributes>()
  const now = () => {
    try {
      const value = clock.now()
      return Number.isFinite(value) ? value : 0
    } catch {
      return 0
    }
  }
  // Sinks only see frozen attributes, so a sink that mutates them cannot change later events.
  const merge = (attributes = base) => {
    if (attributes === base || (!base && Object.isFrozen(attributes))) return attributes
    let result = merged.get(attributes!)
    if (!result) {
      result = Object.freeze({ ...base, ...attributes })
      // Only frozen objects are cached: their contents cannot change after the first merge.
      if (Object.isFrozen(attributes)) merged.set(attributes!, result)
    }
    return result
  }
  // Telemetry is observational: a throwing sink or attribute getter never reaches the caller.
  const reporter: NatsailTelemetryReporter = {
    enabled,
    now,
    counter: (name, value, attributes) => {
      if (!enabled) return
      try {
        sink.record({ type: 'counter', name, value, at: now(), attributes: merge(attributes) })
      } catch {}
    },
    gauge: (name, value, attributes) => {
      if (!enabled) return
      try {
        sink.record({ type: 'gauge', name, value, at: now(), attributes: merge(attributes) })
      } catch {}
    },
    duration: (name, startedAt, attributes) => {
      if (!enabled) return
      const at = now()
      const elapsed = at - startedAt
      try {
        sink.record({
          type: 'duration',
          name,
          durationMs: Number.isFinite(elapsed) && elapsed > 0 ? elapsed : 0,
          at,
          attributes: merge(attributes),
        })
      } catch {}
    },
  }
  return Object.freeze(reporter)
}

/** A cancellable task scheduled against a host-provided clock. */
export interface NatsailScheduledTask {
  cancel(): void
}

/**
 * The small scheduling surface shared by batching and cooperative reducer work.
 * Tests and non-browser hosts can replace it without patching global timers.
 */
export interface NatsailScheduler {
  /** Monotonic milliseconds. */
  now(): number
  schedule(task: () => void, delayMs: number): NatsailScheduledTask
  /** Gives other work a turn before reducer processing continues. */
  yield(): Promise<void>
}

export const natsailDefaultScheduler: NatsailScheduler = Object.freeze({
  now: () => globalThis.performance?.now() ?? Date.now(),
  schedule: (task: () => void, delayMs: number) => {
    const timer = setTimeout(task, delayMs)
    return { cancel: () => clearTimeout(timer) }
  },
  yield: () => new Promise<void>((resolve) => setTimeout(resolve, 0)),
})

/** At least one bound must be supplied. Byte bounds require `sizeOf`. */
export interface NatsailBatchPolicy<T> {
  readonly maxItems?: number
  readonly maxBytes?: number
  readonly maxWaitMs?: number
  readonly sizeOf?: (value: T) => number
}

/** Cooperative time slice for serial reducer work. */
export interface NatsailWorkBudget {
  readonly yieldAfterMs: number
  readonly scheduler: NatsailScheduler
}

export type NatsailBatchFlushReason = 'count' | 'bytes' | 'time' | 'completion' | 'manual'

export class NatsailBatchCancelledError extends Error {
  readonly name = 'NatsailBatchCancelledError'

  constructor() {
    super('The NATSail batch was cancelled before its pending values were applied')
  }
}

export class NatsailBatchItemTooLargeError extends Error {
  readonly name = 'NatsailBatchItemTooLargeError'

  constructor(
    readonly size: number,
    readonly limit: number
  ) {
    super(`NATSail batch item size ${size} exceeds the configured byte limit ${limit}`)
  }
}

function positiveSafeInteger(value: number | undefined, label: string): void {
  if (value !== undefined && (!Number.isSafeInteger(value) || value <= 0)) {
    throw new TypeError(`NATSail ${label} must be a positive safe integer`)
  }
}

/** Validates and freezes a batch policy without evaluating application values. */
export function defineNatsailBatchPolicy<T>(
  policy: NatsailBatchPolicy<T>
): Readonly<NatsailBatchPolicy<T>> {
  positiveSafeInteger(policy.maxItems, 'batch maxItems')
  positiveSafeInteger(policy.maxBytes, 'batch maxBytes')
  if (
    policy.maxWaitMs !== undefined &&
    (!Number.isFinite(policy.maxWaitMs) || policy.maxWaitMs <= 0)
  ) {
    throw new TypeError('NATSail batch maxWaitMs must be a positive finite number')
  }
  if (
    policy.maxItems === undefined &&
    policy.maxBytes === undefined &&
    policy.maxWaitMs === undefined
  ) {
    throw new TypeError('NATSail batch policy must define at least one bound')
  }
  if (policy.maxBytes !== undefined && policy.sizeOf === undefined) {
    throw new TypeError('NATSail batch maxBytes requires sizeOf')
  }
  return Object.freeze({ ...policy })
}

/** Validates and freezes one cooperative work budget. */
function defineNatsailWorkBudget(budget: NatsailWorkBudget): Readonly<NatsailWorkBudget> {
  if (!Number.isFinite(budget.yieldAfterMs) || budget.yieldAfterMs <= 0) {
    throw new TypeError('NATSail work yieldAfterMs must be a positive finite number')
  }
  if (
    typeof budget.scheduler?.now !== 'function' ||
    typeof budget.scheduler.schedule !== 'function' ||
    typeof budget.scheduler.yield !== 'function'
  ) {
    throw new TypeError('NATSail work scheduler must implement now, schedule, and yield')
  }
  return Object.freeze({ ...budget })
}

/** Count and byte accounting for one pending batch. The caller owns values and timers. */
export interface NatsailBatchWindow<T> {
  /**
   * Measures and counts one value. `flush-then-append` means the caller must
   * flush the values it already holds before storing this one; the `reset()`
   * that flush performs keeps this value counted. Throws `TypeError` for an
   * invalid `sizeOf` result and `NatsailBatchItemTooLargeError` above
   * `maxBytes`, without counting the value.
   */
  admit(value: T): 'append' | 'flush-then-append'
  /** The bound the counted values reached, or undefined while the batch has room. */
  full(): 'count' | 'bytes' | undefined
  /** Number of values counted since the last reset. */
  pending(): number
  /** Starts the next batch after a flush, keeping a value admitted with `flush-then-append`. */
  reset(): void
  /** Drops every counted value, including one admitted with `flush-then-append`. */
  clear(): void
}

/** Creates the shared count/byte rule used by every NATSail batching adapter. */
export function createNatsailBatchWindow<T>(
  policyInput: NatsailBatchPolicy<T>
): NatsailBatchWindow<T> {
  const policy = defineNatsailBatchPolicy(policyInput)
  let items = 0
  let bytes = 0
  let carried: number | undefined

  return {
    admit: (value) => {
      let size = 0
      if (policy.maxBytes !== undefined) {
        size = policy.sizeOf!(value)
        if (!Number.isFinite(size) || size < 0) {
          throw new TypeError('NATSail batch sizeOf must return a finite non-negative number')
        }
        if (size > policy.maxBytes) throw new NatsailBatchItemTooLargeError(size, policy.maxBytes)
        if (items > 0 && bytes + size > policy.maxBytes) {
          carried = size
          return 'flush-then-append'
        }
      }
      items += 1
      bytes += size
      return 'append'
    },
    full: () => {
      if (policy.maxItems !== undefined && items >= policy.maxItems) return 'count'
      if (policy.maxBytes !== undefined && bytes >= policy.maxBytes) return 'bytes'
      return undefined
    },
    pending: () => items,
    reset: () => {
      items = carried === undefined ? 0 : 1
      bytes = carried ?? 0
      carried = undefined
    },
    clear: () => {
      items = 0
      bytes = 0
      carried = undefined
    },
  }
}

/**
 * Decides how a cumulative state change reaches observers: phase changes and the
 * first live state after another phase are immediate, later live states coalesce.
 */
export function classifyStateNotification(
  previousPhase: string | undefined,
  nextPhase: string
): 'immediate' | 'coalesce' {
  return previousPhase === 'live' && nextPhase === 'live' ? 'coalesce' : 'immediate'
}

export interface NatsailBatcher<T> {
  /** Resolves only after the batch containing this value was applied. */
  add(value: T): Promise<void>
  /** Applies a pending partial batch during normal source completion. */
  complete(): Promise<void>
  /** Applies a pending partial batch explicitly. */
  flush(): Promise<void>
  /** Current application barrier, or undefined when intake may continue. */
  backpressure(): Promise<void> | undefined
  /** Number of values waiting for the next application. */
  pendingItems(): number
  /** Prevents later batch applications until a downstream commit settles. */
  barrier(commit: Promise<void>): void
  /** Settles after currently applying work and registered barriers. */
  settled(): Promise<void>
  /** Drops a pending partial batch. An in-flight application is not interrupted. */
  cancel(): void
}

export interface NatsailBatcherOptions {
  readonly scheduler?: NatsailScheduler
  readonly telemetry?: NatsailTelemetryReporter
  /** Stable low-cardinality adapter name, such as `session` or `effect`. */
  readonly source?: string
}

type PendingBatchValue<T> = {
  readonly value: T
  readonly resolve: () => void
  readonly reject: (error: unknown) => void
}

/**
 * Creates a bounded asynchronous batch coordinator. Applications are serialized;
 * a failed application rejects only that batch and later batches may continue.
 */
export function createNatsailBatcher<T>(
  policyInput: NatsailBatchPolicy<T>,
  apply: (values: readonly T[], reason: NatsailBatchFlushReason) => void | Promise<void>,
  options: NatsailBatcherOptions = {}
): NatsailBatcher<T> {
  const policy = defineNatsailBatchPolicy(policyInput)
  const scheduler = options.scheduler ?? natsailDefaultScheduler
  const window = createNatsailBatchWindow(policy)
  let pending: PendingBatchValue<T>[] = []
  let timer: NatsailScheduledTask | undefined
  let applications = Promise.resolve()
  let queuedApplications = 0
  let barrierFailure: unknown
  let cancelled = false
  let completed = false

  const recordFlush = (reason: NatsailBatchFlushReason) => {
    if (!options.telemetry?.enabled) return
    options.telemetry.counter('natsail.batch.flushes', 1, {
      reason,
      source: options.source ?? 'core',
    })
  }
  const clearTimer = () => {
    timer?.cancel()
    timer = undefined
  }
  const drain = (reason: NatsailBatchFlushReason): Promise<void> => {
    if (pending.length === 0 || cancelled) return applications
    clearTimer()
    const batch = pending
    pending = []
    window.reset()
    queuedApplications += 1
    const operation = applications.then(async () => {
      try {
        if (barrierFailure !== undefined) throw barrierFailure
        await apply(
          batch.map((entry) => entry.value),
          reason
        )
        recordFlush(reason)
        for (const entry of batch) entry.resolve()
      } catch (error) {
        for (const entry of batch) entry.reject(error)
      } finally {
        queuedApplications -= 1
      }
    })
    applications = operation.catch(() => undefined)
    return operation
  }
  const armTimer = () => {
    if (timer !== undefined || policy.maxWaitMs === undefined) return
    let ran = false
    const task = scheduler.schedule(() => {
      ran = true
      timer = undefined
      void drain('time')
    }, policy.maxWaitMs)
    // A synchronous scheduler already drained; keeping its task would block later timers.
    if (!ran) timer = task
  }

  return {
    add: (value) => {
      if (cancelled || completed) {
        return Promise.reject(new NatsailBatchCancelledError())
      }
      try {
        if (window.admit(value) === 'flush-then-append') void drain('bytes')
      } catch (error) {
        return Promise.reject(error)
      }
      const promise = new Promise<void>((resolve, reject) => {
        pending.push({ value, resolve, reject })
      })
      const reached = window.full()
      if (reached) void drain(reached)
      else armTimer()
      return promise
    },
    complete: async () => {
      if (cancelled || completed) return applications
      completed = true
      await drain('completion')
    },
    flush: () => drain('manual'),
    backpressure: () => (queuedApplications > 0 ? applications : undefined),
    pendingItems: () => pending.length,
    barrier: (commit) => {
      applications = applications
        .then(() => commit)
        .catch((error) => {
          barrierFailure ??= error
        })
    },
    settled: () => applications,
    cancel: () => {
      if (cancelled) return
      cancelled = true
      clearTimer()
      const error = new NatsailBatchCancelledError()
      for (const entry of pending) entry.reject(error)
      pending = []
      window.clear()
    },
  }
}

export interface NatsailWorkController {
  /** Yields when the current slice consumed the configured budget. */
  checkpoint(): Promise<void>
  reset(): void
}

/** Creates a serial-loop work controller using only the injected scheduler. */
export function createNatsailWorkController(
  budgetInput: NatsailWorkBudget,
  telemetry?: NatsailTelemetryReporter,
  source = 'core'
): NatsailWorkController {
  const budget = defineNatsailWorkBudget(budgetInput)
  let startedAt = budget.scheduler.now()
  return {
    checkpoint: async () => {
      if (budget.scheduler.now() - startedAt < budget.yieldAfterMs) return
      await budget.scheduler.yield()
      startedAt = budget.scheduler.now()
      telemetry?.counter('natsail.work.yields', 1, { source })
    },
    reset: () => {
      startedAt = budget.scheduler.now()
    },
  }
}

export type NatsRuntimeLimitCode = 'jetstream-consumers' | 'buffered-messages' | 'buffered-bytes'

export class NatsRuntimeLimitError extends Error {
  readonly name = 'NatsRuntimeLimitError'

  constructor(
    readonly code: NatsRuntimeLimitCode,
    readonly limit: number,
    readonly used: number,
    readonly requested: number
  ) {
    super(
      `NATS runtime ${code} limit ${limit} cannot satisfy ${requested} with ${used} already reserved`
    )
  }
}

export interface NatsRuntime {
  readonly [NATS_RUNTIME_ADAPTER]: NatsRuntimeAdapter
  /** Multicasts current connection state and future structured diagnostics. */
  readonly events: AsyncIterable<NatsRuntimeEvent>
  /** Returns the connection shared by every runtime feature. */
  connection(): Promise<NatsConnection>
  /** Forces the current connection to authenticate again, or replaces it after a permanent close. */
  reconnect(options?: NatsRuntimeReconnectOptions): Promise<NatsConnection>
  /** Publishes through the shared connection. */
  publish(subject: string, data?: Payload, options?: PublishOptions): Promise<void>
  /** Sends one request through the shared connection without replaying an ambiguous attempt. */
  request<T>(options: CoreRequestOptions<T>): Promise<T>
  /** Creates an ephemeral Core NATS subscription. */
  subscribe<T>(
    options: CoreSubscriptionOptions<T>,
    handler: MessageHandler<T>
  ): CoreSubscriptionLease
  /** Returns a point-in-time view of owned connection and resource state. */
  inspect(): NatsRuntimeInspection
  /** Stops every subscription and drains the owned NATS connection. */
  close(): Promise<void>
}

export interface NatsRuntimeReconnectOptions {
  /** Application-defined reason included in runtime diagnostics. */
  reason?: string
}

export interface NatsRuntimeInspection {
  readonly connection: NatsRuntimeStatusEvent
  readonly connectionGeneration: number
  readonly activeResources: number
  readonly usedJetStreamConsumers: number
  readonly usedBufferedMessages: number
  readonly usedBufferedBytes: number
  readonly limits: Readonly<NatsRuntimeLimits>
}

export interface NatsRuntimeOptions {
  /** Creates the connection owned by this runtime. Called once per connection attempt. */
  connect: (() => Promise<NatsConnection>) | NatsRuntimeConnectFactory
  /** Shutdown grace period, including connection drain. Defaults to 30,000 ms. */
  shutdownTimeoutMs?: number
  /** Per-iterator event capacity. Oldest events are dropped with an overflow diagnostic. Defaults to 256. */
  maxBufferedEvents?: number
  /** Optional bounded retry policy for each initial connection series. */
  initialConnectRetry?: NatsRuntimeInitialConnectRetryOptions
  /** Controls whether a permanently closed owned connection is replaced immediately. */
  connectionRecovery?: NatsRuntimeConnectionRecoveryOptions
  /** Optional connection-wide limits shared by every runtime adapter. */
  limits?: NatsRuntimeLimits
  /** Optional synchronous measurement sink. Sink failures are ignored. */
  telemetry?: NatsailTelemetrySink
  /**
   * Low-cardinality primitive attributes added to every measurement. NATSail's
   * reserved per-event keys take precedence over colliding caller keys.
   */
  telemetryAttributes?: NatsailTelemetryAttributes
  /** Monotonic telemetry clock override, primarily for deterministic hosts and tests. */
  telemetryClock?: NatsailTelemetryClock
}

export interface NatsRuntimeConnectContext {
  /** Aborted on disposal only while this factory is pending. Cooperation is optional; this does not itself abort a WebSocket. */
  readonly signal: AbortSignal
  /** One-based attempt within the current initial-connect retry series. */
  readonly attempt: number
  /** Monotonically increasing attempt identifier within this runtime. */
  readonly attemptId: number
}

/** Opt-in context form; legacy function factories are always invoked without arguments. */
export interface NatsRuntimeConnectFactory {
  create(context: NatsRuntimeConnectContext): Promise<NatsConnection>
}

export class NatsRuntimeShutdownTimeoutError extends Error {
  readonly name = 'NatsRuntimeShutdownTimeoutError'

  constructor(readonly timeoutMs: number) {
    super(`NATS runtime shutdown exceeded ${timeoutMs} ms; unfinished work was abandoned`)
  }
}

export interface NatsRuntimeConnectionRecoveryOptions {
  /** `restart` reconnects immediately; `wait` defers replacement until the next caller. */
  onPermanentClose?: 'restart' | 'wait'
}

export interface NatsRuntimeRetryContext {
  readonly attempt: number
  readonly maxAttempts: number
  readonly error: unknown
}

export interface NatsRuntimeInitialConnectRetryOptions {
  /** Total attempts in one connection series, including the first. Defaults to 1. */
  maxAttempts?: number
  /** Delay between attempts in milliseconds. Defaults to 1,000. */
  delayMs?: number | ((context: NatsRuntimeRetryContext) => number)
  /** Stops the current connection series early when it returns false. */
  shouldRetry?: (context: NatsRuntimeRetryContext) => boolean
}

export interface NatsRuntimeLimits {
  /** Maximum active ordered JetStream consumers. Unbounded by default. */
  maxJetStreamConsumers?: number
  /** Maximum aggregate nats.js pull-buffer message capacity. Unbounded by default. */
  maxBufferedMessages?: number
  /** Maximum aggregate nats.js pull-buffer byte capacity. Unbounded by default. */
  maxBufferedBytes?: number
}

type Deferred<T> = {
  promise: Promise<T>
  resolve: (value: T | PromiseLike<T>) => void
  reject: (reason?: unknown) => void
}

function connectionFailureCategory(error: unknown, disposed: boolean): string {
  if (disposed) return 'cancelled'
  try {
    if (error instanceof Error) {
      switch (error.name) {
        case 'AuthorizationError':
        case 'UserAuthenticationExpiredError':
          return 'authentication'
        case 'TimeoutError':
          return 'timeout'
        case 'ConnectionError':
        case 'ProtocolError':
        case 'ClosedConnectionError':
          return 'connection'
      }
    }
  } catch {
    // An application error's name getter must not replace the original failure.
  }
  return 'unknown'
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

type PayloadDecoder<T, Message> = {
  codec?: NatsPayloadCodec<T>
  decode?: (message: Message) => T | Promise<T>
}

function validateRequestSubjectAndTimeout(options: {
  subject: string
  timeoutMs?: number
}): number {
  if (options.subject.length === 0) {
    throw new TypeError('NATS request subject must not be empty')
  }
  const timeoutMs = options.timeoutMs ?? 5_000
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
    throw new RangeError('NATS request timeoutMs must be a positive integer')
  }
  return timeoutMs
}

function validatePayloadDecoder<T, Message>(
  options: PayloadDecoder<T, Message>,
  operation: string
): void {
  const hasCodec = options.codec !== undefined
  const hasDecoder = options.decode !== undefined
  if (hasCodec === hasDecoder) {
    throw new TypeError(`${operation} requires exactly one codec or decode function`)
  }
}

function decodePayload<T, Message extends { data: Uint8Array }>(
  options: PayloadDecoder<T, Message>,
  message: Message
): T | Promise<T> {
  return options.codec ? options.codec.decode(message.data) : options.decode!(message)
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return typeof (value as Partial<PromiseLike<unknown>> | null | undefined)?.then === 'function'
}

function rejectWhenAborted<T>(
  operation: Promise<T>,
  signal: AbortSignal,
  error: () => Error = () => new NatsRuntimeRequestAbortedError()
): Promise<T> {
  if (signal.aborted) {
    void operation.catch(() => undefined)
    return Promise.reject(error())
  }

  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(error())
    signal.addEventListener('abort', onAbort, { once: true })
    void operation.then(resolve, reject).finally(() => {
      signal.removeEventListener('abort', onAbort)
    })
  })
}

type RuntimeEventSubscriber = {
  readonly queue: NatsRuntimeEvent[]
  /** Pending `next()` calls, resolved in call order. Non-empty only while the queue is empty. */
  readonly waiting: Deferred<IteratorResult<NatsRuntimeEvent, undefined>>[]
  closed: boolean
  dropped: number
}

class RuntimeEventStream implements AsyncIterable<NatsRuntimeEvent> {
  constructor(private readonly capacity = 256) {}

  [Symbol.asyncIterator](): AsyncIterator<NatsRuntimeEvent> {
    const subscriber: RuntimeEventSubscriber = {
      queue: [this.currentStatus],
      waiting: [],
      closed: this.closed,
      dropped: 0,
    }
    if (!subscriber.closed) {
      this.subscribers.add(subscriber)
    }

    return {
      next: () => {
        if (subscriber.dropped > 0) {
          const dropped = subscriber.dropped
          subscriber.dropped = 0
          return Promise.resolve({
            done: false,
            value: {
              type: 'diagnostic' as const,
              source: 'runtime' as const,
              code: 'event-buffer-overflow',
              level: 'warning' as const,
              message:
                'A slow runtime event subscriber lost older events; inspect() returns current state',
              at: Date.now(),
              details: { dropped, capacity: this.capacity },
            },
          })
        }
        const event = subscriber.queue.shift()
        if (event) {
          return Promise.resolve({ done: false, value: event })
        }
        if (subscriber.closed) {
          return Promise.resolve({ done: true, value: undefined })
        }

        const waiting = deferred<IteratorResult<NatsRuntimeEvent, undefined>>()
        subscriber.waiting.push(waiting)
        return waiting.promise
      },
      return: async () => {
        this.remove(subscriber)
        return { done: true, value: undefined }
      },
    }
  }

  private currentStatus: NatsRuntimeStatusEvent = {
    type: 'status',
    state: 'idle',
    at: Date.now(),
  }
  private readonly subscribers = new Set<RuntimeEventSubscriber>()
  private closed = false

  status(): NatsRuntimeStatusEvent {
    return { ...this.currentStatus }
  }

  setStatus(state: NatsRuntimeConnectionState, server?: string): void {
    if (
      this.currentStatus.state === state &&
      this.currentStatus.server === server &&
      !(state === 'closed' && !this.closed)
    ) {
      return
    }

    this.currentStatus = {
      type: 'status',
      state,
      at: Date.now(),
      ...(server === undefined ? {} : { server }),
    }
    this.emit(this.currentStatus)

    if (state === 'closed') {
      this.closed = true
      for (const subscriber of this.subscribers) {
        subscriber.closed = true
        for (const waiting of subscriber.waiting.splice(0)) {
          waiting.resolve({ done: true, value: undefined })
        }
      }
      this.subscribers.clear()
    }
  }

  diagnostic(event: NatsRuntimeDiagnostic): void {
    this.emit({ type: 'diagnostic', at: Date.now(), ...event })
  }

  private emit(event: NatsRuntimeEvent): void {
    if (this.closed) return

    for (const subscriber of this.subscribers) {
      const waiting = subscriber.waiting.shift()
      if (waiting) {
        waiting.resolve({ done: false, value: event })
      } else {
        if (subscriber.queue.length === this.capacity) {
          subscriber.queue.shift()
          subscriber.dropped = Math.min(Number.MAX_SAFE_INTEGER, subscriber.dropped + 1)
        }
        subscriber.queue.push(event)
      }
    }
  }

  private remove(subscriber: RuntimeEventSubscriber): void {
    subscriber.closed = true
    subscriber.queue.length = 0
    subscriber.dropped = 0
    this.subscribers.delete(subscriber)
    for (const waiting of subscriber.waiting.splice(0)) {
      waiting.resolve({ done: true, value: undefined })
    }
  }
}

const coreOverflowSignal = Object.freeze({ source: 'core', signal: 'overflow' })

class CoreSubscription<T> implements CoreSubscriptionLease {
  readonly ready: Promise<void>
  readonly closed: Promise<void>

  private readonly readyState = deferred<void>()
  private readonly closedState = deferred<void>()
  private readonly capacity: number | undefined
  // Unread messages live in queue[head..]. The array grows on demand, so a large maxPending
  // costs nothing until messages queue; consumed slots are compacted away in amortized O(1).
  private queue: (Msg | undefined)[] = []
  private head = 0
  private dropped = 0
  private overflowReported = false
  private overflowError: NatsSubscriptionOverflowError | undefined
  private subscriptionError: Error | undefined
  private subscriptionDone = false
  private wakeup: (() => void) | undefined
  private subscription?: Subscription
  private closeRequested = false
  private readySettled = false
  private readonly cancellation = new AbortController()

  constructor(
    connection: Promise<NatsConnection>,
    private readonly options: CoreSubscriptionOptions<T>,
    private readonly handler: MessageHandler<T>,
    private readonly adapter: NatsRuntimeAdapter
  ) {
    this.capacity = options.maxPending
    this.ready = this.readyState.promise
    this.closed = this.closedState.promise

    // Callers still observe the original promises; ignored startup/processing
    // errors must not become unhandled rejections during disposal.
    void this.ready.catch(() => undefined)
    void this.closed.catch(() => undefined)
    void this.start(connection)
  }

  inspect(): CoreSubscriptionInspection {
    if (this.capacity !== undefined) {
      return { pending: this.queue.length - this.head, dropped: this.dropped }
    }
    return { pending: this.subscription?.getPending() ?? 0, dropped: 0 }
  }

  async close(): Promise<void> {
    if (!this.closeRequested) {
      this.closeRequested = true
      // Drain stops server delivery without discarding buffered messages.
      if (this.subscription && !this.subscription.isClosed()) {
        try {
          await this.subscription.drain()
        } catch (error) {
          if (
            !(
              error instanceof Error &&
              (error.name === 'ClosedConnectionError' || error.name === 'InvalidOperationError')
            )
          ) {
            throw error
          }
        }
      }
    }

    return this.closed
  }

  abort(reason: Error): void {
    this.closeRequested = true
    this.cancellation.abort(reason)
    this.subscription?.unsubscribe()
    this.clearQueue()
    this.wake()
  }

  private async start(connectionPromise: Promise<NatsConnection>): Promise<void> {
    let abort: (() => void) | undefined

    try {
      const connection = await rejectWhenAborted(
        connectionPromise,
        this.cancellation.signal,
        () => this.cancellation.signal.reason
      )

      if (this.closeRequested || this.options.signal?.aborted) {
        this.resolveReady()
        this.closedState.resolve()
        return
      }

      const subscription =
        this.capacity !== undefined
          ? connection.subscribe(this.options.subject, {
              ...(this.options.queue === undefined ? {} : { queue: this.options.queue }),
              callback: (err, message) => {
                if (err === null) return this.enqueue(message)
                if (!this.closeRequested && !this.cancellation.signal.aborted) {
                  this.subscriptionError ??= err
                }
                this.wake()
              },
            })
          : this.options.queue
            ? connection.subscribe(this.options.subject, { queue: this.options.queue })
            : connection.subscribe(this.options.subject)
      this.subscription = subscription

      abort = () => {
        this.abort(this.options.signal?.reason)
      }
      this.options.signal?.addEventListener('abort', abort, { once: true })
      this.resolveReady()

      const context: NatsHandlerContext = Object.freeze({ signal: this.cancellation.signal })
      if (this.capacity !== undefined) {
        await this.runBoundedLoop(subscription, context)
      } else {
        await this.runUnboundedLoop(subscription, context)
      }

      const subscriptionError = this.subscriptionError ?? (await subscription.closed)
      if (subscriptionError && !this.cancellation.signal.aborted) {
        throw subscriptionError
      }

      this.closedState.resolve()
    } catch (error) {
      if (this.closeRequested && !this.subscription && !this.cancellation.signal.aborted) {
        this.resolveReady()
        this.closedState.resolve()
        return
      }
      if (!this.readySettled) {
        this.readySettled = true
        this.readyState.reject(error)
      }
      this.closedState.reject(error)
    } finally {
      this.subscription?.unsubscribe()
      this.clearQueue()
      this.wake()
      if (abort) {
        this.options.signal?.removeEventListener('abort', abort)
      }
    }
  }

  private async runUnboundedLoop(
    subscription: Subscription,
    context: NatsHandlerContext
  ): Promise<void> {
    const { signal } = this.cancellation
    for await (const message of subscription) {
      if (signal.aborted) throw signal.reason
      let decoded = decodePayload(this.options, message)
      if (isPromiseLike(decoded)) decoded = await decoded
      if (signal.aborted) throw signal.reason
      const handled = this.handler(decoded, message, context)
      if (isPromiseLike(handled)) await handled
      if (signal.aborted) throw signal.reason
    }
  }

  private async runBoundedLoop(
    subscription: Subscription,
    context: NatsHandlerContext
  ): Promise<void> {
    const { signal } = this.cancellation
    const settle = (error: unknown) => {
      if (error && !this.closeRequested && !signal.aborted) {
        this.subscriptionError ??= error instanceof Error ? error : new Error(String(error))
      }
      this.subscriptionDone = true
      this.wake()
    }
    void subscription.closed.then(settle, settle)

    while (true) {
      const failure = this.overflowError ?? this.subscriptionError
      if (failure !== undefined) throw failure
      if (this.head === this.queue.length) {
        if (this.subscriptionDone || signal.aborted) return
        await this.waitForWork()
        continue
      }
      const message = this.shift()
      // One diagnostic per overflow episode; the episode ends when the queue drains to empty.
      if (this.queue.length === 0) this.overflowReported = false
      let decoded = decodePayload(this.options, message)
      if (isPromiseLike(decoded)) decoded = await decoded
      if (signal.aborted) throw signal.reason
      const handled = this.handler(decoded, message, context)
      if (isPromiseLike(handled)) await handled
      if (signal.aborted) throw signal.reason
    }
  }

  private enqueue(message: Msg): void {
    if (this.overflowError !== undefined || this.cancellation.signal.aborted) {
      this.dropped += 1
      return
    }
    const capacity = this.capacity!
    if (this.queue.length - this.head < capacity) {
      this.queue.push(message)
      this.wake()
      return
    }

    this.dropped += 1
    const policy = this.options.overflow!
    let error: NatsSubscriptionOverflowError | undefined
    if (policy === 'drop-oldest') {
      this.shift()
      this.queue.push(message)
    } else {
      error = this.overflowError = new NatsSubscriptionOverflowError(this.options.subject, capacity)
      this.clearQueue()
      this.subscription?.unsubscribe()
      this.wake()
    }
    this.adapter.telemetry.counter('natsail.buffer.signals', 1, coreOverflowSignal)
    if (this.overflowReported) return
    this.overflowReported = true
    this.adapter.reportDiagnostic({
      source: 'runtime',
      code: 'core-subscription-overflow',
      level: error ? 'error' : 'warning',
      message: error
        ? error.message
        : `Core NATS subscription on "${this.options.subject}" exceeded maxPending limit (${capacity}); dropping oldest message`,
      ...(error && { error }),
      details: {
        subject: this.options.subject,
        maxPending: capacity,
        overflow: policy,
        dropped: this.dropped,
      },
    })
  }

  private shift(): Msg {
    const queue = this.queue
    const message = queue[this.head]!
    // Clear the slot so a consumed message is not kept alive until the next compaction.
    queue[this.head] = undefined
    this.head += 1
    if (this.head === queue.length) {
      queue.length = 0
      this.head = 0
    } else if (this.head * 2 >= queue.length) {
      queue.splice(0, this.head)
      this.head = 0
    }
    return message
  }

  private clearQueue(): void {
    this.dropped += this.queue.length - this.head
    this.queue = []
    this.head = 0
  }

  private waitForWork(): Promise<void> {
    return new Promise<void>((resolve) => {
      this.wakeup = resolve
    })
  }

  private wake(): void {
    const resolve = this.wakeup
    if (resolve) {
      this.wakeup = undefined
      resolve()
    }
  }

  private resolveReady(): void {
    if (!this.readySettled) {
      this.readySettled = true
      this.readyState.resolve()
    }
  }
}

const coreSuccess = Object.freeze({ outcome: 'success', source: 'core' })
const coreFailure = Object.freeze({ outcome: 'failure', source: 'core' })

class DefaultNatsRuntime implements NatsRuntime {
  readonly [NATS_RUNTIME_ADAPTER]: NatsRuntimeAdapter
  readonly events: AsyncIterable<NatsRuntimeEvent>

  private readonly eventStream: RuntimeEventStream
  private readonly telemetry: NatsailTelemetryReporter
  private connectionPromise: Promise<NatsConnection> | undefined
  private reconnectPromise: Promise<NatsConnection> | undefined
  private reconnectId = 0
  private activeConnection: NatsConnection | undefined
  private connectionGeneration = 0
  private connectionAttemptId = 0
  private pendingFactoryCancellation: AbortController | undefined
  private lateConnectionCleanup: Promise<void> | undefined
  private readonly resources = new Set<RuntimeResource>()
  private usedJetStreamConsumers = 0
  private usedBufferedMessages = 0
  private usedBufferedBytes = 0
  private closePromise?: Promise<void>
  private closeRequested = false
  private readonly retryAbortController = new AbortController()
  private disconnectedAt: number | undefined

  constructor(private readonly options: NatsRuntimeOptions) {
    this.eventStream = new RuntimeEventStream(options.maxBufferedEvents)
    this.telemetry = createNatsailTelemetryReporter({
      ...(options.telemetry === undefined ? {} : { sink: options.telemetry }),
      ...(options.telemetryClock === undefined ? {} : { clock: options.telemetryClock }),
      ...(options.telemetryAttributes === undefined
        ? {}
        : { attributes: options.telemetryAttributes }),
    })
    this[NATS_RUNTIME_ADAPTER] = {
      manage: <T extends RuntimeResource>(
        create: () => T,
        allocation?: RuntimeResourceAllocation
      ): T => this.manage(create, allocation),
      reportDiagnostic: (diagnostic) => this.eventStream.diagnostic(diagnostic),
      telemetry: this.telemetry,
    }
    this.events = this.eventStream
    this.recordConfiguredLimits()
  }

  connection(): Promise<NatsConnection> {
    if (this.closeRequested) {
      return Promise.reject(new Error('The NATS runtime is closed'))
    }

    if (this.activeConnection?.isClosed()) {
      this.activeConnection = undefined
      this.connectionPromise = undefined
    }

    if (!this.connectionPromise) {
      const pending = deferred<NatsConnection>()
      const connectionPromise = pending.promise
      // Publish the shared promise before invoking user factory/telemetry code.
      this.connectionPromise = connectionPromise
      void connectionPromise.catch(() => {
        if (this.connectionPromise === connectionPromise) {
          this.connectionPromise = undefined
        }
      })
      void this.connectWithRetry().then(pending.resolve, pending.reject)
    }
    return this.connectionPromise
  }

  reconnect(options: NatsRuntimeReconnectOptions = {}): Promise<NatsConnection> {
    if (this.closeRequested) {
      return Promise.reject(new Error('The NATS runtime is closed'))
    }
    if (!this.reconnectPromise) {
      const reconnectId = ++this.reconnectId
      const reconnecting = Promise.resolve()
        .then(() => this.reconnectConnection())
        .then((connection) => {
          this.assertOpen()
          this.reportLifecycle({
            source: 'connection',
            code: 'reconnect-completed',
            level: 'info',
            message: 'The explicit NATS reconnect completed',
            details: { reconnectId },
          })
          return connection
        })
        .catch((error: unknown) => {
          this.reportLifecycle({
            source: 'connection',
            code: 'reconnect-failed',
            level: 'warning',
            message: 'The explicit NATS reconnect did not complete',
            details: {
              reconnectId,
              disposed: this.closeRequested,
              failureCategory: connectionFailureCategory(error, this.closeRequested),
            },
          })
          throw error
        })
      this.reconnectPromise = reconnecting
      this.reportLifecycle({
        source: 'connection',
        code: 'reconnect-requested',
        level: 'info',
        message: 'The NATS runtime was asked to reconnect',
        details: {
          reconnectId,
          ...(options.reason === undefined ? {} : { reason: options.reason }),
        },
      })
      void reconnecting
        .finally(() => {
          if (this.reconnectPromise === reconnecting) this.reconnectPromise = undefined
        })
        .catch(() => undefined)
    }
    return this.reconnectPromise
  }

  private async reconnectConnection(): Promise<NatsConnection> {
    this.assertOpen()
    let connection = await this.whileOpen(this.connection())
    this.assertOpen()

    if (connection.isClosed()) {
      this.clearConnection(connection)
      connection = await this.whileOpen(this.connection())
      return connection
    }

    const reconnectCycle = this.observeReconnectCycle()
    try {
      await this.whileOpen(
        Promise.race([
          Promise.all([connection.reconnect(), reconnectCycle.completed]),
          connection.closed().then(() => {
            throw new Error('The NATS connection closed during reconnect')
          }),
        ])
      )
    } catch (error) {
      this.assertOpen()
      if (!connection.isClosed()) throw error
    } finally {
      await reconnectCycle.cancel()
    }

    this.assertOpen()
    if (connection.isClosed()) {
      this.clearConnection(connection)
      return this.whileOpen(this.connection())
    }
    return connection
  }

  private assertOpen(): void {
    if (this.closeRequested) throw new Error('The NATS runtime is closed')
  }

  private whileOpen<T>(operation: Promise<T>): Promise<T> {
    return rejectWhenAborted(
      operation,
      this.retryAbortController.signal,
      () => new Error('The NATS runtime is closed')
    )
  }

  private observeReconnectCycle(): { completed: Promise<void>; cancel(): Promise<void> } {
    const iterator = this.eventStream[Symbol.asyncIterator]()
    const completed = (async () => {
      let disconnected = false
      while (true) {
        const next = await iterator.next()
        if (next.done) throw new Error('The NATS runtime closed during reconnect')
        if (next.value.type !== 'status') continue
        if (next.value.state === 'disconnected' || next.value.state === 'reconnecting') {
          disconnected = true
        } else if (disconnected && next.value.state === 'connected') {
          return
        } else if (next.value.state === 'closed') {
          throw new Error('The NATS runtime closed during reconnect')
        }
      }
    })()
    void completed.catch(() => undefined)
    return {
      completed,
      cancel: async () => {
        await iterator.return?.()
      },
    }
  }

  async publish(
    subject: string,
    data: Payload = new Uint8Array(0),
    options?: PublishOptions
  ): Promise<void> {
    const startedAt = this.telemetry.enabled ? this.telemetry.now() : 0
    try {
      const connection = await this.connection()
      connection.publish(subject, data, options)
      this.telemetry.duration('natsail.core.publish.duration', startedAt, coreSuccess)
    } catch (error) {
      this.telemetry.duration('natsail.core.publish.duration', startedAt, coreFailure)
      throw error
    }
  }

  async request<T>(options: CoreRequestOptions<T>): Promise<T> {
    const timeoutMs = validateRequestSubjectAndTimeout(options)
    if (options.signal?.aborted) {
      throw new NatsRuntimeRequestAbortedError()
    }
    validatePayloadDecoder(options, 'NATS request')
    const startedAt = this.telemetry.enabled ? this.telemetry.now() : 0
    try {
      const operation = (async () => {
        const connection = await this.connection()
        if (options.signal?.aborted) {
          throw new NatsRuntimeRequestAbortedError()
        }
        const response = await connection.request(
          options.subject,
          options.data ?? new Uint8Array(0),
          {
            timeout: timeoutMs,
            ...(options.headers === undefined ? {} : { headers: options.headers }),
          }
        )
        return decodePayload(options, response)
      })()

      const runtimeBound = rejectWhenAborted(operation, this.retryAbortController.signal)
      const result = await (options.signal
        ? rejectWhenAborted(runtimeBound, options.signal)
        : runtimeBound)
      this.telemetry.duration('natsail.core.request.duration', startedAt, coreSuccess)
      return result
    } catch (error) {
      this.telemetry.duration('natsail.core.request.duration', startedAt, coreFailure)
      throw error
    }
  }

  subscribe<T>(
    options: CoreSubscriptionOptions<T>,
    handler: MessageHandler<T>
  ): CoreSubscriptionLease {
    if (this.closeRequested) {
      throw new Error('The NATS runtime is closed')
    }
    validatePayloadDecoder(options, 'NATS subscription')
    if (
      options.maxPending !== undefined &&
      (!Number.isSafeInteger(options.maxPending) || options.maxPending < 1)
    ) {
      throw new RangeError('NATS subscription maxPending must be a positive safe integer')
    }
    if ((options.maxPending === undefined) !== (options.overflow === undefined)) {
      throw new TypeError('NATS subscription maxPending and overflow must be set together')
    }
    if (
      options.overflow !== undefined &&
      options.overflow !== 'drop-oldest' &&
      options.overflow !== 'close'
    ) {
      throw new TypeError('NATS subscription overflow must be drop-oldest or close')
    }

    const allocation =
      options.maxPending === undefined ? undefined : { bufferedMessages: options.maxPending }

    return this.manage(
      () => new CoreSubscription(this.connection(), options, handler, this[NATS_RUNTIME_ADAPTER]),
      allocation
    )
  }

  inspect(): NatsRuntimeInspection {
    return {
      connection: this.eventStream.status(),
      connectionGeneration: this.connectionGeneration,
      activeResources: this.resources.size,
      usedJetStreamConsumers: this.usedJetStreamConsumers,
      usedBufferedMessages: this.usedBufferedMessages,
      usedBufferedBytes: this.usedBufferedBytes,
      limits: { ...this.options.limits },
    }
  }

  close(): Promise<void> {
    if (this.closePromise) return this.closePromise
    this.closeRequested = true
    this.closePromise = Promise.resolve().then(() => this.closeRuntime())
    this.reportLifecycle({
      source: 'runtime',
      code: 'disposal-requested',
      level: 'info',
      message: 'The NATS runtime shutdown was requested',
      details: { timeoutMs: this.options.shutdownTimeoutMs ?? 30_000 },
    })
    this.retryAbortController.abort()
    this.pendingFactoryCancellation?.abort(new Error('The NATS runtime is closed'))
    return this.closePromise
  }

  private async closeRuntime(): Promise<void> {
    const resources = [...this.resources]
    const timeoutMs = this.options.shutdownTimeoutMs ?? 30_000
    let timer: ReturnType<typeof setTimeout> | undefined
    const graceful = async () => {
      const results = await Promise.allSettled(
        resources.map((resource) => Promise.resolve().then(() => resource.close()))
      )
      if (this.connectionPromise) {
        await this.connectionPromise.catch(() => undefined)
      }
      const connection = this.activeConnection
      if (connection && !connection.isClosed()) await connection.drain()
      // Factory failure/cancellation needs no connection cleanup. A returned
      // connection whose cleanup failed must not count as graceful disposal.
      await this.lateConnectionCleanup
      const errors = results
        .filter((result) => result.status === 'rejected')
        .map((result) => result.reason)
      if (errors.length) throw new AggregateError(errors, 'NATS runtime resource cleanup failed')
    }
    const expired = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        const error = new NatsRuntimeShutdownTimeoutError(timeoutMs)
        for (const resource of resources) {
          try {
            resource.abort?.(error)
          } catch {
            /* Continue closing the other resources. */
          }
        }
        reject(error)
      }, timeoutMs)
    })
    try {
      await Promise.race([graceful(), expired])
      this.reportLifecycle({
        source: 'runtime',
        code: 'disposal-completed',
        level: 'info',
        message: 'The NATS runtime completed graceful shutdown',
      })
    } catch (error) {
      this.reportLifecycle({
        source: 'runtime',
        code:
          error instanceof NatsRuntimeShutdownTimeoutError
            ? 'disposal-timed-out'
            : 'disposal-failed',
        level: 'error',
        message: 'The NATS runtime could not finish graceful shutdown',
        details: { timeoutMs },
      })
      this.forceCloseConnection()
      throw error
    } finally {
      clearTimeout(timer)
      this.eventStream.setStatus('closed')
    }
  }

  private forceCloseConnection(): void {
    const connection = this.activeConnection
    if (connection && !connection.isClosed()) {
      try {
        void connection.close().catch(() => undefined)
      } catch {
        /* Preserve the shutdown failure. */
      }
    }
  }

  private async connectWithRetry(): Promise<NatsConnection> {
    const maxAttempts = this.options.initialConnectRetry?.maxAttempts ?? 1

    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      this.assertOpen()

      const startedAt = this.telemetry.enabled ? this.telemetry.now() : 0
      this.assertOpen()
      this.telemetry.counter('natsail.connection.attempts', 1, { source: 'runtime' })
      this.assertOpen()
      this.eventStream.setStatus('connecting')
      const cancellation = new AbortController()
      const attemptId = ++this.connectionAttemptId
      this.pendingFactoryCancellation = cancellation
      this.reportLifecycle({
        source: 'connection',
        code: 'connection-attempt-started',
        level: 'info',
        message: 'A NATS connection factory attempt started',
        details: { attempt, attemptId },
      })
      let connection: NatsConnection
      try {
        this.assertOpen()
        connection = await (typeof this.options.connect === 'function'
          ? this.options.connect()
          : this.options.connect.create({ signal: cancellation.signal, attempt, attemptId }))
        this.pendingFactoryCancellation = undefined
        if (connection.isClosed()) {
          throw new Error('The NATS connection factory returned a closed connection')
        }
        if (this.closeRequested) {
          this.reportLifecycle({
            source: 'connection',
            code: 'late-connection-discarded',
            level: 'info',
            message: 'Discarding a connection returned after disposal',
            details: { attempt, attemptId },
          })
          if (!connection.isClosed()) {
            this.lateConnectionCleanup = Promise.resolve().then(() => connection.close())
            try {
              await this.lateConnectionCleanup
            } catch (error) {
              this.reportLifecycle({
                source: 'connection',
                code: 'late-connection-cleanup-failed',
                level: 'error',
                message: 'Late connection cleanup failed',
                details: { attempt, attemptId },
              })
              throw error
            }
          }
          throw new Error('The NATS runtime is closed')
        }
      } catch (error) {
        this.pendingFactoryCancellation = undefined
        const failureCategory = connectionFailureCategory(error, this.closeRequested)
        this.reportLifecycle({
          source: 'connection',
          code: 'connection-attempt-failed',
          level: 'warning',
          message: 'The NATS connection attempt failed or was cancelled',
          details: { attempt, attemptId, disposed: this.closeRequested, failureCategory },
        })
        this.telemetry.duration('natsail.connection.attempt.duration', startedAt, {
          outcome: 'failure',
          source: 'runtime',
        })
        if (this.closeRequested) {
          throw error
        }

        const context: NatsRuntimeRetryContext = { attempt, maxAttempts, error }
        const retryAllowed =
          attempt < maxAttempts &&
          (this.options.initialConnectRetry?.shouldRetry?.(context) ?? true)
        this.assertOpen()

        if (!retryAllowed) {
          this.reportLifecycle({
            source: 'connection',
            code: 'connection-failed',
            level: 'error',
            message: `The NATS connection failed after ${attempt} attempt${attempt === 1 ? '' : 's'}`,
            details: { attempt, attemptId, maxAttempts, retryAllowed, failureCategory },
          })
          this.assertOpen()
          this.eventStream.setStatus('disconnected')
          this.markDisconnected()
          throw error
        }

        const delayMs = this.retryDelay(context)
        this.assertOpen()

        this.reportLifecycle({
          source: 'connection',
          code: 'connection-retry-scheduled',
          level: 'warning',
          message: 'The NATS connection attempt failed; another attempt is scheduled',
          details: {
            attempt,
            attemptId,
            nextAttempt: attempt + 1,
            maxAttempts,
            delayMs,
            failureCategory,
          },
        })
        this.assertOpen()
        this.eventStream.setStatus('disconnected')
        this.markDisconnected()
        await this.waitForRetry(delayMs)
        continue
      }

      this.activeConnection = connection
      this.connectionGeneration += 1
      this.reportLifecycle({
        source: 'connection',
        code: 'connection-attempt-succeeded',
        level: 'info',
        message: 'A NATS connection factory attempt was adopted',
        details: { attempt, attemptId },
      })
      this.assertOpen()
      this.telemetry.duration('natsail.connection.attempt.duration', startedAt, {
        outcome: 'success',
        source: 'runtime',
      })
      this.assertOpen()
      this.eventStream.setStatus('connected', connection.getServer())
      this.markRecovered()
      this.assertOpen()
      void this.observeConnection(connection, this.connectionGeneration)
      void this.observePermanentClose(connection)
      return connection
    }

    throw new Error('The NATS connection retry series ended unexpectedly')
  }

  private retryDelay(context: NatsRuntimeRetryContext): number {
    const configured = this.options.initialConnectRetry?.delayMs ?? 1_000
    const delayMs = typeof configured === 'function' ? configured(context) : configured
    if (!Number.isSafeInteger(delayMs) || delayMs < 0) {
      throw new RangeError('NATS runtime retry delay must be a non-negative integer')
    }
    return delayMs
  }

  private reportLifecycle(diagnostic: NatsRuntimeDiagnostic): void {
    const failureCategory = diagnostic.details?.failureCategory as string | undefined
    this.eventStream.diagnostic({
      ...diagnostic,
      details: { generation: this.connectionGeneration, ...diagnostic.details },
    })
    // The event stream terminates at shutdown. Telemetry can still report a late factory result.
    this.telemetry.counter('natsail.connection.transitions', 1, {
      source: diagnostic.source,
      state: diagnostic.code,
      ...(failureCategory === undefined ? {} : { failureCategory }),
    })
  }

  private waitForRetry(delayMs: number): Promise<void> {
    if (this.closeRequested || this.retryAbortController.signal.aborted) {
      return Promise.reject(new Error('The NATS runtime is closed'))
    }
    if (delayMs === 0) {
      return Promise.resolve()
    }

    return new Promise((resolve, reject) => {
      const onAbort = () => {
        clearTimeout(timer)
        reject(new Error('The NATS runtime is closed'))
      }
      const timer = setTimeout(() => {
        this.retryAbortController.signal.removeEventListener('abort', onAbort)
        resolve()
      }, delayMs)
      this.retryAbortController.signal.addEventListener('abort', onAbort, { once: true })
    })
  }

  private async observeConnection(connection: NatsConnection, generation: number): Promise<void> {
    try {
      for await (const status of connection.status()) {
        if (
          this.closeRequested ||
          generation !== this.connectionGeneration ||
          connection !== this.activeConnection
        ) {
          return
        }
        this.reportConnectionStatus(connection, status)
      }
    } catch (error) {
      this.eventStream.diagnostic({
        source: 'connection',
        code: 'status-stream-failed',
        level: 'error',
        message: 'The NATS connection status stream failed',
        ...(error instanceof Error ? { error } : {}),
      })
    }
  }

  private reportConnectionStatus(connection: NatsConnection, status: Status): void {
    switch (status.type) {
      case 'disconnect':
        this.eventStream.setStatus('disconnected', status.server)
        this.markDisconnected()
        break
      case 'reconnecting':
        this.eventStream.setStatus('reconnecting')
        break
      case 'reconnect':
        this.eventStream.setStatus('connected', status.server)
        this.markRecovered()
        break
      case 'close':
        this.handlePermanentClose(connection)
        break
      case 'forceReconnect':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'forced-reconnect',
          level: 'info',
          message: 'The NATS connection was asked to reconnect',
        })
        break
      case 'error':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'connection-error',
          level: 'error',
          message: status.error.message,
          error: status.error,
        })
        break
      case 'staleConnection':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'stale-connection',
          level: 'warning',
          message: 'The NATS connection became stale',
        })
        break
      case 'slowConsumer':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'slow-consumer',
          level: 'warning',
          message: 'A Core NATS subscription is consuming too slowly',
          details: { pending: status.pending },
        })
        this.telemetry.counter('natsail.buffer.signals', 1, {
          source: 'core',
          signal: 'slow-consumer',
        })
        break
      case 'ldm':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'lame-duck-mode',
          level: 'warning',
          message: 'The NATS server entered lame duck mode',
          details: { server: status.server },
        })
        break
      case 'update':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'cluster-update',
          level: 'info',
          message: 'The NATS cluster server pool changed',
          details: { added: status.added ?? [], deleted: status.deleted ?? [] },
        })
        break
      case 'ping':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'client-ping',
          level: status.pendingPings > 0 ? 'warning' : 'info',
          message: 'The NATS client reported pending pings',
          details: { pendingPings: status.pendingPings },
        })
        break
      case 'authenticatorPending':
        this.eventStream.diagnostic({
          source: 'connection',
          code: 'authenticator-pending',
          level: 'warning',
          message: 'The NATS server rejected the connection before the authenticator resolved',
          details: { server: status.server, pendingMs: status.pending },
        })
        break
    }
  }

  private async observePermanentClose(connection: NatsConnection): Promise<void> {
    const error = await connection.closed()
    this.handlePermanentClose(connection, error)
  }

  private handlePermanentClose(connection: NatsConnection, error?: void | Error): void {
    if (connection !== this.activeConnection) return

    this.clearConnection(connection)
    if (this.closeRequested) return

    this.eventStream.diagnostic({
      source: 'connection',
      code: 'connection-closed',
      level: 'warning',
      message: 'The owned NATS connection closed permanently',
      ...(error instanceof Error ? { error } : {}),
      details: { generation: this.connectionGeneration },
    })
    this.eventStream.setStatus('disconnected')
    this.markDisconnected()

    if ((this.options.connectionRecovery?.onPermanentClose ?? 'restart') === 'restart') {
      void this.connection().catch(() => undefined)
    }
  }

  private clearConnection(connection: NatsConnection): void {
    if (connection !== this.activeConnection) return
    this.activeConnection = undefined
    this.connectionPromise = undefined
  }

  private manage<T extends RuntimeResource>(
    create: () => T,
    requestedAllocation: RuntimeResourceAllocation = {}
  ): T {
    if (this.closeRequested) {
      throw new Error('The NATS runtime is closed')
    }

    const allocation = this.reserve(requestedAllocation)
    let resource: T
    try {
      resource = create()
    } catch (error) {
      this.release(allocation)
      throw error
    }

    this.resources.add(resource)
    this.recordResourceTelemetry('allocated')
    void resource.closed
      .finally(() => {
        this.resources.delete(resource)
        this.release(allocation)
        this.recordResourceTelemetry('released')
      })
      .catch(() => undefined)
    return resource
  }

  private reserve(allocation: RuntimeResourceAllocation): Required<RuntimeResourceAllocation> {
    const jetStreamConsumers = allocation.jetStreamConsumers ?? 0
    const bufferedMessages = allocation.bufferedMessages ?? 0
    const bufferedBytes = allocation.bufferedBytes ?? 0
    this.validateAllocation('jetStreamConsumers', jetStreamConsumers)
    this.validateAllocation('bufferedMessages', bufferedMessages)
    this.validateAllocation('bufferedBytes', bufferedBytes)

    this.assertWithinLimit(
      'jetstream-consumers',
      this.options.limits?.maxJetStreamConsumers,
      this.usedJetStreamConsumers,
      jetStreamConsumers
    )
    this.assertWithinLimit(
      'buffered-messages',
      this.options.limits?.maxBufferedMessages,
      this.usedBufferedMessages,
      bufferedMessages
    )
    this.assertWithinLimit(
      'buffered-bytes',
      this.options.limits?.maxBufferedBytes,
      this.usedBufferedBytes,
      bufferedBytes
    )

    this.usedJetStreamConsumers += jetStreamConsumers
    this.usedBufferedMessages += bufferedMessages
    this.usedBufferedBytes += bufferedBytes
    return { jetStreamConsumers, bufferedMessages, bufferedBytes }
  }

  private release(allocation: Required<RuntimeResourceAllocation>): void {
    this.usedJetStreamConsumers -= allocation.jetStreamConsumers
    this.usedBufferedMessages -= allocation.bufferedMessages
    this.usedBufferedBytes -= allocation.bufferedBytes
  }

  private assertWithinLimit(
    code: NatsRuntimeLimitCode,
    limit: number | undefined,
    used: number,
    requested: number
  ): void {
    if (limit === undefined || used + requested <= limit) return

    const error = new NatsRuntimeLimitError(code, limit, used, requested)
    this.eventStream.diagnostic({
      source: 'runtime',
      code: 'resource-limit-exceeded',
      level: 'warning',
      message: error.message,
      error,
      details: { resource: code, limit, used, requested },
    })
    this.telemetry.counter('natsail.runtime.resource.operations', 1, {
      action: 'rejected',
      resource: code,
      source: 'runtime',
    })
    throw error
  }

  private markDisconnected(): void {
    if (!this.telemetry.enabled || this.disconnectedAt !== undefined) return
    this.disconnectedAt = this.telemetry.now()
    this.telemetry.counter('natsail.connection.transitions', 1, {
      source: 'runtime',
      state: 'disconnected',
    })
  }

  private markRecovered(): void {
    if (this.disconnectedAt === undefined) return
    const startedAt = this.disconnectedAt
    this.disconnectedAt = undefined
    this.telemetry.counter('natsail.connection.transitions', 1, {
      source: 'runtime',
      state: 'recovered',
    })
    this.telemetry.duration('natsail.connection.recovery.duration', startedAt, {
      outcome: 'success',
      source: 'runtime',
    })
  }

  private recordResourceTelemetry(action: 'allocated' | 'released'): void {
    this.telemetry.counter('natsail.runtime.resource.operations', 1, {
      action,
      resource: 'managed',
      source: 'runtime',
    })
    this.telemetry.gauge('natsail.runtime.resources.active', this.resources.size, {
      resource: 'managed',
      source: 'runtime',
    })
    this.telemetry.gauge('natsail.runtime.capacity.used', this.usedJetStreamConsumers, {
      resource: 'jetstream-consumers',
      source: 'runtime',
    })
    this.telemetry.gauge('natsail.runtime.capacity.used', this.usedBufferedMessages, {
      resource: 'buffered-messages',
      source: 'runtime',
    })
    this.telemetry.gauge('natsail.runtime.capacity.used', this.usedBufferedBytes, {
      resource: 'buffered-bytes',
      source: 'runtime',
    })
  }

  private recordConfiguredLimits(): void {
    const limits = [
      ['jetstream-consumers', this.options.limits?.maxJetStreamConsumers],
      ['buffered-messages', this.options.limits?.maxBufferedMessages],
      ['buffered-bytes', this.options.limits?.maxBufferedBytes],
    ] as const
    for (const [resource, value] of limits) {
      if (value === undefined) continue
      this.telemetry.gauge('natsail.runtime.capacity.limit', value, {
        resource,
        source: 'runtime',
      })
    }
  }

  private validateAllocation(name: string, value: number): void {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new RangeError(`NATS runtime allocation ${name} must be a non-negative integer`)
    }
  }
}

type QueuedMessages = AsyncIterable<Msg> & { stop(error?: Error): void }

/**
 * One scatter-gather request. It is also the runtime resource, so `runtime.close()` and the
 * shutdown timeout can stop the nats.js iterator and settle at once, even when the consumer
 * stopped calling `next()` without calling `return()`.
 */
class RequestManyIterator<T> implements AsyncIterator<T, undefined>, RuntimeResource {
  readonly closed: Promise<void>

  private readonly closedState = deferred<void>()
  private readonly cancellation = new AbortController()
  private readonly telemetry: NatsailTelemetryReporter
  private readonly startedAt: number
  private queue: QueuedMessages | undefined
  private messages: AsyncIterator<Msg> | undefined
  private responses = 0
  private finished = false
  private stepping: Promise<unknown> = Promise.resolve()

  constructor(
    private readonly runtime: NatsRuntime,
    private readonly options: CoreRequestManyOptions<T>,
    private readonly timeoutMs: number
  ) {
    const adapter = runtime[NATS_RUNTIME_ADAPTER]
    this.telemetry = adapter.telemetry
    this.startedAt = this.telemetry.enabled ? this.telemetry.now() : 0
    this.closed = this.closedState.promise
    adapter.manage(() => this)
    if (options.signal?.aborted) this.abort()
    else options.signal?.addEventListener('abort', this.abort, { once: true })
  }

  next(): Promise<IteratorResult<T, undefined>> {
    // Serialize next() calls so responses are counted and yielded in arrival order.
    const result = this.stepping.then(() => this.step())
    this.stepping = result.catch(() => undefined)
    return result
  }

  async return(): Promise<IteratorResult<T, undefined>> {
    this.finish(false)
    await this.closed
    return { done: true, value: undefined }
  }

  readonly abort = (): void => {
    if (this.finished) return
    this.cancellation.abort(new NatsRuntimeRequestAbortedError())
    this.finish(true)
  }

  close(): Promise<void> {
    this.abort()
    return this.closed
  }

  private async step(): Promise<IteratorResult<T, undefined>> {
    const { signal } = this.cancellation
    const done: IteratorReturnResult<undefined> = { done: true, value: undefined }
    // Every await races the iterator's close, so return(), abort and runtime close all wake it.
    // After each await, an abort wins first, then any finish, so no work or value outlives it.
    const untilClosed = <V>(promise: Promise<V>): Promise<V | undefined> => {
      promise.catch(() => undefined)
      return Promise.race([promise, this.closed.then(() => undefined)])
    }
    if (signal.aborted) throw signal.reason
    if (this.finished) return done
    try {
      if (this.messages === undefined) {
        const connection = await untilClosed(this.runtime.connection())
        if (signal.aborted) throw signal.reason
        if (this.finished) return done
        const opening = connection!
          .requestMany(this.options.subject, this.options.data ?? new Uint8Array(0), {
            maxWait: this.timeoutMs,
            strategy: 'count',
            maxMessages: this.options.maxResponses,
            ...(this.options.headers === undefined ? {} : { headers: this.options.headers }),
            ...(this.options.stallMs === undefined ? {} : { stall: this.options.stallMs }),
          })
          .then((queue) => {
            // Also stops a request that opened after an abort or return() raced the open.
            this.queue = queue as QueuedMessages
            if (this.finished) this.queue.stop()
            return this.queue
          })
        const queue = await untilClosed(opening)
        if (signal.aborted) throw signal.reason
        if (this.finished) return done
        this.messages = queue![Symbol.asyncIterator]()
      }
      const next = await untilClosed(this.messages.next())
      if (signal.aborted) throw signal.reason
      if (this.finished) return done
      if (next!.done) {
        this.finish(false)
        await this.closed
        return done
      }
      const message = next!.value
      let value = decodePayload(this.options, message)
      if (isPromiseLike(value)) value = (await untilClosed(Promise.resolve(value))) as T
      // Also covers a synchronous decode that aborts or calls return() re-entrantly.
      if (signal.aborted) throw signal.reason
      if (this.finished) return done
      this.responses += 1
      if (this.options.until?.(value, message) || this.responses >= this.options.maxResponses) {
        this.finish(false)
      }
      return { done: false, value }
    } catch (error) {
      this.finish(true)
      throw error
    }
  }

  private finish(failed: boolean): void {
    if (this.finished) return
    this.finished = true
    this.options.signal?.removeEventListener('abort', this.abort)
    // stop() resolves the nats.js iterator, which cancels its mux entry and timers.
    this.queue?.stop()
    const attributes = Object.freeze({
      operation: 'request-many',
      outcome: failed ? 'failure' : 'success',
      source: 'core',
    })
    this.telemetry.counter('natsail.core.request.responses', this.responses, attributes)
    this.telemetry.duration('natsail.core.request.duration', this.startedAt, attributes)
    this.closedState.resolve()
  }
}

/**
 * Sends one scatter-gather request over the runtime's shared connection and yields decoded
 * responses. The returned iterable is single-use: a second iteration throws
 * `NatsRequestManyReuseError` instead of sending another request.
 */
export function requestMany<T>(
  runtime: NatsRuntime,
  options: CoreRequestManyOptions<T>
): AsyncIterable<T> {
  const timeoutMs = validateRequestSubjectAndTimeout(options)
  if (!Number.isSafeInteger(options.maxResponses) || options.maxResponses < 1) {
    throw new RangeError('NATS requestMany maxResponses must be a positive integer')
  }
  if (
    options.stallMs !== undefined &&
    (!Number.isSafeInteger(options.stallMs) || options.stallMs <= 0 || options.stallMs >= timeoutMs)
  ) {
    throw new RangeError('NATS requestMany stallMs must be a positive integer less than timeoutMs')
  }
  if (options.until !== undefined && typeof options.until !== 'function') {
    throw new TypeError('NATS requestMany until must be a function')
  }
  validatePayloadDecoder(options, 'NATS request')

  let iterated = false
  return {
    [Symbol.asyncIterator]() {
      if (iterated) throw new NatsRequestManyReuseError()
      iterated = true
      return new RequestManyIterator(runtime, options, timeoutMs)
    },
  }
}

export function createNatsRuntime(options: NatsRuntimeOptions): NatsRuntime {
  positiveSafeInteger(options.maxBufferedEvents, 'maxBufferedEvents')
  if (
    options.shutdownTimeoutMs !== undefined &&
    (!Number.isSafeInteger(options.shutdownTimeoutMs) ||
      options.shutdownTimeoutMs < 0 ||
      options.shutdownTimeoutMs > 2_147_483_647)
  ) {
    throw new RangeError(
      'NATS runtime shutdownTimeoutMs must be an integer between 0 and 2147483647'
    )
  }
  for (const [name, value] of Object.entries(options.limits ?? {})) {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new RangeError(`NATS runtime limit ${name} must be a non-negative integer`)
    }
  }

  const { maxAttempts, delayMs } = options.initialConnectRetry ?? {}
  if (maxAttempts !== undefined && (!Number.isSafeInteger(maxAttempts) || maxAttempts <= 0)) {
    throw new RangeError('NATS runtime initialConnectRetry maxAttempts must be a positive integer')
  }
  if (
    delayMs !== undefined &&
    typeof delayMs !== 'function' &&
    (!Number.isSafeInteger(delayMs) || delayMs < 0)
  ) {
    throw new RangeError('NATS runtime initialConnectRetry delayMs must be a non-negative integer')
  }

  const recovery = options.connectionRecovery?.onPermanentClose
  if (recovery !== undefined && recovery !== 'restart' && recovery !== 'wait') {
    throw new TypeError('NATS runtime onPermanentClose must be restart or wait')
  }

  return new DefaultNatsRuntime(options)
}
