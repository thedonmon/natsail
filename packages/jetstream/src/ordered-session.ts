import {
  DeliverPolicy,
  jetstream,
  jetstreamManager,
  JetStreamApiError,
  type Consumer,
  type ConsumerInfo,
  type ConsumerMessages,
  type ConsumerNotification,
  type JsMsg,
  type OrderedConsumerOptions,
} from '@nats-io/jetstream'

import {
  createMemoryCheckpointStore,
  type CheckpointStore,
  type StreamCheckpoint,
} from '@natsail/checkpoints'
import {
  createNatsailBatcher,
  NatsailBatchCancelledError,
  createNatsailWorkController,
  defineNatsailBatchPolicy,
  natsailDefaultScheduler,
  NATS_RUNTIME_ADAPTER,
  type NatsailBatchPolicy,
  type NatsailBatcher,
  type NatsailScheduler,
  type NatsPayloadCodec,
  type NatsailTelemetryAttributes,
  type NatsailTelemetryReporter,
  type NatsailWorkBudget,
  type NatsailWorkController,
  type NatsRuntime,
  type NatsRuntimeDiagnostic,
  type NatsHandlerContext,
  type RuntimeResourceAllocation,
  type SubscriptionLease,
} from '@natsail/core'
import {
  JetStreamResumeError,
  type JetStreamResumeErrorCode,
  type JetStreamResumeErrorDetails,
} from './resume-error.js'
import { applicationDeliveryFailures, terminalRecoveryError } from './terminal-errors.js'

export { JetStreamResumeError, type JetStreamResumeErrorCode, type JetStreamResumeErrorDetails }
export { terminalRecoveryError }
import {
  defineSession,
  type ResumableSubscriptionLease,
  type SessionDefinition,
  type SessionReducer,
  type SessionSourceStart,
} from '@natsail/session'
import {
  brokeredJetStreamTransport,
  isBrokerRestart,
  validateBrokeredJetStreamTransport,
  type BrokeredJetStreamTransport,
  type BrokeredLeaseTransport,
} from './brokered-session.js'
import {
  acknowledgeProcessorMessage,
  startProcessorHeartbeat,
  validateProgressInterval,
  validateAcknowledgementPolicy,
  validateProcessorDisposition,
  type JetStreamProcessorDisposition,
  type JetStreamAcknowledgementPolicy,
} from './processor-policy.js'

import {
  createJetStreamProcessorControllerForRecovery,
  inspectJetStreamProcessorConsumerState,
  jetStreamResetCoordinator,
  recoveryBoundary,
  validateJetStreamProcessorAdminOptions,
  JetStreamProcessorConfigurationError,
  JetStreamProcessorReconciliationError,
  type JetStreamProcessorAdminOptions,
  type JetStreamProcessorConsumerStateInspection,
  type JetStreamProcessorReconciliationInspection,
  type JetStreamProcessorReconciliationResult,
  type JetStreamProcessorResetTarget,
  type JetStreamProcessorStart,
} from './processor-admin.js'

/** `last-per-subject` replays only the newest message on each matching subject. */
export type JetStreamStart = JetStreamProcessorStart | 'last-per-subject'

type MsgHdrs = NonNullable<JsMsg['headers']>

export interface StreamCursor {
  stream: string
  epoch?: string
  sequence: number
}

export interface JetStreamDelivery<T> {
  value: T
  subject: string
  cursor: StreamCursor
  /** True when this sequence was already application-committed. */
  duplicate: boolean
  redelivered: boolean
  /** Messages still pending for this consumer after the server sent this delivery. */
  consumerPending: number
  /** Distinguishes the consumer's captured initial backlog from later live traffic. */
  replay: 'initial' | 'live'
  /** Message headers, absent when the message has none. */
  headers?: MsgHdrs
}

export interface JetStreamCatchUp {
  readonly cursor?: StreamCursor
  readonly delivered: number
}

export type JetStreamLeasePhase =
  | 'connecting'
  | 'replaying'
  | 'live'
  | 'reconnecting'
  | 'closed'
  | 'error'

export interface JetStreamLeaseInspection {
  readonly phase: JetStreamLeasePhase
  readonly initialPending: number
  readonly initialDelivered: number
  readonly remaining: number
  readonly restarts: number
  readonly cursor?: StreamCursor
  readonly error?: unknown
}

/** Ordered-consumer lease with an explicit initial replay completion signal. */
export interface JetStreamLease<_T = unknown> extends SubscriptionLease {
  readonly caughtUp: Promise<JetStreamCatchUp>
  inspect(): JetStreamLeaseInspection
  /** Notifies on phase and restart changes. Replay progress is read with `inspect()`. */
  subscribe(listener: () => void): () => void
}

export class JetStreamCatchUpCancelledError extends Error {
  readonly name = 'JetStreamCatchUpCancelledError'

  constructor() {
    super('JetStream catch-up was cancelled before the initial backlog was consumed')
  }
}

export type JetStreamDuplicateDeliveryPolicy = 'deliver' | 'drop' | 'error'

/**
 * Action for a payload the codec or decoder rejects. `error` (the default) ends the lease with
 * `JetStreamDecodeError`. `skip` leaves the message out, reports a `decode-skipped` runtime
 * diagnostic, and carries on.
 */
export type JetStreamDecodeFailurePolicy = 'error' | 'skip'

export interface JetStreamSubscriptionBaseOptions {
  stream: string
  filter: string | readonly string[]
  start: JetStreamStart
  signal?: AbortSignal
  /** Server cleanup delay for an abandoned ordered consumer. Defaults to 5 minutes. */
  inactiveThresholdMs?: number
  /** Action for a sequence at or behind the committed cursor. Defaults to `drop`. */
  duplicateDeliveryPolicy?: JetStreamDuplicateDeliveryPolicy
  /** Action for a payload the codec rejects. Defaults to `error`. */
  decodeFailurePolicy?: JetStreamDecodeFailurePolicy
  /** Resumes from and advances a durable application checkpoint. */
  resume?: JetStreamResumeOptions
}

export type JetStreamBufferOptions =
  | {
      /** Maximum messages held by the nats.js pull loop. Defaults to 32. */
      maxBufferedMessages?: number
      maxBufferedBytes?: never
    }
  | {
      maxBufferedMessages?: never
      /** Maximum bytes held by the nats.js pull loop. Replaces the message-count limit. */
      maxBufferedBytes: number
    }

type JetStreamDecoding<T> =
  | { codec: NatsPayloadCodec<T>; decode?: never }
  | { codec?: never; decode: (message: JsMsg) => T }

export type JetStreamSubscriptionOptions<T> = JetStreamSubscriptionBaseOptions &
  JetStreamBufferOptions &
  JetStreamDecoding<T>

export interface JetStreamRecoveryContext {
  readonly attempt: number
  readonly maxAttempts: number
  readonly error: unknown
}

export interface JetStreamSessionRecoveryOptions {
  /** Stable identity for custom retry functions in a validated session contract. */
  scope?: string
  /** Total source attempts, including the first. Defaults to unlimited. */
  maxAttempts?: number
  /** Delay before each replacement consumer. Defaults to 1,000 ms. */
  delayMs?: number | ((context: JetStreamRecoveryContext) => number)
  /** Returns false for terminal application or infrastructure errors. */
  shouldRetry?: (context: JetStreamRecoveryContext) => boolean
}

export type JetStreamSessionSourceOptions<T> = JetStreamSubscriptionOptions<T> & {
  /** Reopens a failed ordered consumer after its last accepted in-memory cursor. */
  recovery?: JetStreamSessionRecoveryOptions
}

/** Reducers rebuild state from replay; persisted cursors require a future paired state store. */
export type ReducingJetStreamSessionOptions<T> = JetStreamSubscriptionOptions<T> & {
  readonly resume?: never
  readonly transport?: never
  recovery?: JetStreamSessionRecoveryOptions
  /**
   * Bounds each batch the reducer folds. Defaults to 256 deliveries or 16ms, whichever comes
   * first; `{ maxItems: 1 }` publishes every live delivery on its own.
   */
  batchPolicy?: NatsailBatchPolicy<JetStreamDelivery<T>>
  /** Timer and monotonic clock for state batching when the default host scheduler is unsuitable. */
  scheduler?: NatsailScheduler
  /** Cooperative serial reducer time slice. */
  workBudget?: NatsailWorkBudget
  /**
   * Publishes replay progress at most once per this many milliseconds while state is being
   * built: a snapshot that changes only `replay.delivered` and `replay.remaining` and keeps the
   * last published `data` and `phase` by reference, so a selector on `data` does not re-render.
   * Off by default: the session publishes nothing between its first snapshot and catch-up.
   */
  replayProgressMs?: number
}

/** Reads a broker-created push consumer instead of opening an ordered consumer. */
export interface BrokeredJetStreamSubscriptionOptions<T, Side = never> {
  transport: BrokeredJetStreamTransport<Side>
  codec: NatsPayloadCodec<T>
  signal?: AbortSignal
  /**
   * Action for a payload the codec rejects, or a side message whose `read` throws. Defaults to
   * `error`.
   */
  decodeFailurePolicy?: JetStreamDecodeFailurePolicy
  /** The broker chooses the stream, filter, and start; it starts after the session's cursor. */
  readonly stream?: never
  readonly filter?: never
  readonly start?: never
  readonly decode?: never
  readonly resume?: never
}

export interface BrokeredJetStreamSessionSourceOptions<
  T,
  Side = never,
> extends BrokeredJetStreamSubscriptionOptions<T, Side> {
  /** Reopens a consumer after the last delivered sequence. Defaults to unlimited attempts. */
  recovery?: JetStreamSessionRecoveryOptions
  /**
   * Receives the transport's side values in arrival order with deliveries: the next delivery waits
   * until it settles. A rejection ends the lease, as a rejected `accept` does.
   */
  side?: (value: Side) => void | Promise<void>
}

export type BrokeredReducingJetStreamSessionOptions<T, Side = never> = Omit<
  BrokeredJetStreamSessionSourceOptions<T, Side>,
  'side'
> &
  Pick<
    ReducingJetStreamSessionOptions<T>,
    'batchPolicy' | 'scheduler' | 'workBudget' | 'replayProgressMs'
  >

/**
 * `replaying` builds state from the start and shows the initial state meanwhile. `resuming` shows
 * a kept state while the session catches up after its cursor. `reconnecting` shows the last live
 * state while the session recovers or rebuilds.
 */
export type JetStreamStatePhase = 'replaying' | 'resuming' | 'live' | 'reconnecting'

export interface JetStreamStateSnapshot<State> {
  readonly phase: JetStreamStatePhase
  readonly data: State
  readonly cursor?: StreamCursor
  /** Number of package-owned consumer recovery attempts in this source lease. */
  readonly restarts: number
  readonly replay: {
    readonly delivered: number
    /** 0 once live; while state is built, set only on the progress snapshots of `replayProgressMs`. */
    readonly remaining?: number
  }
}

export interface JetStreamResumeOptions {
  key: string
  store: CheckpointStore
  /** Decoder or domain version appended to the normalized filter checkpoint identity. */
  scope?: string
  /** Action when stream retention removed unprocessed sequences. Defaults to `error`. */
  retentionGapPolicy?: 'error' | 'continue'
  /**
   * Saves the checkpoint once per window instead of after every delivery.
   * A restart can redeliver the deliveries handled since the last save.
   */
  coalesce?: JetStreamCheckpointCoalescing
}

/** At least one bound must be supplied. */
export interface JetStreamCheckpointCoalescing {
  /** Saves after this many handled deliveries. */
  readonly maxItems?: number
  /** Saves this long after the first unsaved delivery. */
  readonly maxWaitMs?: number
  /** Timer host for `maxWaitMs`. Defaults to the host scheduler. */
  readonly scheduler?: NatsailScheduler
}

export class JetStreamDuplicateError extends Error {
  readonly name = 'JetStreamDuplicateError'

  constructor(
    readonly sequence: number,
    readonly committedSequence: number
  ) {
    super(
      `JetStream sequence ${sequence} is not newer than committed sequence ${committedSequence}`
    )
  }
}

/** A payload the codec or decoder rejected; `cause` is the original error. */
export class JetStreamDecodeError extends Error {
  readonly name = 'JetStreamDecodeError'

  constructor(
    readonly subject: string,
    readonly cursor: StreamCursor,
    cause: unknown,
    readonly deliveryAttempt?: number
  ) {
    super(
      `JetStream payload decode failed for stream ${cursor.stream} sequence ${cursor.sequence} ` +
        `on subject ${subject} (${cause instanceof Error ? cause.name : typeof cause})`,
      { cause }
    )
  }
}

/** @internal A message from the consumer behind one subscription attempt. */
export interface JetStreamFeedMessage {
  readonly subject: string
  readonly data: Uint8Array
  readonly headers?: MsgHdrs | undefined
  readonly redelivered: boolean
  readonly info: {
    readonly stream: string
    readonly streamSequence: number
    /** Messages still pending for the consumer after this one. */
    readonly pending: number
  }
}

/** @internal The opened consumer of one subscription attempt. */
export interface JetStreamFeed {
  /** Messages the consumer held when it opened; they form the initial replay. */
  readonly pending: number
  /** The stream the consumer reads, when known before its first delivery. */
  readonly stream: string | undefined
  readonly messages: AsyncIterable<JetStreamFeedMessage>
  /** Stops delivery, which ends iteration. */
  close(): Promise<void>
  /** Resolves after iteration ends, with the failure that ended it, if any. */
  closed(): Promise<unknown>
  /** Releases the consumer once iteration has ended. Never rejects. */
  release(): Promise<void>
  /**
   * Runs what arrived before the consumer opened, such as a broker's side messages sent before it
   * replied, before the attempt reports ready or caught up. Rejects to fail the attempt.
   */
  prepare?(): Promise<void>
}

/** @internal Receives one side value in arrival order with deliveries; `fail` ends the attempt. */
export type JetStreamSideSink = (
  value: unknown,
  fail: (error: unknown) => void
) => void | Promise<void>

/** @internal How a subscription attempt reaches its consumer: an ordered pull consumer or a broker. */
export interface JetStreamTransport {
  /**
   * Prepares a read of the stream identity that checkpoints check, before the checkpoint loads.
   * Resolves undefined when the client cannot read stream info.
   */
  streamReader(): Promise<
    (() => Promise<{ readonly created: string; readonly firstSequence: number }>) | undefined
  >
  /**
   * Opens a consumer after `start`. `signal` aborts when the attempt closes first. A transport
   * with side values hands each one to `side` when the feed reaches it.
   */
  open(start: JetStreamStart, signal: AbortSignal, side?: JetStreamSideSink): Promise<JetStreamFeed>
  /** Releases what the lease holds once it has ended. */
  end?(reason: 'suspend' | 'close'): Promise<void>
  /** The broker session handle a kept checkpoint carries. */
  handle?(): unknown
}

export type JetStreamHandler<T> = (delivery: JetStreamDelivery<T>) => void | Promise<void>

export interface JetStreamProcessingDelivery<T> {
  value: T
  subject: string
  cursor: StreamCursor
  redelivered: boolean
  deliveryAttempt: number
  /** Message headers, absent when the message has none. */
  headers?: MsgHdrs
}

export interface JetStreamProcessorDecodeFailure {
  error: unknown
  subject: string
  cursor: StreamCursor
  deliveryAttempt: number
  /** The undecoded payload. */
  data: Uint8Array
  headers?: MsgHdrs
}

export interface JetStreamProcessorBaseOptions extends JetStreamProcessorAdminOptions {
  signal?: AbortSignal
  /** Defaults to fire-and-forget acknowledgement after successful handling. */
  acknowledgement?: JetStreamAcknowledgementPolicy
  /** Sends in-progress acknowledgements during a handler; defaults the pull buffer to one message. */
  progressIntervalMs?: number
  /** Reopens the named consumer after infrastructure failures. */
  recovery?: JetStreamProcessorRecoveryOptions
  /** Decides what happens to an undecodable payload. Unset stops the processor. */
  onDecodeFailure?: (
    failure: JetStreamProcessorDecodeFailure
  ) => JetStreamProcessorDisposition | Promise<JetStreamProcessorDisposition>
}

export type JetStreamProcessorOptions<T> = JetStreamProcessorBaseOptions &
  JetStreamBufferOptions &
  JetStreamDecoding<T>
export type JetStreamProcessorHandler<T> = (
  delivery: JetStreamProcessingDelivery<T>,
  context: NatsHandlerContext
) => void | JetStreamProcessorDisposition | Promise<void | JetStreamProcessorDisposition>

export type JetStreamProcessorPhase = 'connecting' | 'live' | 'reconnecting' | 'closed' | 'error'

export interface JetStreamProcessorInspection {
  readonly phase: JetStreamProcessorPhase
  readonly restarts: number
  readonly stream: string
  readonly consumer: JetStreamProcessorReconciliationInspection['consumer']
  readonly pendingAcknowledgements: number
  readonly pendingMessages: number
  readonly delivered: JetStreamProcessorConsumerStateInspection['delivered']
  readonly acknowledged: JetStreamProcessorConsumerStateInspection['acknowledged']
  readonly redeliveries: number
  readonly paused: boolean
  readonly desired: JetStreamProcessorReconciliationInspection['desired']
  readonly active?: JetStreamProcessorReconciliationInspection['active']
  readonly lastReconciliation?: JetStreamProcessorReconciliationResult
  readonly handlerFailure?: unknown
  readonly error?: unknown
}

export interface JetStreamProcessorLease extends SubscriptionLease {
  inspect(): JetStreamProcessorInspection
  subscribe(listener: () => void): () => void
}

export interface JetStreamProcessorRecoveryOptions {
  /** Total processor attempts, including the first. Defaults to unlimited. */
  maxAttempts?: number
  /** Delay before each replacement processor. Defaults to 1,000 ms. */
  delayMs?: number | ((context: JetStreamRecoveryContext) => number)
  /** Returns false to stop retrying an infrastructure error. */
  shouldRetry?: (context: JetStreamRecoveryContext) => boolean
}

type Deferred<T> = {
  promise: Promise<T>
  resolve: (value: T | PromiseLike<T>) => void
  reject: (reason?: unknown) => void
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

function validateJetStreamDecoder<T>(
  options: { codec?: NatsPayloadCodec<T>; decode?: (message: JsMsg) => T },
  operation: string
): void {
  const hasCodec = options.codec !== undefined
  const hasDecoder = options.decode !== undefined
  if (hasCodec === hasDecoder) {
    throw new TypeError(`${operation} requires exactly one codec or decode function`)
  }
}

function decodeJetStreamPayload<T>(
  options: { codec?: NatsPayloadCodec<T>; decode?: (message: JsMsg) => T },
  message: JetStreamFeedMessage
): T {
  // Only ordered transports accept `decode`, and they deliver a JsMsg.
  return options.codec ? options.codec.decode(message.data) : options.decode!(message as JsMsg)
}

function orderedOptions<T>(
  options: JetStreamSubscriptionOptions<T>,
  start: JetStreamStart = options.start
): Partial<OrderedConsumerOptions> {
  const base: Partial<OrderedConsumerOptions> = {
    filter_subjects: typeof options.filter === 'string' ? options.filter : [...options.filter],
    inactive_threshold: options.inactiveThresholdMs ?? 5 * 60_000,
  }

  if (start === 'all') {
    return { ...base, deliver_policy: DeliverPolicy.All }
  }

  if (start === 'new') {
    return { ...base, deliver_policy: DeliverPolicy.New }
  }

  if (start === 'last-per-subject') {
    return { ...base, deliver_policy: DeliverPolicy.LastPerSubject }
  }

  return {
    ...base,
    deliver_policy: DeliverPolicy.StartSequence,
    opt_start_seq: start.after + 1,
  }
}

function checkpointScope<T>(options: JetStreamSubscriptionOptions<T>): string {
  const filters = (typeof options.filter === 'string' ? [options.filter] : [...options.filter])
    .slice()
    .sort()
  const filterScope = JSON.stringify(filters)
  return options.resume?.scope ? `${filterScope}:${options.resume.scope}` : filterScope
}

type JetStreamConsumerDiagnosticOptions = Pick<
  JetStreamSubscriptionBaseOptions,
  'stream' | 'filter'
>

function consumerDiagnostic(
  notification: ConsumerNotification,
  options: JetStreamConsumerDiagnosticOptions
): NatsRuntimeDiagnostic | undefined {
  const context = {
    stream: options.stream,
    filter: typeof options.filter === 'string' ? options.filter : [...options.filter],
  }

  switch (notification.type) {
    case 'heartbeats_missed':
      return {
        source: 'jetstream',
        code: 'heartbeats-missed',
        level: 'warning',
        message: 'The ordered consumer missed heartbeats',
        details: { ...context, count: notification.count },
      }
    case 'consumer_not_found':
      return {
        source: 'jetstream',
        code: 'consumer-not-found',
        level: 'warning',
        message: 'The ordered consumer was not found',
        details: {
          ...context,
          name: notification.name,
          count: notification.count,
        },
      }
    case 'stream_not_found':
      return {
        source: 'jetstream',
        code: 'stream-not-found',
        level: 'error',
        message: 'The JetStream stream was not found',
        details: {
          ...context,
          name: notification.name,
          consumerCreateFails: notification.consumerCreateFails ?? 0,
        },
      }
    case 'consumer_deleted':
      return {
        source: 'jetstream',
        code: 'consumer-deleted',
        level: 'warning',
        message: notification.description,
        details: { ...context, statusCode: notification.code },
      }
    case 'ordered_consumer_recreated':
      return {
        source: 'jetstream',
        code: 'ordered-consumer-recreated',
        level: 'info',
        message: 'The ordered consumer was recreated',
        details: { ...context, name: notification.name },
      }
    case 'exceeded_limits':
      return {
        source: 'jetstream',
        code: 'consumer-limits-exceeded',
        level: 'warning',
        message: notification.description,
        details: { ...context, statusCode: notification.code },
      }
    case 'no_responders':
      return {
        source: 'jetstream',
        code: 'no-responders',
        level: 'warning',
        message: 'JetStream did not respond to a consumer request',
        details: { ...context, statusCode: notification.code },
      }
    case 'discard':
      return {
        source: 'jetstream',
        code: 'consumer-discard',
        level: 'warning',
        message: 'The server could not satisfy the complete pull request',
        details: {
          ...context,
          messagesLeft: notification.messagesLeft,
          bytesLeft: notification.bytesLeft,
        },
      }
    case 'reset':
      return {
        source: 'jetstream',
        code: 'consumer-reset',
        level: 'info',
        message: 'The ordered consumer was reset',
        details: { ...context, name: notification.name },
      }
    default:
      return undefined
  }
}

function markApplicationDeliveryFailure(error: unknown): never {
  if ((typeof error === 'object' && error !== null) || typeof error === 'function') {
    applicationDeliveryFailures.add(error as object)
    throw error
  }
  const wrapped = new Error(`JetStream delivery handler failed: ${String(error)}`)
  applicationDeliveryFailures.add(wrapped)
  throw wrapped
}

function combineOperationFailures(primary: unknown, cleanup: unknown): unknown {
  return primary === undefined
    ? cleanup
    : new AggregateError([primary, cleanup], 'JetStream operation and cleanup both failed')
}

type TelemetryOutcome = 'success' | 'failure'

const outcomes = <A>(build: (outcome: TelemetryOutcome) => A) => ({
  success: build('success'),
  failure: build('failure'),
})
// Indexed by `redelivered ? 1 : 0`.
const byRedelivery = (attributes: NatsailTelemetryAttributes) =>
  [
    Object.freeze({ ...attributes, redelivered: false }),
    Object.freeze({ ...attributes, redelivered: true }),
  ] as const
const withOutcome = (attributes: NatsailTelemetryAttributes) =>
  outcomes((outcome) => Object.freeze({ ...attributes, outcome }))
const withOutcomeAndRedelivery = (attributes: NatsailTelemetryAttributes) =>
  outcomes((outcome) => byRedelivery({ ...attributes, outcome }))

const jetStreamAttributes = Object.freeze({ source: 'jetstream' })
const orderedDeliveryAttributes = {
  initial: byRedelivery({ delivery: 'initial', source: 'jetstream' }),
  live: byRedelivery({ delivery: 'live', source: 'jetstream' }),
}
const orderedHandlerAttributes = {
  initial: withOutcome({ delivery: 'initial', operation: 'ordered-handler', source: 'jetstream' }),
  live: withOutcome({ delivery: 'live', operation: 'ordered-handler', source: 'jetstream' }),
}
const checkpointAttributes = {
  load: withOutcome({ operation: 'load', source: 'jetstream' }),
  save: withOutcome({ operation: 'save', source: 'jetstream' }),
}
const processorDeliveryAttributes = byRedelivery(jetStreamAttributes)
const processorHandlerAttributes = withOutcomeAndRedelivery({
  operation: 'processor-handler',
  source: 'jetstream',
})
const acknowledgementAttributes = {
  ack: withOutcomeAndRedelivery({ operation: 'ack', source: 'jetstream' }),
  nak: withOutcomeAndRedelivery({ operation: 'nak', source: 'jetstream' }),
  term: withOutcomeAndRedelivery({ operation: 'term', source: 'jetstream' }),
}
// The replay.remaining gauge is sampled on phase changes and every 100th replayed delivery.
const replayGaugeInterval = 100

async function measureCheckpoint<T>(
  telemetry: NatsailTelemetryReporter,
  operation: 'load' | 'save',
  run: () => Promise<T>
): Promise<T> {
  const startedAt = telemetry.enabled ? telemetry.now() : 0
  try {
    const result = await run()
    telemetry.duration(
      'natsail.checkpoint.operation.duration',
      startedAt,
      checkpointAttributes[operation].success
    )
    return result
  } catch (error) {
    telemetry.duration(
      'natsail.checkpoint.operation.duration',
      startedAt,
      checkpointAttributes[operation].failure
    )
    throw error
  }
}

function reportConsumerBufferSignal(
  telemetry: NatsailTelemetryReporter,
  notification: ConsumerNotification
): void {
  if (notification.type !== 'discard' && notification.type !== 'exceeded_limits') return
  telemetry.counter('natsail.buffer.signals', 1, {
    source: 'jetstream',
    signal: notification.type === 'discard' ? 'discard' : 'limits-exceeded',
  })
}

/** A throwing listener is reported and never stops a lease from settling. */
function notifyListeners(
  runtime: NatsRuntime,
  listeners: Iterable<() => void>,
  details: Readonly<Record<string, unknown>>
): void {
  for (const listener of listeners) {
    try {
      listener()
    } catch (error) {
      runtime[NATS_RUNTIME_ADAPTER].reportDiagnostic({
        source: 'jetstream',
        code: 'listener-failed',
        level: 'error',
        message: 'A JetStream lease listener threw',
        ...(error instanceof Error ? { error } : {}),
        details,
      })
    }
  }
}

async function closeUnstartedMessages(messages: ConsumerMessages): Promise<void> {
  const closed = messages.close()
  // PullConsumerMessagesImpl resolves closed() only once iterate() drains or breaks.
  for await (const _ of messages) break
  await closed.catch(() => undefined)
}

async function observeConsumerStatus(
  runtime: NatsRuntime,
  messages: ConsumerMessages,
  options: JetStreamConsumerDiagnosticOptions & { readonly consumer?: { readonly name: string } },
  onConsumerDeleted?: () => Promise<void>,
  onNotification?: (notification: ConsumerNotification) => void
): Promise<void> {
  const adapter = runtime[NATS_RUNTIME_ADAPTER]
  try {
    for await (const notification of messages.status()) {
      reportConsumerBufferSignal(adapter.telemetry, notification)
      const diagnostic = consumerDiagnostic(notification, options)
      if (diagnostic) adapter.reportDiagnostic(diagnostic)
      onNotification?.(notification)
      if (notification.type === 'consumer_deleted' && onConsumerDeleted) {
        await onConsumerDeleted()
        return
      }
    }
  } catch (error) {
    adapter.reportDiagnostic({
      source: 'jetstream',
      code: 'consumer-status-stream-failed',
      level: 'error',
      message: `The ${options.consumer ? 'named' : 'ordered'}-consumer status stream failed`,
      ...(error instanceof Error ? { error } : {}),
      details: {
        stream: options.stream,
        ...(options.consumer ? { consumer: options.consumer.name } : {}),
      },
    })
  }
}

/**
 * Saves handled checkpoints in order. Without coalescing, every record waits
 * for its save. With coalescing, only the newest pending checkpoint is saved
 * when a bound is reached, on catch-up, and when the subscription stops.
 */
class CheckpointWriter {
  private pending: StreamCheckpoint | undefined
  private unsaved = 0
  private timer: { cancel(): void } | undefined
  private saving = Promise.resolve()
  private failure: { error: unknown } | undefined

  constructor(
    private readonly telemetry: NatsailTelemetryReporter,
    private readonly resume: JetStreamResumeOptions,
    private readonly onTimedFailure: () => void
  ) {}

  async record(checkpoint: StreamCheckpoint): Promise<void> {
    this.throwFailure()
    const coalesce = this.resume.coalesce
    this.pending = checkpoint
    this.unsaved += 1
    if (!coalesce || (coalesce.maxItems !== undefined && this.unsaved >= coalesce.maxItems)) {
      await this.flush()
      return
    }
    if (coalesce.maxWaitMs !== undefined && !this.timer) {
      const scheduler = coalesce.scheduler ?? natsailDefaultScheduler
      this.timer = scheduler.schedule(() => {
        this.timer = undefined
        void this.flush().catch(() => this.onTimedFailure())
      }, coalesce.maxWaitMs)
    }
  }

  /** Saves the pending checkpoint, then rejects if any earlier save failed. */
  async flush(): Promise<void> {
    this.timer?.cancel()
    this.timer = undefined
    const checkpoint = this.pending
    this.pending = undefined
    this.unsaved = 0
    if (checkpoint) {
      this.saving = this.saving.then(async () => {
        if (this.failure) return
        try {
          await measureCheckpoint(this.telemetry, 'save', () =>
            this.resume.store.save(this.resume.key, checkpoint)
          )
        } catch (error) {
          this.failure = { error }
        }
      })
    }
    await this.saving
    this.throwFailure()
  }

  private throwFailure(): void {
    if (this.failure) markApplicationDeliveryFailure(this.failure.error)
  }
}

interface JetStreamBatchHandlerControl {
  flush(): Promise<void>
  backpressure(): Promise<void> | undefined
  pendingItems(): number
  barrier(commit: Promise<void>): void
  settled(): Promise<void>
  cancel(): void
}

/** Opens one ordered pull consumer per attempt and deletes it when the attempt ends. */
function orderedTransport<T>(
  runtime: NatsRuntime,
  options: JetStreamSubscriptionOptions<T>,
  /** Fails the attempt once the server confirms its consumer is gone, instead of waiting for heartbeats. */
  recovered: boolean
): JetStreamTransport {
  return {
    async streamReader() {
      const manager = await jetstreamManager(await runtime.connection())
      return async () => {
        const info = await manager.streams.info(options.stream)
        return { created: info.created, firstSequence: info.state.first_seq }
      }
    },
    async open(start) {
      const client = jetstream(await runtime.connection())
      const consumer = await client.consumers.get(options.stream, orderedOptions(options, start))
      try {
        const { num_pending: pending } = await consumer.info()
        const consumeOptions =
          options.maxBufferedBytes === undefined
            ? { max_messages: options.maxBufferedMessages ?? 32 }
            : { max_bytes: options.maxBufferedBytes }
        // Like processors, recovering leases detect a stalled pull within seconds.
        const messages = await consumer.consume(
          recovered ? { ...consumeOptions, idle_heartbeat: 5_000 } : consumeOptions
        )
        return new OrderedFeed(runtime, options, consumer, messages, pending, recovered)
      } catch (error) {
        await consumer.delete().catch(() => undefined)
        throw error
      }
    },
  }
}

class OrderedFeed implements JetStreamFeed {
  readonly messages: AsyncIterable<JsMsg>
  readonly stream: string
  private iterated = false
  private closeRequested = false
  private statusFailure?: Error
  private consumerResets = 0
  private confirmingLoss = false

  constructor(
    runtime: NatsRuntime,
    private readonly options: JetStreamConsumerDiagnosticOptions,
    private readonly consumer: Consumer,
    private readonly consumerMessages: ConsumerMessages,
    readonly pending: number,
    recovered: boolean
  ) {
    this.stream = options.stream
    this.messages = {
      [Symbol.asyncIterator]: () => {
        this.iterated = true
        return consumerMessages[Symbol.asyncIterator]()
      },
    }
    void observeConsumerStatus(
      runtime,
      consumerMessages,
      options,
      undefined,
      recovered ? (notification) => this.watchConsumer(notification) : undefined
    )
  }

  async close(): Promise<void> {
    this.closeRequested = true
    await this.stop()
  }

  async closed(): Promise<unknown> {
    return (await this.consumerMessages.closed()) ?? this.statusFailure
  }

  async release(): Promise<void> {
    await this.stop().catch(() => undefined)
    await this.consumer.delete().catch(() => undefined)
  }

  private async stop(): Promise<void> {
    if (this.iterated) await this.consumerMessages.close()
    else await closeUnstartedMessages(this.consumerMessages)
  }

  private watchConsumer(notification: ConsumerNotification): void {
    if (notification.type === 'reset' || notification.type === 'ordered_consumer_recreated') {
      this.consumerResets += 1
    }
    if (
      (notification.type === 'consumer_deleted' || notification.type === 'no_responders') &&
      !this.confirmingLoss
    ) {
      this.confirmingLoss = true
      void this.confirmConsumerLoss()
        .catch(() => undefined)
        .finally(() => {
          this.confirmingLoss = false
        })
    }
  }

  /**
   * A 503 also follows leader moves and brief outages, so fail the attempt only
   * when the server confirms the consumer is gone and the client is not
   * already recreating it; a racing client reset would otherwise be orphaned.
   */
  private async confirmConsumerLoss() {
    const resets = this.consumerResets
    const { name } = await this.consumer.info(true)
    try {
      await this.consumer.info()
      return
    } catch (error) {
      const missing = (error as { name?: unknown } | null)?.name
      if (missing !== 'ConsumerNotFoundError' && missing !== 'StreamNotFoundError') return
    }
    if (this.closeRequested || resets !== this.consumerResets) return
    if ((await this.consumer.info(true)).name !== name) return
    this.statusFailure = new Error(
      `The ordered JetStream consumer on ${this.options.stream} was deleted`
    )
    await this.consumerMessages.close().catch(() => undefined)
  }
}

/**
 * A brokered client cannot read stream info, so the in-memory checkpoint that carries its
 * cursor across recovery attempts uses this fixed epoch. Its deliveries carry no epoch.
 */
const UNREAD_STREAM_EPOCH = 'unread'

class JetStreamSubscription<T> implements JetStreamLease<T> {
  readonly ready: Promise<void>
  readonly closed: Promise<void>
  readonly caughtUp: Promise<JetStreamCatchUp>

  private readonly readyState = deferred<void>()
  private readonly closedState = deferred<void>()
  private readonly caughtUpState = deferred<JetStreamCatchUp>()
  private readonly listeners = new Set<() => void>()
  private readonly opening = new AbortController()
  private feed?: JetStreamFeed
  private closeRequested = false
  private readySettled = false
  private caughtUpSettled = false
  private phase: JetStreamLeasePhase = 'connecting'
  private initialPending = 0
  private initialDelivered = 0
  private remaining = 0
  private reportedRemaining: number | undefined
  private cursor?: StreamCursor
  private error?: unknown
  private readonly telemetry: NatsailTelemetryReporter
  private readonly replayStartedAt: number
  private batchSettlement = Promise.resolve()

  constructor(
    private readonly runtime: NatsRuntime,
    private readonly options: JetStreamSubscriptionOptions<T>,
    private readonly handler: JetStreamHandler<T>,
    private readonly transport: JetStreamTransport,
    private readonly batchControl?: JetStreamBatchHandlerControl,
    /** Maps the attempt's failure before it rejects `ready`, `caughtUp`, and `closed`. */
    private readonly transformError?: (error: unknown) => unknown
  ) {
    this.telemetry = runtime[NATS_RUNTIME_ADAPTER].telemetry
    this.replayStartedAt = this.telemetry.enabled ? this.telemetry.now() : 0
    this.ready = this.readyState.promise
    this.closed = this.closedState.promise
    this.caughtUp = this.caughtUpState.promise
    void this.closed.catch(() => undefined)
    void this.caughtUp.catch(() => undefined)
    void this.start()
  }

  inspect(): JetStreamLeaseInspection {
    return {
      phase: this.phase,
      initialPending: this.initialPending,
      initialDelivered: this.initialDelivered,
      remaining: this.remaining,
      restarts: 0,
      ...(this.cursor === undefined ? {} : { cursor: this.cursor }),
      ...(this.error === undefined ? {} : { error: this.error }),
    }
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  async close(): Promise<void> {
    if (!this.closeRequested) {
      this.closeRequested = true
      this.opening.abort(new JetStreamCatchUpCancelledError())
      this.batchControl?.cancel()
      if (!this.caughtUpSettled) this.rejectCaughtUp(new JetStreamCatchUpCancelledError())
      if (this.feed) {
        await this.feed.close()
      }
      await this.batchControl?.settled()
      await this.batchSettlement
    }

    return this.closed
  }

  private async start(): Promise<void> {
    let abort: (() => void) | undefined
    let checkpoints: CheckpointWriter | undefined
    let failure: { error: unknown } | undefined

    try {
      let checkpoint: StreamCheckpoint | undefined
      let streamEpoch: string | undefined
      let checkpointEpoch: string | undefined
      let streamScope: string | undefined
      if (this.options.resume) {
        const readStream = await this.transport.streamReader()
        const [storedCheckpoint, stream] = await Promise.all([
          measureCheckpoint(this.telemetry, 'load', () =>
            this.options.resume!.store.load(this.options.resume!.key)
          ),
          readStream?.(),
        ])
        checkpoint = storedCheckpoint
        streamEpoch = stream?.created
        checkpointEpoch = streamEpoch ?? UNREAD_STREAM_EPOCH
        streamScope = checkpointScope(this.options)
        checkpoints = new CheckpointWriter(this.telemetry, this.options.resume, () => {
          void this.feed?.close().catch(() => undefined)
        })

        if (checkpoint && checkpoint.stream !== this.options.stream) {
          throw new JetStreamResumeError(
            'checkpoint-stream-mismatch',
            `Checkpoint stream ${checkpoint.stream} does not match ${this.options.stream}`,
            { checkpointSequence: checkpoint.sequence }
          )
        }
        if (checkpoint && checkpoint.epoch !== checkpointEpoch) {
          throw new JetStreamResumeError(
            'checkpoint-epoch-mismatch',
            `Checkpoint epoch does not match stream ${this.options.stream}`,
            { checkpointSequence: checkpoint.sequence }
          )
        }
        if (checkpoint?.scope !== undefined && checkpoint.scope !== streamScope) {
          throw new JetStreamResumeError(
            'checkpoint-scope-mismatch',
            `Checkpoint scope does not match stream ${this.options.stream}`,
            { checkpointSequence: checkpoint.sequence }
          )
        }
        if (
          stream &&
          checkpoint &&
          checkpoint.sequence + 1 < stream.firstSequence &&
          this.options.resume.retentionGapPolicy !== 'continue'
        ) {
          throw new JetStreamResumeError(
            'retention-gap',
            `Checkpoint ${checkpoint.sequence} is older than the first available stream sequence ${stream.firstSequence}`,
            {
              checkpointSequence: checkpoint.sequence,
              firstAvailableSequence: stream.firstSequence,
            }
          )
        }
      }

      const start = checkpoint ? { after: checkpoint.sequence } : this.options.start
      let committedSequence =
        checkpoint?.sequence ?? (typeof start === 'object' ? start.after : undefined)
      this.feed = await this.transport.open(start, this.opening.signal)
      await this.feed.prepare?.()
      // With nothing to replay, what arrived before the consumer opened is applied before catch-up.
      if (this.feed.pending === 0) await this.batchControl?.flush()

      this.initialPending = this.feed.pending
      this.remaining = this.feed.pending
      this.reportRemaining()
      this.setPhase(this.initialPending === 0 ? 'live' : 'replaying')
      const feedStream = this.feed.stream
      const startingCursor =
        committedSequence === undefined || feedStream === undefined
          ? undefined
          : {
              stream: feedStream,
              ...(streamEpoch === undefined ? {} : { epoch: streamEpoch }),
              sequence: committedSequence,
            }

      if (this.closeRequested || this.options.signal?.aborted) {
        if (!this.caughtUpSettled) this.rejectCaughtUp(new JetStreamCatchUpCancelledError())
        this.resolveReady()
        return
      }

      abort = () => {
        void this.close().catch(() => undefined)
      }
      this.options.signal?.addEventListener('abort', abort, { once: true })
      this.resolveReady()
      if (this.initialPending === 0) this.resolveCaughtUp(startingCursor)

      let assignedInitial = 0
      let pendingApplications = Promise.resolve()
      let lastApplication = Promise.resolve()
      let applicationFailure: unknown
      for await (const message of this.feed.messages) {
        const sequence = message.info.streamSequence
        const replay = assignedInitial < this.initialPending ? 'initial' : 'live'
        if (replay === 'initial') assignedInitial += 1
        this.telemetry.counter(
          'natsail.jetstream.deliveries',
          1,
          orderedDeliveryAttributes[replay][message.redelivered ? 1 : 0]
        )
        const duplicate = committedSequence !== undefined && sequence <= committedSequence
        if (duplicate && committedSequence !== undefined) {
          const policy = this.options.duplicateDeliveryPolicy ?? 'drop'
          if (policy === 'drop') {
            this.advanceInitialReplay()
            if (replay === 'initial' && assignedInitial === this.initialPending) {
              await this.batchControl?.flush()
            }
            continue
          }
          if (policy === 'error') {
            throw new JetStreamDuplicateError(sequence, committedSequence)
          }
        }

        const cursor: StreamCursor = {
          stream: message.info.stream,
          ...(streamEpoch === undefined ? {} : { epoch: streamEpoch }),
          sequence,
        }
        let value: T
        try {
          value = decodeJetStreamPayload(this.options, message)
        } catch (error) {
          const failure = new JetStreamDecodeError(message.subject, cursor, error)
          if (this.options.decodeFailurePolicy !== 'skip') markApplicationDeliveryFailure(failure)
          this.runtime[NATS_RUNTIME_ADAPTER].reportDiagnostic({
            source: 'jetstream',
            code: 'decode-skipped',
            level: 'warning',
            message: failure.message,
            error: failure,
            details: { subject: message.subject, sequence },
          })
          // Like a dropped duplicate, a skipped message still counts toward catch-up.
          this.advanceInitialReplay()
          if (replay === 'initial' && assignedInitial === this.initialPending) {
            await this.batchControl?.flush()
          }
          continue
        }
        const delivery: JetStreamDelivery<T> = {
          value,
          subject: message.subject,
          cursor,
          duplicate,
          redelivered: message.redelivered,
          consumerPending: message.info.pending,
          replay,
          ...(message.headers ? { headers: message.headers } : {}),
        }
        const handlerStartedAt = this.telemetry.enabled ? this.telemetry.now() : 0
        const handleDelivery = async () => {
          try {
            await this.handler(delivery)
          } catch (error) {
            this.telemetry.duration(
              'natsail.jetstream.handler.duration',
              handlerStartedAt,
              orderedHandlerAttributes[replay].failure
            )
            markApplicationDeliveryFailure(error)
          }
          this.telemetry.duration(
            'natsail.jetstream.handler.duration',
            handlerStartedAt,
            orderedHandlerAttributes[replay].success
          )
        }

        const commitDelivery = async (handled?: Promise<void>) => {
          await handled
          if (!duplicate && checkpoints && checkpointEpoch) {
            checkpoint = {
              stream: this.options.stream,
              epoch: checkpointEpoch,
              sequence: cursor.sequence,
              ...(streamScope === undefined ? {} : { scope: streamScope }),
            }
            await checkpoints.record(checkpoint)
          }
          // Save before the last replayed delivery resolves `caughtUp`.
          if (this.remaining === 1) await checkpoints?.flush()
          this.cursor = cursor
          this.advanceInitialReplay(cursor)
          if (!duplicate) committedSequence = cursor.sequence
        }

        if (this.batchControl) {
          const previousApplication = lastApplication
          const handled = handleDelivery()
          const application = pendingApplications.then(() => commitDelivery(handled))
          lastApplication = application
          pendingApplications = application.catch((error) => {
            applicationFailure ??= error
            void this.feed?.close().catch(() => undefined)
          })
          this.batchSettlement = pendingApplications
          if (replay === 'initial' && assignedInitial === this.initialPending) {
            await this.batchControl.flush()
            this.batchControl.barrier(application)
            await this.batchControl.backpressure()
            await application.catch(() => undefined)
            if (applicationFailure !== undefined) throw applicationFailure
          } else {
            const backpressure = this.batchControl.backpressure()
            if (backpressure) {
              const commit =
                this.batchControl.pendingItems() === 0 ? application : previousApplication
              this.batchControl.barrier(commit)
              await this.batchControl.backpressure()
              await commit.catch(() => undefined)
              if (applicationFailure !== undefined) throw applicationFailure
            }
          }
        } else {
          await handleDelivery()
          await commitDelivery()
        }
      }

      if (this.batchControl && !this.closeRequested) {
        await this.batchControl.flush()
        this.batchControl.barrier(lastApplication)
        await this.batchControl.backpressure()
        await lastApplication.catch(() => undefined)
        if (applicationFailure !== undefined) throw applicationFailure
      } else if (this.batchControl) {
        await this.batchControl.settled()
        await this.batchSettlement
      }
      await checkpoints?.flush()

      const feedFailure = await this.feed.closed()
      if (feedFailure) {
        throw feedFailure
      }
    } catch (rawError) {
      const error = this.transformError ? this.transformError(rawError) : rawError
      failure = { error }
      this.batchControl?.cancel()
      await this.batchControl?.settled()
      await this.batchSettlement
      // Keep handled progress so a recovery attempt reopens after it.
      await checkpoints?.flush().catch(() => undefined)
      this.error = error
      this.setPhase('error')
      if (!this.readySettled) {
        this.readySettled = true
        this.readyState.reject(error)
      }
      if (!this.caughtUpSettled) this.rejectCaughtUp(error)
    } finally {
      if (abort) {
        this.options.signal?.removeEventListener('abort', abort)
      }

      await this.feed?.release()
      if (failure === undefined) {
        this.setPhase('closed')
        this.closedState.resolve()
      } else {
        this.closedState.reject(failure.error)
      }
    }
  }

  private resolveReady(): void {
    if (!this.readySettled) {
      this.readySettled = true
      this.readyState.resolve()
    }
  }

  private advanceInitialReplay(cursor?: StreamCursor): void {
    if (this.remaining === 0) return
    this.initialDelivered += 1
    this.remaining -= 1
    if (this.remaining === 0 || this.initialDelivered % replayGaugeInterval === 0) {
      this.reportRemaining()
    }
    if (this.remaining === 0) {
      this.setPhase('live')
      this.resolveCaughtUp(cursor)
    }
  }

  private resolveCaughtUp(cursor?: StreamCursor): void {
    if (this.caughtUpSettled) return
    this.caughtUpSettled = true
    this.telemetry.duration('natsail.jetstream.replay.duration', this.replayStartedAt, {
      outcome: 'success',
      source: 'jetstream',
    })
    this.caughtUpState.resolve({
      ...(cursor === undefined ? {} : { cursor }),
      delivered: this.initialDelivered,
    })
  }

  private rejectCaughtUp(error: unknown): void {
    if (this.caughtUpSettled) return
    this.caughtUpSettled = true
    this.telemetry.duration('natsail.jetstream.replay.duration', this.replayStartedAt, {
      outcome: 'failure',
      source: 'jetstream',
    })
    this.caughtUpState.reject(error)
  }

  private setPhase(phase: JetStreamLeasePhase): void {
    if (this.phase === phase) return
    this.phase = phase
    if (this.reportedRemaining !== undefined) this.reportRemaining()
    this.notify()
  }

  private reportRemaining(): void {
    if (this.remaining === this.reportedRemaining) return
    this.reportedRemaining = this.remaining
    this.telemetry.gauge('natsail.jetstream.replay.remaining', this.remaining, jetStreamAttributes)
  }

  private notify(): void {
    notifyListeners(this.runtime, this.listeners, { stream: this.options.stream })
  }
}

class JetStreamProcessor<T> implements JetStreamProcessorLease, JetStreamProcessorResetTarget {
  private retryGap = false
  private readonly cancellation = new AbortController()
  private abandoned = false
  readonly ready: Promise<void>
  readonly closed: Promise<void>

  private readonly readyState = deferred<void>()
  private readonly closedState = deferred<void>()
  private consumer: Consumer | undefined
  private messages: ConsumerMessages | undefined
  private closeRequested = false
  /** Aborted by close() and abort() so a queued startup turn stops waiting. */
  private readonly stopRequested = new AbortController()
  private pulling = false
  private settled = false
  private readySettled = false
  private ownedConsumerDeleted = false
  /** When the consumer this attempt opened was created, so cleanup never deletes a replacement. */
  private consumerCreated: string | undefined
  private phase: JetStreamProcessorPhase = 'connecting'
  private error?: unknown
  private statusFailure?: Error
  private handlerFailure?: unknown
  private recoveryBoundary: number | undefined
  /** A reset's request to stop pulling: `paused` once nothing is in flight, `gate` to resume. */
  private pauseState:
    | { readonly paused: Deferred<boolean>; readonly gate: Deferred<void> }
    | undefined
  private consumerState: JetStreamProcessorConsumerStateInspection = {
    pendingAcknowledgements: 0,
    pendingMessages: 0,
    delivered: { consumer: 0, stream: 0 },
    acknowledged: { consumer: 0, stream: 0 },
    redeliveries: 0,
    paused: false,
  }
  private readonly listeners = new Set<() => void>()
  private readonly telemetry: NatsailTelemetryReporter
  private readonly controller: ReturnType<typeof createJetStreamProcessorControllerForRecovery>

  constructor(
    private readonly runtime: NatsRuntime,
    private readonly options: JetStreamProcessorOptions<T>,
    private readonly handler: JetStreamProcessorHandler<T>,
    private readonly deleteOwnedOnClose = true,
    resumeAfter?: number
  ) {
    this.recoveryBoundary = resumeAfter
    this.telemetry = runtime[NATS_RUNTIME_ADAPTER].telemetry
    this.controller = createJetStreamProcessorControllerForRecovery(runtime, options, resumeAfter)
    this.ready = this.readyState.promise
    this.closed = this.closedState.promise
    void this.closed.catch(() => undefined)
    void this.start(runtime)
  }

  inspect(): JetStreamProcessorInspection {
    const admin = this.controller.inspect()
    return {
      phase: this.phase,
      restarts: 0,
      stream: this.options.stream,
      consumer: admin.consumer,
      pendingAcknowledgements: this.consumerState.pendingAcknowledgements,
      pendingMessages: this.consumerState.pendingMessages,
      delivered: this.consumerState.delivered,
      acknowledged: this.consumerState.acknowledged,
      redeliveries: this.consumerState.redeliveries,
      paused: this.consumerState.paused,
      desired: admin.desired,
      ...(admin.active === undefined ? {} : { active: admin.active }),
      ...(admin.lastReconciliation === undefined
        ? {}
        : { lastReconciliation: admin.lastReconciliation }),
      ...(this.handlerFailure === undefined ? {} : { handlerFailure: this.handlerFailure }),
      ...(this.error === undefined ? {} : { error: this.error }),
    }
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  async close(): Promise<void> {
    if (!this.closeRequested) {
      this.closeRequested = true
      this.stopRequested.abort()
      if (this.messages) {
        await this.messages.close()
      }
    }
    return this.closed
  }

  abort(reason: Error): void {
    this.abandoned = true
    this.cancellation.abort(reason)
    this.rejectPause(reason)
    void this.close().catch(() => undefined)
  }

  /** @internal */
  pauseForReset(): Promise<boolean> {
    if (this.stopping() || this.settled) {
      return Promise.reject(new Error('JetStream processor is closed'))
    }
    if (!this.pauseState) {
      const paused = deferred<boolean>()
      this.pauseState = { paused, gate: deferred<void>() }
      void paused.promise.catch(() => undefined)
      // Before startup pulls, its startup turn queues behind this reset and the pull loop
      // parks on the gate if it is still set, so nothing can be in flight.
      if (!this.pulling) paused.resolve(false)
      void this.messages?.close().catch(() => undefined)
    }
    return this.pauseState.paused.promise
  }

  /** @internal */
  finishResetPause(): void {
    this.pauseState?.gate.resolve()
    this.pauseState = undefined
  }

  /** @internal */
  applyReset(after: number, info: ConsumerInfo): void {
    this.recoveryBoundary = after
    this.retryGap = false
    // A reset keeps the consumer instance, and a processor still starting has not reconciled it.
    this.controller.applyResetState(after, info)
    this.consumerState = inspectJetStreamProcessorConsumerState(info)
    this.notify()
  }

  /** @internal */
  holdRecoveryBoundary(): void {
    this.retryGap = true
  }

  /** @internal Whether this attempt has stopped and no longer receives resets. */
  isSettled(): boolean {
    return this.settled
  }

  private stopping(): boolean {
    return this.closeRequested || this.abandoned || this.options.signal?.aborted === true
  }

  private rejectPause(reason: unknown): void {
    this.pauseState?.paused.reject(reason)
    this.pauseState?.gate.resolve()
  }

  private async start(runtime: NatsRuntime): Promise<void> {
    const coordinator = jetStreamResetCoordinator(
      runtime,
      this.options.stream,
      this.options.consumer.name
    )
    const unregisterReset = coordinator.register(coordinator.processors, this)
    const abort = () => {
      this.cancellation.abort(this.options.signal?.reason)
      void this.close().catch(() => undefined)
    }
    this.options.signal?.addEventListener('abort', abort, { once: true })
    let failure: unknown
    try {
      const connection = await runtime.connection()
      const client = jetstream(connection)
      let consumerInfo: ConsumerInfo
      // Startup reads and reconciles the consumer in its own turn, so a reset of the same
      // consumer cannot interleave with it.
      let release: () => void
      try {
        release = await coordinator.acquire(this.stopRequested.signal)
      } catch {
        this.resolveReady()
        return
      }
      try {
        if (this.stopping()) {
          this.resolveReady()
          return
        }
        const reconciliation = await this.controller.reconcile()
        if (reconciliation.status === 'rejected') {
          throw new JetStreamProcessorReconciliationError(reconciliation)
        }
        this.consumerCreated = this.controller.activeConsumerCreated()
        const managed = this.controller.inspect()
        if (managed.state !== undefined) this.consumerState = managed.state
        this.consumer = await client.consumers.get(this.options.stream, this.options.consumer.name)
        // A consumer replaced after reconcile is not ours, so the reconciled instance stays recorded.
        consumerInfo = await this.consumer.info()
      } finally {
        release()
      }
      try {
        validateProgressInterval(
          this.options.progressIntervalMs,
          (consumerInfo.config.backoff?.[0] ?? consumerInfo.config.ack_wait ?? 30_000_000_000) /
            1_000_000
        )
      } catch (error) {
        markApplicationDeliveryFailure(error)
      }
      this.consumerState = inspectJetStreamProcessorConsumerState(consumerInfo)
      if (this.recoveryBoundary === undefined) {
        const boundary = recoveryBoundary(consumerInfo)
        if (boundary !== undefined) this.setRecoveryBoundary(boundary)
      }

      if (this.stopping()) {
        this.resolveReady()
        return
      }

      const consumeOptions =
        this.options.maxBufferedBytes === undefined
          ? {
              max_messages:
                this.options.maxBufferedMessages ??
                (this.options.progressIntervalMs === undefined ? 32 : 1),
            }
          : { max_bytes: this.options.maxBufferedBytes }

      this.pulling = true
      while (!this.stopping()) {
        const pause = this.pauseState
        if (pause) {
          pause.paused.resolve(true)
          await pause.gate.promise
          continue
        }
        // A leader can disappear without disconnecting this client's server. Detect
        // that stalled pull via the SDK's heartbeat recovery, not only reconnects.
        const messages = await this.consumer.consume({ ...consumeOptions, idle_heartbeat: 5_000 })
        // close(), abort(), and reset pauses can land while consume() is pending.
        if (this.stopping()) {
          await closeUnstartedMessages(messages)
          this.resolveReady()
          break
        }
        if (this.pauseState) {
          await closeUnstartedMessages(messages)
          continue
        }
        this.messages = messages
        void observeConsumerStatus(runtime, messages, this.options, async () => {
          if (this.closeRequested || this.pauseState) return
          this.statusFailure = new Error(
            `JetStream consumer ${this.options.consumer.name} was deleted`
          )
          await messages.close().catch(() => undefined)
        })
        this.setPhase('live')
        this.resolveReady()

        for await (const message of messages) {
          if (this.stopping() || this.pauseState) break
          this.consumerState = {
            ...this.consumerState,
            pendingAcknowledgements: this.consumerState.pendingAcknowledgements + 1,
            pendingMessages: message.info.pending,
            delivered: {
              consumer: message.info.deliverySequence,
              stream: message.info.streamSequence,
            },
            redeliveries: this.consumerState.redeliveries + (message.redelivered ? 1 : 0),
          }
          this.notify()
          const redelivered = message.redelivered ? 1 : 0
          this.telemetry.counter(
            'natsail.jetstream.deliveries',
            1,
            processorDeliveryAttributes[redelivered]
          )
          const handlerStartedAt = this.telemetry.enabled ? this.telemetry.now() : 0
          const stopHeartbeat = startProcessorHeartbeat(
            message,
            this.options.progressIntervalMs,
            this.cancellation
          )
          let disposition: void | JetStreamProcessorDisposition
          try {
            disposition = await this.dispatch(message)
            this.cancellation.signal.throwIfAborted()
            validateProcessorDisposition(disposition)
          } catch (error) {
            this.handlerFailure = error
            this.notify()
            this.telemetry.duration(
              'natsail.jetstream.handler.duration',
              handlerStartedAt,
              processorHandlerAttributes.failure[redelivered]
            )
            if (this.cancellation.signal.aborted) throw this.cancellation.signal.reason
            markApplicationDeliveryFailure(error)
          } finally {
            stopHeartbeat()
          }
          this.telemetry.duration(
            'natsail.jetstream.handler.duration',
            handlerStartedAt,
            processorHandlerAttributes.success[redelivered]
          )
          const operation =
            disposition?.action === 'retry'
              ? 'nak'
              : disposition?.action === 'term'
                ? 'term'
                : 'ack'
          try {
            if (disposition?.action === 'retry') {
              this.retryGap = true
              message.nak(disposition.delayMs)
            } else if (disposition?.action === 'term') message.term(disposition.reason)
            else await acknowledgeProcessorMessage(message, this.options.acknowledgement)
            this.cancellation.signal.throwIfAborted()
            this.consumerState = {
              ...this.consumerState,
              pendingAcknowledgements: Math.max(0, this.consumerState.pendingAcknowledgements - 1),
              ...(operation === 'nak'
                ? {}
                : {
                    acknowledged: {
                      consumer: message.info.deliverySequence,
                      stream: message.info.streamSequence,
                    },
                  }),
            }
            if (!this.retryGap) this.setRecoveryBoundary(message.info.streamSequence)
            this.notify()
            this.telemetry.counter(
              'natsail.jetstream.acknowledgements',
              1,
              acknowledgementAttributes[operation].success[redelivered]
            )
          } catch (error) {
            this.telemetry.counter(
              'natsail.jetstream.acknowledgements',
              1,
              acknowledgementAttributes[operation].failure[redelivered]
            )
            throw error
          }
        }

        const messageError = await messages.closed()
        if (this.statusFailure) throw this.statusFailure
        if (messageError) throw messageError
        if (!this.pauseState) break
      }
    } catch (error) {
      failure = error
      this.error = error
      this.setPhase('error')
      if (!this.readySettled) {
        this.readySettled = true
        this.readyState.reject(error)
      }
    } finally {
      this.settled = true
      this.rejectPause(
        failure ?? new Error('JetStream processor closed before reset could complete')
      )
      unregisterReset()
      this.options.signal?.removeEventListener('abort', abort)
      if (this.messages) await this.messages.close().catch(() => undefined)
      // A stopped iterator keeps its buffered messages, and recovery can keep this attempt.
      this.messages = undefined
      this.consumer = undefined
      if (this.deleteOwnedOnClose && !this.abandoned) {
        try {
          await this.deleteOwnedConsumer()
        } catch (cleanupError) {
          failure = combineOperationFailures(failure, cleanupError)
          this.error = failure
          this.setPhase('error')
        }
      }
      if (failure === undefined) {
        this.setPhase('closed')
        this.closedState.resolve()
      } else {
        this.closedState.reject(failure)
      }
    }
  }

  private async dispatch(message: JsMsg): Promise<void | JetStreamProcessorDisposition> {
    const cursor: StreamCursor = {
      stream: message.info.stream,
      sequence: message.info.streamSequence,
    }
    const headers = message.headers ? { headers: message.headers } : {}
    let decoded: { value: T } | undefined
    let decodeError: unknown
    try {
      decoded = { value: decodeJetStreamPayload(this.options, message) }
    } catch (error) {
      decodeError = error
    }
    if (decoded) {
      return this.handler(
        {
          value: decoded.value,
          subject: message.subject,
          cursor,
          redelivered: message.redelivered,
          deliveryAttempt: message.info.deliveryCount,
          ...headers,
        },
        { signal: this.cancellation.signal }
      )
    }
    if (!this.options.onDecodeFailure) {
      throw new JetStreamDecodeError(
        message.subject,
        cursor,
        decodeError,
        message.info.deliveryCount
      )
    }
    const disposition = await this.options.onDecodeFailure({
      error: decodeError,
      subject: message.subject,
      cursor,
      deliveryAttempt: message.info.deliveryCount,
      data: message.data,
      ...headers,
    })
    if (disposition === undefined) {
      throw new TypeError('JetStream onDecodeFailure must return retry or term')
    }
    return disposition
  }

  private resolveReady(): void {
    if (!this.readySettled) {
      this.readySettled = true
      this.readyState.resolve()
    }
  }

  private setPhase(phase: JetStreamProcessorPhase): void {
    if (this.phase === phase) return
    this.phase = phase
    this.notify()
  }

  private notify(): void {
    notifyListeners(this.runtime, this.listeners, {
      stream: this.options.stream,
      consumer: this.options.consumer.name,
    })
  }

  /** @internal Creation time of the consumer this attempt reconciled or opened. */
  openedConsumerCreated(): string | undefined {
    return this.consumerCreated
  }

  /**
   * Deletes the consumer instance this attempt reconciled. Another controller can replace it
   * under the same durable name, with the same ownership marker, while this lease is open;
   * that replacement is kept.
   */
  async deleteOwnedConsumer(): Promise<void> {
    if (this.options.consumer.mode !== 'owned' || this.ownedConsumerDeleted) {
      return
    }
    // An attempt that never reconciled a consumer has nothing of its own to delete.
    if (this.consumerCreated === undefined) return
    await this.controller.deleteInstance(this.consumerCreated)
    this.ownedConsumerDeleted = true
  }

  recoveryResumeAfter(): number | undefined {
    // A replacement and its rollback can both fail after the delete, before a boundary is recorded.
    const pending = this.controller.pendingReplacementBoundary()
    if (pending === undefined) return this.recoveryBoundary
    return this.recoveryBoundary === undefined ? pending : Math.min(this.recoveryBoundary, pending)
  }

  private setRecoveryBoundary(boundary: number): void {
    if (!Number.isSafeInteger(boundary) || boundary < 0) {
      throw new JetStreamProcessorConfigurationError(
        'reconciliation-rejected',
        'The JetStream processor recovery boundary cannot be represented safely'
      )
    }
    this.recoveryBoundary = boundary
  }
}

interface RecoveryAttempt {
  readonly ready: Promise<void>
  readonly closed: Promise<void>
  close(): Promise<void>
  abort?(reason: Error): void
  subscribe(listener: () => void): () => void
}

interface RecoveryDescription {
  readonly retryingCode: string
  readonly retryingMessage: string
  readonly unexpectedClose: string
  readonly details: Readonly<Record<string, unknown>>
}

type RecoveryState = 'connecting' | 'open' | 'reconnecting' | 'closed' | 'error'

function isTerminalRecoveryError(error: unknown): boolean {
  return (
    error instanceof JetStreamResumeError ||
    error instanceof JetStreamDuplicateError ||
    error instanceof JetStreamCatchUpCancelledError ||
    error instanceof JetStreamProcessorConfigurationError ||
    error instanceof TypeError ||
    // Overlapping consumer filter subjects are a configuration error the server never accepts.
    (error instanceof JetStreamApiError && error.code === 10_138) ||
    (((typeof error === 'object' && error !== null) || typeof error === 'function') &&
      applicationDeliveryFailures.has(error as object))
  )
}

/**
 * One runtime-managed lease that replaces failed attempts. Lease close, caller
 * abort, and runtime close all end in a clean close; attempts are not managed.
 */
abstract class RecoveringLease<A extends RecoveryAttempt> {
  readonly ready: Promise<void>
  readonly closed: Promise<void>

  protected state: RecoveryState = 'connecting'
  protected restarts = 0
  protected error?: unknown
  protected active: A | undefined
  protected retained: A | undefined
  protected abandoned = false
  private readonly readyState = deferred<void>()
  private readonly closedState = deferred<void>()
  private readonly listeners = new Set<() => void>()
  private cancelDelay: (() => void) | undefined
  private closeRequested = false

  constructor(
    protected readonly runtime: NatsRuntime,
    private readonly signal: AbortSignal | undefined,
    private readonly recovery: JetStreamSessionRecoveryOptions,
    private readonly description: RecoveryDescription
  ) {
    this.ready = this.readyState.promise
    this.closed = this.closedState.promise
    void this.ready.catch(() => undefined)
    void this.closed.catch(() => undefined)
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  async close(): Promise<void> {
    if (!this.closeRequested) {
      this.closeRequested = true
      this.cancelDelay?.()
      await this.active?.close().catch(() => undefined)
    }
    return this.closed
  }

  abort(reason: Error): void {
    this.abandoned = true
    this.active?.abort?.(reason)
    void this.close().catch(() => undefined)
  }

  protected abstract openAttempt(): A

  /** Releases lease-level resources; returns the failure the lease closes with. */
  protected abstract settle(failure: unknown): Promise<unknown>

  protected attemptReady(_attempt: A): void {}

  /** Whether a failed attempt asked to be replaced at once, outside the retry budget. */
  protected replacesImmediately(_error: unknown): boolean {
    return false
  }

  /** Subclasses call this last in their constructor. */
  protected start(): void {
    void this.supervise()
  }

  protected notify(): void {
    notifyListeners(this.runtime, this.listeners, this.description.details)
  }

  protected stopping(): boolean {
    return this.closeRequested || this.signal?.aborted === true
  }

  private async supervise(): Promise<void> {
    const maxAttempts = this.recovery.maxAttempts ?? Number.POSITIVE_INFINITY
    const abort = () => {
      void this.close().catch(() => undefined)
    }
    this.signal?.addEventListener('abort', abort, { once: true })
    let failure: unknown

    try {
      for (let attempt = 1; !this.stopping(); attempt += 1) {
        const lease = this.openAttempt()
        this.active = lease
        const unsubscribe = lease.subscribe(() => this.notify())

        try {
          await lease.ready
          if (!this.stopping()) {
            this.error = undefined
            this.state = 'open'
            this.readyState.resolve()
            this.attemptReady(lease)
            this.notify()
          }
          await lease.closed
          if (this.stopping()) break
          throw new Error(this.description.unexpectedClose)
        } catch (error) {
          await lease.closed.catch(() => undefined)
          if (this.stopping()) break

          const context: JetStreamRecoveryContext = { attempt, maxAttempts, error }
          let delayMs: number | undefined
          try {
            if (this.replacesImmediately(error)) {
              // The replacement is the same attempt started over, so it uses no retry or delay.
              attempt -= 1
              delayMs = 0
            } else if (attempt < maxAttempts && this.shouldRetry(context)) {
              delayMs = this.retryDelay(context)
            }
          } catch (callbackError) {
            if (this.stopping()) break
            throw callbackError
          }
          // A retry callback that aborts or closes ends the lease cleanly.
          if (this.stopping()) break
          if (delayMs === undefined) throw error

          this.restarts += 1
          this.runtime[NATS_RUNTIME_ADAPTER].telemetry.counter(
            'natsail.jetstream.recoveries',
            1,
            jetStreamAttributes
          )
          this.error = error
          this.state = 'reconnecting'
          this.notify()
          this.runtime[NATS_RUNTIME_ADAPTER].reportDiagnostic({
            source: 'jetstream',
            code: this.description.retryingCode,
            level: 'warning',
            message: this.description.retryingMessage,
            details: { ...this.description.details, attempt, delayMs, restarts: this.restarts },
            ...(error instanceof Error ? { error } : {}),
          })
          await this.waitForRetry(delayMs)
        } finally {
          unsubscribe()
          this.retained = lease
          if (this.active === lease) this.active = undefined
        }
      }
    } catch (error) {
      failure = error
    } finally {
      this.signal?.removeEventListener('abort', abort)
      failure = await this.settle(failure)
      if (failure === undefined) {
        this.state = 'closed'
        this.error = undefined
        this.readyState.resolve()
        this.closedState.resolve()
      } else {
        this.state = 'error'
        this.error = failure
        this.readyState.reject(failure)
        this.closedState.reject(failure)
      }
      this.notify()
    }
  }

  private shouldRetry(context: JetStreamRecoveryContext): boolean {
    if (isTerminalRecoveryError(context.error)) return false
    return this.recovery.shouldRetry?.(context) ?? true
  }

  private retryDelay(context: JetStreamRecoveryContext): number {
    const configured = this.recovery.delayMs ?? 1_000
    const delay = typeof configured === 'function' ? configured(context) : configured
    if (!Number.isFinite(delay) || delay < 0) {
      throw new RangeError('JetStream recovery delay must be a non-negative finite number')
    }
    return delay
  }

  private waitForRetry(delayMs: number): Promise<void> {
    if (this.stopping()) return Promise.resolve()
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer)
        this.cancelDelay = undefined
        resolve()
      }
      const timer = setTimeout(done, delayMs)
      this.cancelDelay = done
    })
  }
}

class RecoveringJetStreamProcessor<T>
  extends RecoveringLease<JetStreamProcessor<T>>
  implements JetStreamProcessorLease
{
  private readonly initialInspection: JetStreamProcessorReconciliationInspection
  private resetBoundary: number | undefined
  /**
   * The latest attempt that reconciled a consumer. It deletes that consumer with its own
   * controller, whose JetStream API stays usable while the runtime shuts down.
   */
  private owner: JetStreamProcessor<T> | undefined
  private readonly unregisterReset: () => void

  constructor(
    runtime: NatsRuntime,
    private readonly options: JetStreamProcessorOptions<T>,
    recovery: JetStreamProcessorRecoveryOptions,
    private readonly handler: JetStreamProcessorHandler<T>
  ) {
    super(runtime, options.signal, recovery, {
      retryingCode: 'processor-retrying',
      retryingMessage: 'Restarting a failed named JetStream processor',
      unexpectedClose: 'The named JetStream processor closed unexpectedly',
      details: { stream: options.stream, consumer: options.consumer.name },
    })
    this.initialInspection = createJetStreamProcessorControllerForRecovery(
      runtime,
      options,
      undefined
    ).inspect()
    const coordinator = jetStreamResetCoordinator(runtime, options.stream, options.consumer.name)
    // A live attempt applies a reset itself. A settled attempt no longer hears resets, so
    // the next attempt must start from this boundary instead of the failed attempt's.
    this.unregisterReset = coordinator.register(coordinator.resetListeners, (after) => {
      if (!this.active || this.active.isSettled()) this.resetBoundary = after
    })
    this.start()
  }

  inspect(): JetStreamProcessorInspection {
    // A failing attempt's error belongs to the supervisor once it decides the outcome.
    const { error: _attemptError, ...attempt } = (this.active ?? this.retained)?.inspect() ?? {
      phase: 'connecting',
      restarts: 0,
      stream: this.options.stream,
      consumer: this.initialInspection.consumer,
      pendingAcknowledgements: 0,
      pendingMessages: 0,
      delivered: { consumer: 0, stream: 0 },
      acknowledged: { consumer: 0, stream: 0 },
      redeliveries: 0,
      paused: false,
      desired: this.initialInspection.desired,
    }
    return {
      ...attempt,
      phase: this.state === 'open' ? 'live' : this.state,
      restarts: this.restarts,
      ...(this.error === undefined ? {} : { error: this.error }),
    }
  }

  protected openAttempt(): JetStreamProcessor<T> {
    if (this.retained?.openedConsumerCreated() !== undefined) this.owner = this.retained
    const resumeAfter = this.resetBoundary ?? this.retained?.recoveryResumeAfter()
    this.resetBoundary = undefined
    return new JetStreamProcessor(this.runtime, this.options, this.handler, false, resumeAfter)
  }

  protected async settle(failure: unknown): Promise<unknown> {
    this.unregisterReset()
    if (this.options.consumer.mode !== 'owned' || this.abandoned) return failure
    try {
      const owner =
        this.retained?.openedConsumerCreated() === undefined ? this.owner : this.retained
      this.owner = undefined
      await owner?.deleteOwnedConsumer()
      return failure
    } catch (cleanupError) {
      return combineOperationFailures(failure, cleanupError)
    }
  }
}

function validateCheckpointCoalescing(coalesce: JetStreamCheckpointCoalescing): void {
  if (coalesce.maxItems === undefined && coalesce.maxWaitMs === undefined) {
    throw new TypeError('JetStream resume coalesce must define maxItems or maxWaitMs')
  }
  if (
    coalesce.maxItems !== undefined &&
    (!Number.isSafeInteger(coalesce.maxItems) || coalesce.maxItems <= 0)
  ) {
    throw new TypeError('JetStream resume coalesce maxItems must be a positive safe integer')
  }
  if (
    coalesce.maxWaitMs !== undefined &&
    (!Number.isFinite(coalesce.maxWaitMs) || coalesce.maxWaitMs <= 0)
  ) {
    throw new TypeError('JetStream resume coalesce maxWaitMs must be a positive finite number')
  }
}

/**
 * Opens one ordered JetStream consumer for replay and live delivery.
 *
 * Ordered consumers use AckPolicy.None. Persist a delivered cursor only after
 * application processing succeeds, then reopen with `{ after: sequence }`.
 */
export function consumeJetStream<T>(
  runtime: NatsRuntime,
  options: JetStreamSubscriptionOptions<T>,
  handler: JetStreamHandler<T>
): JetStreamLease<T> {
  validateSubscriptionOptions(options)
  return runtime[NATS_RUNTIME_ADAPTER].manage(
    () =>
      new JetStreamSubscription(
        runtime,
        options,
        handler,
        orderedTransport(runtime, options, false)
      ),
    consumerAllocation(options, 32)
  )
}

/** Registers one recovering ordered-consumer lease; its attempts share the reservation. */
function recoverJetStream<T>(
  runtime: NatsRuntime,
  options: JetStreamSubscriptionOptions<T>,
  recovery: JetStreamSessionRecoveryOptions,
  open: () => JetStreamSubscription<T>,
  rebuilding: () => boolean = () => false
): JetStreamLease<T> {
  validateSubscriptionOptions(options)
  return runtime[NATS_RUNTIME_ADAPTER].manage(
    () => new RecoveringJetStreamSession(runtime, options, recovery, open, rebuilding),
    consumerAllocation(options, 32)
  )
}

function validateSubscriptionOptions<T>(options: JetStreamSubscriptionOptions<T>): void {
  validateJetStreamDecoder(options, 'JetStream subscription')
  validateStart(options.start)
  validateBufferOptions(options)
  if (options.resume?.scope !== undefined && options.resume.scope.length === 0) {
    throw new TypeError('JetStream resume scope must not be empty')
  }
  if (options.resume?.coalesce) validateCheckpointCoalescing(options.resume.coalesce)

  if (
    options.duplicateDeliveryPolicy !== undefined &&
    !(['deliver', 'drop', 'error'] as const).includes(options.duplicateDeliveryPolicy)
  ) {
    throw new TypeError('JetStream duplicateDeliveryPolicy must be deliver, drop, or error')
  }
  validateDecodeFailurePolicy(options.decodeFailurePolicy)
}

/** @internal */
export function validateDecodeFailurePolicy(policy: unknown): void {
  if (policy !== undefined && policy !== 'error' && policy !== 'skip') {
    throw new TypeError('JetStream decodeFailurePolicy must be error or skip')
  }
}

function consumerAllocation(
  options: JetStreamBufferOptions,
  defaultMessages: number
): RuntimeResourceAllocation {
  return {
    jetStreamConsumers: 1,
    bufferedMessages:
      options.maxBufferedMessages ?? (options.maxBufferedBytes === undefined ? defaultMessages : 0),
    bufferedBytes: options.maxBufferedBytes ?? 0,
  }
}

/** Processes one named pull consumer and acknowledges each message after its handler succeeds. */
export function processJetStream<T>(
  runtime: NatsRuntime,
  options: JetStreamProcessorOptions<T>,
  handler: JetStreamProcessorHandler<T>
): JetStreamProcessorLease {
  validateProcessorOptions(options)
  return runtime[NATS_RUNTIME_ADAPTER].manage(
    (): JetStreamProcessorLease =>
      options.recovery
        ? new RecoveringJetStreamProcessor(runtime, options, options.recovery, handler)
        : new JetStreamProcessor(runtime, options, handler),
    consumerAllocation(options, options.progressIntervalMs === undefined ? 32 : 1)
  )
}

function validateProcessorOptions<T>(options: JetStreamProcessorOptions<T>): void {
  validateProgressInterval(options.progressIntervalMs, options.backoffMs?.[0] ?? options.ackWaitMs)
  validateAcknowledgementPolicy(options.acknowledgement)
  validateJetStreamDecoder(options, 'JetStream processor')
  validateJetStreamProcessorAdminOptions(options)
  validateStart(options.start)
  validateBufferOptions(options)
  if (options.recovery) validateRecovery(options.recovery)
}

function validateStart(start: JetStreamStart): void {
  if (start === 'all' || start === 'new' || start === 'last-per-subject') return
  if (typeof start !== 'object' || start === null) {
    throw new TypeError('JetStream start must be all, new, last-per-subject, or an after sequence')
  }
  if (
    !Number.isSafeInteger(start.after) ||
    start.after < 0 ||
    start.after === Number.MAX_SAFE_INTEGER
  ) {
    throw new RangeError(
      'JetStream start.after must be a non-negative safe integer with room for the next sequence'
    )
  }
}

const STREAM_NOT_FOUND_CODE = 10_059

/** @internal */
export function isStreamNotFoundError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false
  const candidate = error as {
    name?: unknown
    code?: unknown
    api_error?: { err_code?: unknown }
    apiError?: () => { err_code?: unknown }
  }
  return (
    candidate.name === 'StreamNotFoundError' ||
    candidate.code === STREAM_NOT_FOUND_CODE ||
    candidate.api_error?.err_code === STREAM_NOT_FOUND_CODE ||
    candidate.apiError?.().err_code === STREAM_NOT_FOUND_CODE
  )
}

/** @internal */
export function validateBufferOptions(options: JetStreamBufferOptions): void {
  if (
    options.maxBufferedMessages !== undefined &&
    (!Number.isSafeInteger(options.maxBufferedMessages) || options.maxBufferedMessages < 1)
  ) {
    throw new RangeError('JetStream maxBufferedMessages must be a positive integer')
  }
  if (
    options.maxBufferedBytes !== undefined &&
    (!Number.isSafeInteger(options.maxBufferedBytes) || options.maxBufferedBytes < 1)
  ) {
    throw new RangeError('JetStream maxBufferedBytes must be a positive integer')
  }
  if (options.maxBufferedMessages !== undefined && options.maxBufferedBytes !== undefined) {
    throw new TypeError('JetStream maxBufferedMessages and maxBufferedBytes are mutually exclusive')
  }
}

class RecoveringJetStreamSession<T>
  extends RecoveringLease<JetStreamSubscription<T>>
  implements JetStreamLease<T>
{
  readonly caughtUp: Promise<JetStreamCatchUp>

  private readonly caughtUpState = deferred<JetStreamCatchUp>()

  constructor(
    runtime: NatsRuntime,
    options: JetStreamSubscriptionOptions<T>,
    recovery: JetStreamSessionRecoveryOptions,
    private readonly open: () => JetStreamSubscription<T>,
    private readonly rebuilding: () => boolean
  ) {
    super(runtime, options.signal, recovery, {
      retryingCode: 'session-retrying',
      retryingMessage: 'Restarting a failed ordered JetStream session',
      unexpectedClose: 'The ordered JetStream consumer closed unexpectedly',
      details: { stream: options.stream },
    })
    this.caughtUp = this.caughtUpState.promise
    void this.caughtUp.catch(() => undefined)
    this.start()
  }

  inspect(): JetStreamLeaseInspection {
    const inner = (this.active ?? this.retained)?.inspect()
    const phase = this.phase(inner)
    // A terminal attempt failure reports its error before the supervisor settles.
    const error = this.error ?? (phase === 'error' ? inner?.error : undefined)
    return {
      initialPending: inner?.initialPending ?? 0,
      initialDelivered: inner?.initialDelivered ?? 0,
      remaining: inner?.remaining ?? 0,
      ...(inner?.cursor === undefined ? {} : { cursor: inner.cursor }),
      phase,
      restarts: this.restarts,
      ...(error === undefined ? {} : { error }),
    }
  }

  /** Mirrors only an attempt's non-terminal phases; the supervisor owns the outcome. */
  private phase(inner: JetStreamLeaseInspection | undefined): JetStreamLeasePhase {
    if (this.state !== 'open' && this.state !== 'connecting') return this.state
    // A close or abort in flight ends the lease cleanly; a failed attempt awaits recovery.
    if (this.stopping()) return 'closed'
    // A terminal failure is never retried, so the lease is already failing, not reconnecting.
    if (inner?.phase === 'error' && isTerminalRecoveryError(inner.error)) return 'error'
    if (inner?.phase === 'error' || inner?.phase === 'closed') return 'reconnecting'
    if (inner?.phase === 'replaying' || inner?.phase === 'live') return inner.phase
    if (this.state === 'connecting' || inner === undefined) return 'connecting'
    return inner.remaining > 0 ? 'replaying' : 'live'
  }

  protected openAttempt(): JetStreamSubscription<T> {
    return this.open()
  }

  protected replacesImmediately(): boolean {
    return this.rebuilding()
  }

  protected attemptReady(attempt: JetStreamSubscription<T>): void {
    void attempt.caughtUp.then(
      (catchUp) => this.caughtUpState.resolve(catchUp),
      () => undefined
    )
  }

  protected async settle(failure: unknown): Promise<unknown> {
    this.caughtUpState.reject(failure ?? new JetStreamCatchUpCancelledError())
    return failure
  }
}

/** @internal */
export function validateRecovery(options: JetStreamSessionRecoveryOptions): void {
  if (options.scope !== undefined && options.scope.length === 0) {
    throw new TypeError('JetStream recovery scope must not be empty')
  }
  const maxAttempts = options.maxAttempts ?? Number.POSITIVE_INFINITY
  if (
    maxAttempts !== Number.POSITIVE_INFINITY &&
    (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1)
  ) {
    throw new RangeError('JetStream recovery maxAttempts must be a positive integer or Infinity')
  }
  if (
    typeof options.delayMs === 'number' &&
    (!Number.isFinite(options.delayMs) || options.delayMs < 0)
  ) {
    throw new RangeError('JetStream recovery delay must be a non-negative finite number')
  }
}

/** @internal */
export function sessionContract<T>(options: JetStreamSessionSourceOptions<T>): string {
  const recovery = recoveryContract(options.recovery)
  const filters = typeof options.filter === 'string' ? [options.filter] : [...options.filter]
  const start =
    typeof options.start === 'object' ? { after: options.start.after } : { mode: options.start }
  return JSON.stringify({
    kind: 'jetstream',
    stream: options.stream,
    filters: filters.sort(),
    start,
    inactiveThresholdMs: options.inactiveThresholdMs ?? null,
    duplicateDeliveryPolicy: options.duplicateDeliveryPolicy ?? 'drop',
    decodeFailurePolicy: options.decodeFailurePolicy ?? 'error',
    maxBufferedMessages: options.maxBufferedMessages ?? null,
    maxBufferedBytes: options.maxBufferedBytes ?? null,
    resumeKey: options.resume?.key ?? null,
    scope: options.resume?.scope ?? null,
    retentionGapPolicy: options.resume?.retentionGapPolicy ?? 'error',
    checkpointCoalesce: options.resume?.coalesce
      ? {
          maxItems: options.resume.coalesce.maxItems ?? null,
          maxWaitMs: options.resume.coalesce.maxWaitMs ?? null,
        }
      : null,
    recovery,
  })
}

function recoveryContract(recovery: JetStreamSessionRecoveryOptions | undefined) {
  if (!recovery) return null
  if ((typeof recovery.delayMs === 'function' || recovery.shouldRetry) && !recovery.scope) {
    throw new TypeError(
      'A validated JetStream session with custom recovery functions requires a recovery scope'
    )
  }
  return {
    scope: recovery.scope ?? null,
    maxAttempts: recovery.maxAttempts ?? 'infinite',
    delayMs: typeof recovery.delayMs === 'number' ? recovery.delayMs : 'custom',
  }
}

/**
 * Adapts one cursor-preserving JetStream consumer into a registry-shared source.
 * An injected checkpoint persists across page loads; otherwise the source keeps
 * an in-memory checkpoint across package-owned retries and registry restarts.
 */
export function createJetStreamSessionSource<T>(
  runtime: NatsRuntime,
  options: JetStreamSessionSourceOptions<T>
): (accept: (value: JetStreamDelivery<T>) => Promise<void>) => JetStreamLease<T> {
  const { recovery, ...subscriptionOptions } = options
  const effectiveOptions: JetStreamSubscriptionOptions<T> =
    subscriptionOptions.resume || !recovery
      ? subscriptionOptions
      : {
          ...subscriptionOptions,
          resume: {
            key: 'logical-session',
            store: createMemoryCheckpointStore(),
          },
        }

  if (recovery) validateRecovery(recovery)

  return (accept) =>
    recovery
      ? recoverJetStream(
          runtime,
          effectiveOptions,
          recovery,
          () =>
            new JetStreamSubscription(
              runtime,
              effectiveOptions,
              accept,
              orderedTransport(runtime, effectiveOptions, true)
            )
        )
      : consumeJetStream(runtime, effectiveOptions, accept)
}

/** Creates one validated session definition shared safely across React and RxJS. */
export function defineJetStreamSession<T>(
  runtime: NatsRuntime,
  key: string,
  options: JetStreamSessionSourceOptions<T>
): SessionDefinition<JetStreamDelivery<T>> {
  return defineSession({
    key,
    contract: sessionContract(options),
    source: createJetStreamSessionSource(runtime, options),
  })
}

export interface JetStreamStateReducer<Value, State, Side = never> {
  /** Version for the domain reducer and materialized state shape. */
  readonly scope: string
  readonly initial: () => State
  readonly reduce: SessionReducer<JetStreamDelivery<Value>, State>
  /**
   * Folds a brokered transport's side value. Side values are batched and held during replay like
   * deliveries, in arrival order with them, but never move the cursor. Only a transport that
   * declares side values (`BrokeredJetStreamTransport<Side>`) takes one.
   */
  readonly reduceSide?: [Side] extends [never] ? undefined : SessionReducer<Side, State>
}

/** A reducing session source; `checkpoint` resumes a kept session after its cursor. */
export type ReducingJetStreamSessionSource<Value, State> = (
  accept: (value: JetStreamStateSnapshot<State>) => Promise<void>,
  checkpoint?: JetStreamReducerCheckpoint<State>
) => ResumableJetStreamLease<Value, State>

/** @internal */
export function reducingBatchPolicy<T>(options: {
  readonly batchPolicy?: NatsailBatchPolicy<JetStreamDelivery<T>> | undefined
}): Readonly<NatsailBatchPolicy<JetStreamDelivery<T>>> {
  return defineNatsailBatchPolicy({
    ...options.batchPolicy,
    maxItems: options.batchPolicy?.maxItems ?? 256,
    maxWaitMs: options.batchPolicy?.maxWaitMs ?? 16,
  })
}

/** @internal Registry contract fields shared by batch-reducing sessions. */
export function reducingBatchContractSuffix<T>(
  batchPolicy: Readonly<NatsailBatchPolicy<JetStreamDelivery<T>>>,
  workBudget: NatsailWorkBudget | undefined
): string {
  const batchContract = {
    maxItems: batchPolicy.maxItems ?? null,
    maxBytes: batchPolicy.maxBytes ?? null,
    maxWaitMs: batchPolicy.maxWaitMs ?? null,
  }
  const workContract = workBudget ? { yieldAfterMs: workBudget.yieldAfterMs } : null
  return `batch:${JSON.stringify(batchContract)}|work:${JSON.stringify(workContract)}`
}

/** A reduced state and the cursor of the newest delivery folded into it. */
export interface JetStreamReducerCheckpoint<State> {
  readonly state: State
  readonly cursor: StreamCursor
  /** A brokered session's newest broker handle, passed to the first `open` of a resumed lease. */
  readonly handle?: unknown
}

/** A reducing session lease that a session registry can suspend and later resume. */
export type ResumableJetStreamLease<Value, State> = JetStreamLease<Value> &
  ResumableSubscriptionLease<JetStreamReducerCheckpoint<State>>

/** @internal */
export interface JetStreamSeed<State> {
  readonly state: State
  /** The consumer starts after this stream sequence. */
  readonly after: number
  /** The stream's `created` time, which is its checkpoint epoch. */
  readonly epoch: string
}

/** @internal */
export interface BatchReducingSessionConfig<
  Value,
  State,
  Snapshot extends JetStreamStateSnapshot<State>,
> {
  readonly runtime: NatsRuntime
  readonly subscriptionOptions: JetStreamSubscriptionOptions<Value>
  /** Reaches each attempt's consumer. Defaults to an ordered pull consumer. */
  readonly transport?: JetStreamTransport
  readonly recovery: JetStreamSessionRecoveryOptions
  readonly batchPolicy: Readonly<NatsailBatchPolicy<JetStreamDelivery<Value>>>
  readonly scheduler: NatsailScheduler | undefined
  readonly workBudget: NatsailWorkBudget | undefined
  /**
   * Maps an attempt failure before recovery decides whether to retry it. Calling `rebuild`
   * replaces the attempt at once, without using a recovery attempt or delay, with one that
   * replays from `subscriptionOptions.start` into fresh state.
   */
  readonly transformError?: (error: unknown, rebuild: () => void) => unknown
  readonly initialState: () => State
  /**
   * Builds the starting state of a fresh attempt, one with no applied cursor, and the stream
   * sequence its consumer starts after. It replaces `subscriptionOptions.start` and runs when that
   * attempt loads its in-memory checkpoint, so its time counts as checkpoint load time.
   */
  readonly seed?: (signal: AbortSignal) => Promise<JetStreamSeed<State> | undefined>
  readonly applyBatch: (
    state: State,
    deliveries: readonly JetStreamDelivery<Value>[],
    work: NatsailWorkController | undefined
  ) => State | Promise<State>
  /**
   * Folds a side value from `transport`, in arrival order with deliveries. Without it, a side
   * value fails the attempt.
   */
  readonly applySide?: (
    state: State,
    side: unknown,
    work: NatsailWorkController | undefined
  ) => State | Promise<State>
  /** Runs each time replay catches up, before that state is published. */
  readonly onCatchUp?: (state: State) => State
  /**
   * A kept state and the cursor folded into it. The first attempt starts from it, after its
   * cursor; a rebuild never does.
   */
  readonly resumeFrom?: JetStreamReducerCheckpoint<State> | undefined
  /** Adds `suspend()` to the lease, so a session registry can keep and resume it. */
  readonly resumable?: boolean
  /**
   * Rebuilds from the start whenever the stream can no longer serve the session's cursor, at any
   * point in the lease, under the same guard as a broker restart. Without it, only a kept cursor
   * that a resumed session cannot use rebuilds, once, before it first catches up.
   */
  readonly rebuildOnLostCursor?: boolean
  /** Publishes replay progress at most this often while state is built. */
  readonly replayProgressMs?: number
  readonly buildSnapshot: (base: JetStreamStateSnapshot<State>) => Snapshot
}

/** A brokered side value waiting in a reducing session's batch with deliveries. */
class SideEntry {
  constructor(readonly value: unknown) {}
}

/**
 * @internal Hosts a session that folds replay silently, publishes once at catch-up, and then
 * publishes each live batch. It keeps the in-memory checkpoint, batcher, work budget, and
 * package recovery for reducing and KV sessions.
 */
export function openBatchReducingSession<
  Value,
  State,
  Snapshot extends JetStreamStateSnapshot<State>,
>(
  config: BatchReducingSessionConfig<Value, State, Snapshot>,
  accept: (value: Snapshot) => Promise<void>
): JetStreamLease<Value> & Partial<ResumableJetStreamLease<Value, State>> {
  const { runtime, batchPolicy } = config
  const sizeOf = batchPolicy.sizeOf
  // Side values take no room in a byte-bounded batch.
  const itemPolicy: NatsailBatchPolicy<JetStreamDelivery<Value> | SideEntry> = sizeOf
    ? { ...batchPolicy, sizeOf: (item) => (item instanceof SideEntry ? 0 : sizeOf(item)) }
    : (batchPolicy as NatsailBatchPolicy<JetStreamDelivery<Value> | SideEntry>)
  // Used by the first attempt only, so a rebuild replays from the configured start.
  let resumeFrom = config.resumeFrom
  const seed: BatchReducingSessionConfig<Value, State, Snapshot>['seed'] =
    resumeFrom || config.seed
      ? async (signal) => {
          const from = resumeFrom
          if (from === undefined) return config.seed?.(signal)
          resumeFrom = undefined
          return {
            state: from.state,
            after: from.cursor.sequence,
            epoch: from.cursor.epoch ?? UNREAD_STREAM_EPOCH,
          }
        }
      : undefined
  // Create the memory checkpoint with each logical source lease. It survives
  // package-owned retries, but a registry restart rebuilds state from replay.
  // Saves coalesce per batch; every attempt flushes its applied cursor before it ends.
  const seeding = new AbortController()
  const stopSeeding = () => seeding.abort(new JetStreamCatchUpCancelledError())
  config.subscriptionOptions.signal?.addEventListener('abort', stopSeeding, { once: true })
  if (config.subscriptionOptions.signal?.aborted) stopSeeding()
  let latestSeed: AbortController | undefined
  /** A memory store that seeds state and its first checkpoint when an attempt finds none. */
  const seededStore = (seed: NonNullable<typeof config.seed>): CheckpointStore => {
    const store = createMemoryCheckpointStore()
    const generation = rebuilds
    return {
      save: (key, checkpoint) => store.save(key, checkpoint),
      clear: (key) => store.clear(key),
      load: async (key) => {
        const saved = await store.load(key)
        if (saved !== undefined) return saved
        // A failed attempt can leave its seed running; the next seed cancels it.
        latestSeed?.abort(new JetStreamCatchUpCancelledError())
        const run = new AbortController()
        latestSeed = run
        const stop = () => run.abort(seeding.signal.reason)
        seeding.signal.addEventListener('abort', stop, { once: true })
        if (seeding.signal.aborted) stop()
        try {
          const seeded = await seed(run.signal)
          // Only the newest seed of the current generation may write state.
          if (latestSeed !== run || generation !== rebuilds) {
            throw new JetStreamCatchUpCancelledError()
          }
          // No seed: the attempt starts from the configured start.
          if (seeded === undefined) return undefined
          const checkpoint: StreamCheckpoint = {
            stream: config.subscriptionOptions.stream,
            epoch: seeded.epoch,
            sequence: seeded.after,
          }
          state = seeded.state
          await store.save(key, checkpoint)
          return checkpoint
        } finally {
          seeding.signal.removeEventListener('abort', stop)
          if (latestSeed === run) latestSeed = undefined
        }
      },
    }
  }
  const withCheckpoint = (): JetStreamSubscriptionOptions<Value> => ({
    ...config.subscriptionOptions,
    resume: {
      key: 'logical-session',
      store: seed ? seededStore(seed) : createMemoryCheckpointStore(),
      coalesce: { maxItems: batchPolicy.maxItems! },
    },
  })
  let rebuilds = 0
  let effectiveOptions = withCheckpoint()
  // A resumed session shows its kept state from the first snapshot, never an empty one.
  let state = resumeFrom ? resumeFrom.state : config.initialState()
  let hydrated = false
  let hydrating: Promise<void> | undefined
  let rebuildRequested = false
  let cursor: StreamCursor | undefined = resumeFrom?.cursor
  let replayDelivered = 0
  let restarts = 0
  // A resumed session shows its kept state as `resuming` until it catches up.
  const building: JetStreamStatePhase = config.resumeFrom ? 'resuming' : 'replaying'
  let publishedPhase: JetStreamStatePhase = building
  let pending = Promise.resolve()
  const work =
    config.workBudget === undefined
      ? undefined
      : createNatsailWorkController(
          config.workBudget,
          runtime[NATS_RUNTIME_ADAPTER].telemetry,
          'jetstream'
        )

  const snapshot = (phase: JetStreamStatePhase): JetStreamStateSnapshot<State> => ({
    phase,
    data: state,
    ...(cursor === undefined ? {} : { cursor }),
    restarts,
    replay: {
      delivered: replayDelivered,
      ...(phase === 'live' ? { remaining: 0 } : {}),
    },
  })
  // The base of the newest published snapshot; progress snapshots keep its data and phase.
  let shown: JetStreamStateSnapshot<State> | undefined
  const publish = (phase: JetStreamStatePhase) => {
    publishedPhase = phase
    shown = snapshot(phase)
    const value = config.buildSnapshot(shown)
    const update = pending.then(() => {
      // A close, failure, or disconnect can land while an earlier snapshot is still applying.
      if (phase === 'replaying' || phase === 'resuming') return accept(value)
      const now = publishablePhase()
      if (now === undefined || (phase === 'live' && now !== 'live')) return
      return accept(value)
    })
    pending = update.catch(() => undefined)
    return update
  }

  // Only a rebuild that follows a caught-up session replaces the attempt at once; another one
  // before the rebuild catches up waits and counts as a recovery attempt, so it cannot loop hot.
  let rebuildImmediately = false
  let rebuildUnsettled = false
  const requestRebuild = (immediately = true) => {
    rebuildRequested = true
    rebuildImmediately = immediately
  }
  // A kept cursor the stream can no longer serve, or one from another stream or stream
  // incarnation, rebuilds from the configured start. With `rebuildOnLostCursor`, so does any
  // cursor the session loses later; otherwise only a resumed session's, before it catches up.
  let resumeRebuildable = config.resumeFrom !== undefined
  const transformError = (error: unknown) => {
    // The broker lost the session's cursor, so its state can only be rebuilt from the start.
    const lostCursor =
      isBrokerRestart(error) ||
      (error instanceof JetStreamResumeError &&
        (config.rebuildOnLostCursor || (resumeRebuildable && !hydrated)) &&
        (error.code === 'retention-gap' ||
          error.code === 'checkpoint-epoch-mismatch' ||
          error.code === 'checkpoint-stream-mismatch'))
    if (lostCursor) {
      resumeRebuildable = false
      requestRebuild(!rebuildUnsettled)
      rebuildUnsettled = true
      return new Error(`${(error as Error).message}; rebuilding from the start`, { cause: error })
    }
    return config.transformError ? config.transformError(error, () => requestRebuild()) : error
  }

  let closing = false
  /** The phase to publish now, or nothing once the session is closing or has failed. */
  const publishablePhase = (): JetStreamStatePhase | undefined => {
    if (closing || config.subscriptionOptions.signal?.aborted) return undefined
    const phase = lease.inspect().phase
    if (phase === 'closed' || phase === 'error') return undefined
    return phase === 'live' ? 'live' : 'reconnecting'
  }

  const progressMs = config.replayProgressMs
  const clock = config.scheduler ?? natsailDefaultScheduler
  let progressAt = Number.NEGATIVE_INFINITY
  // Deliveries the current attempt folded; its reply's pending count, less these, remain.
  let attemptDelivered = 0
  /** Publishes replay progress over the last published data, at most once per `progressMs`. */
  const publishProgress = () => {
    if (progressMs === undefined || shown === undefined) return
    const now = clock.now()
    if (now - progressAt < progressMs) return
    progressAt = now
    const base = shown
    const remaining = Math.max(0, lease.inspect().initialPending - attemptDelivered)
    const value = config.buildSnapshot({
      ...base,
      restarts,
      replay: { delivered: replayDelivered, remaining },
    })
    const update = pending.then(() => {
      // Catch-up publishes the built state instead; a close or failure publishes nothing.
      if (hydrated || shown !== base || publishablePhase() === undefined) return
      return accept(value)
    })
    pending = update.catch(() => undefined)
    return update
  }

  let activeBatcher: NatsailBatcher<JetStreamDelivery<Value> | SideEntry> | undefined
  const hydrate = (result: JetStreamCatchUp) =>
    (hydrating ??= (async () => {
      const generation = rebuilds
      await pending
      // A live batch can still be applying; publish its state, not a state it then changes.
      await activeBatcher?.settled()
      if (generation !== rebuilds) return
      // Close, a terminal failure, or another reconnect can land while hydration waits.
      const phase = publishablePhase()
      if (phase === undefined) return
      hydrated = true
      rebuildUnsettled = false
      replayDelivered = result.delivered
      // A live batch can commit while catch-up waits on the replaying snapshot.
      if (result.cursor && (!cursor || result.cursor.sequence > cursor.sequence)) {
        cursor = result.cursor
      }
      if (config.onCatchUp) state = config.onCatchUp(state)
      await publish(phase)
    })())

  const open = () => {
    const rebuilding = rebuildRequested || (rebuilds > 0 && !hydrated)
    if (rebuildRequested) {
      // The last live state stays on screen while the rebuild catches up, as `reconnecting`.
      if (hydrated && publishedPhase !== 'reconnecting') void publish('reconnecting')
      // A fresh checkpoint store makes the next attempt replay from the configured start.
      rebuildRequested = false
      rebuildImmediately = false
      rebuilds += 1
      effectiveOptions = withCheckpoint()
      state = config.initialState()
      hydrated = false
      hydrating = undefined
      cursor = undefined
      replayDelivered = 0
    }
    attemptDelivered = 0
    const batcher: NatsailBatcher<JetStreamDelivery<Value> | SideEntry> = createNatsailBatcher(
      itemPolicy,
      async (items) => {
        let delivered = 0
        // Consecutive deliveries fold as one batch; side values fold between them, in order.
        for (let from = 0; from < items.length;) {
          const item = items[from]!
          if (item instanceof SideEntry) {
            state = await config.applySide!(state, item.value, work)
            from += 1
            continue
          }
          let to = from + 1
          while (to < items.length && !(items[to] instanceof SideEntry)) to += 1
          const deliveries = (
            from === 0 && to === items.length ? items : items.slice(from, to)
          ) as readonly JetStreamDelivery<Value>[]
          state = await config.applyBatch(state, deliveries, work)
          cursor = deliveries.at(-1)!.cursor
          delivered += deliveries.length
          from = to
        }
        if (!hydrated) {
          replayDelivered += delivered
          attemptDelivered += delivered
          if (delivered > 0) await publishProgress()
          return
        }
        const phase = publishablePhase()
        if (phase !== undefined) await publish(phase)
      },
      {
        scheduler: config.scheduler ?? natsailDefaultScheduler,
        telemetry: runtime[NATS_RUNTIME_ADAPTER].telemetry,
        source: 'jetstream',
      }
    )
    activeBatcher = batcher
    const handle = (delivery: JetStreamDelivery<Value>) => batcher.add(delivery)
    // A batch that holds only side values has no delivery to fail, so the attempt learns of its
    // failure from the feed, or from the next flush once the feed has ended.
    let sideFailure: unknown
    const control: JetStreamBatchHandlerControl = {
      flush: async () => {
        await batcher.flush()
        if (sideFailure !== undefined) throw sideFailure
      },
      backpressure: () => batcher.backpressure(),
      pendingItems: () => batcher.pendingItems(),
      barrier: (commit) => batcher.barrier(commit),
      settled: () => batcher.settled(),
      cancel: () => batcher.cancel(),
    }
    const transport = config.transport ?? orderedTransport(runtime, effectiveOptions, true)
    const applySide = config.applySide
    const failSide = (error: unknown, fail: (error: unknown) => void) => {
      if (error instanceof NatsailBatchCancelledError) return
      try {
        markApplicationDeliveryFailure(error)
      } catch (marked) {
        sideFailure ??= marked
        fail(marked)
      }
    }
    // Side values join the attempt's batches, and wait for room in them like deliveries do.
    const attemptTransport: JetStreamTransport = applySide
      ? {
          streamReader: () => transport.streamReader(),
          open: (start, signal) =>
            transport.open(start, signal, (value, fail) => {
              batcher.add(new SideEntry(value)).catch((error: unknown) => failSide(error, fail))
              return batcher.backpressure()
            }),
        }
      : transport
    const subscription = new JetStreamSubscription(
      runtime,
      effectiveOptions,
      handle,
      attemptTransport,
      control,
      transformError
    )
    // The lease's own catch-up settles once, so a rebuild hydrates from its attempt.
    if (rebuilding) void subscription.caughtUp.then(hydrate).catch(() => undefined)
    return subscription
  }
  // A rebuild replaces the failed attempt at once without using a recovery attempt.
  const lease = recoverJetStream(
    runtime,
    effectiveOptions,
    config.recovery,
    open,
    () => rebuildRequested && rebuildImmediately
  )
  // Publish only once validation and the runtime reservation succeeded.
  void publish(building)

  const unsubscribe = lease.subscribe(() => {
    const inspection = lease.inspect()
    const phase = inspection.phase
    restarts = inspection.restarts
    if (!hydrated) return
    if (
      (phase === 'connecting' || phase === 'replaying' || phase === 'reconnecting') &&
      publishedPhase !== 'reconnecting'
    ) {
      void publish('reconnecting')
    } else if (phase === 'live' && publishedPhase === 'reconnecting') {
      void publish('live')
    }
  })

  const caughtUp = lease.caughtUp.then(async (result) => {
    await hydrate(result)
    return result
  })
  const ready = caughtUp.then(() => undefined)
  void ready.catch(() => undefined)
  void lease.closed
    .finally(() => {
      unsubscribe()
      config.subscriptionOptions.signal?.removeEventListener('abort', stopSeeding)
    })
    .catch(() => undefined)

  const stop = () => {
    closing = true
    stopSeeding()
    activeBatcher?.cancel()
    return lease.close()
  }
  // A brokered transport closes its last consumer once the lease has ended, naming why.
  let ending: Promise<void> | undefined
  const end = (reason: 'suspend' | 'close') =>
    (ending ??= config.transport?.end?.(reason) ?? Promise.resolve())
  let suspension: Promise<JetStreamReducerCheckpoint<State> | undefined> | undefined
  const settle = async () => {
    if (suspension) await suspension
    else await end('close')
  }
  const closed = config.transport?.end
    ? lease.closed.then(settle, async (error: unknown) => {
        await settle()
        throw error
      })
    : lease.closed
  void closed.catch(() => undefined)
  const close = () =>
    stop().then(
      () => closed,
      () => closed
    )
  const keep = async (): Promise<JetStreamReducerCheckpoint<State> | undefined> => {
    const phase = lease.inspect().phase
    const ended =
      closing ||
      config.subscriptionOptions.signal?.aborted === true ||
      phase === 'closed' ||
      phase === 'error'
    // A pending rebuild means the state and cursor are the ones being thrown away.
    const discarded = rebuildRequested
    // A partial batch is dropped; its deliveries come again after the kept cursor.
    await stop().catch(() => undefined)
    await activeBatcher?.settled()
    const failed = await lease.closed.then(
      () => false,
      () => true
    )
    if (ended || discarded || failed || rebuildRequested || cursor === undefined) {
      return undefined
    }
    // State and cursor only change together, in a batch or at catch-up.
    const handle = config.transport?.handle?.()
    const checkpoint = { state, cursor, ...(handle === undefined ? {} : { handle }) }
    // The last value matches the checkpoint and is no longer live until a resume is ready.
    try {
      await publish('resuming')
    } catch {
      return undefined
    }
    return checkpoint
  }
  const suspend = () =>
    (suspension ??= keep().then(async (checkpoint) => {
      await end(checkpoint ? 'suspend' : 'close')
      return checkpoint
    }))

  return {
    ready,
    caughtUp,
    closed,
    close,
    ...(config.resumable ? { suspend } : {}),
    inspect: () => lease.inspect(),
    subscribe: (listener) => lease.subscribe(listener),
  } satisfies JetStreamLease<Value>
}

/**
 * Builds initial state silently, publishes it once when replay catches up, and
 * then publishes every serially reduced live state through the shared session.
 * A brokered `transport` replaces `stream`, `filter`, and `start`.
 */
export function createReducingJetStreamSessionSource<Value, State, Side = never>(
  runtime: NatsRuntime,
  options:
    | ReducingJetStreamSessionOptions<Value>
    | BrokeredReducingJetStreamSessionOptions<Value, Side>,
  reducer: JetStreamStateReducer<Value, State, Side>
): ReducingJetStreamSessionSource<Value, State> {
  if (reducer.scope.length === 0) throw new TypeError('JetStream reducer scope must not be empty')
  if ('resume' in options && options.resume) {
    throw new TypeError(
      'A reducing JetStream session cannot resume an event cursor without restoring matching materialized state'
    )
  }
  if (options.recovery) validateRecovery(options.recovery)
  const batchPolicy = reducingBatchPolicy(options)
  const brokered = options.transport
  if (brokered) validateBrokeredJetStreamTransport(brokered)
  validateDecodeFailurePolicy(options.decodeFailurePolicy)
  const {
    batchPolicy: _batchPolicy,
    scheduler,
    workBudget,
    replayProgressMs,
    recovery = {},
    ...targetOptions
  } = options
  if (
    replayProgressMs !== undefined &&
    (!Number.isFinite(replayProgressMs) || replayProgressMs < 0)
  ) {
    throw new TypeError('JetStream replayProgressMs must be a finite non-negative number')
  }
  const subscriptionOptions = isBrokered(targetOptions)
    ? brokeredSubscriptionOptions(targetOptions, 'all')
    : targetOptions
  const reduceSide = reducer.reduceSide

  return (accept, checkpoint) =>
    openBatchReducingSession(
      {
        runtime,
        subscriptionOptions,
        ...(brokered
          ? {
              transport: brokeredJetStreamTransport(
                runtime,
                brokered as BrokeredJetStreamTransport<unknown>,
                {
                  resumedStream: checkpoint?.cursor.stream,
                  resumedHandle: checkpoint?.handle,
                  decodeFailurePolicy: (options as BrokeredJetStreamSubscriptionOptions<Value>)
                    .decodeFailurePolicy,
                }
              ),
            }
          : {}),
        recovery,
        batchPolicy,
        scheduler,
        workBudget,
        resumable: true,
        resumeFrom: checkpoint,
        rebuildOnLostCursor: true,
        ...(replayProgressMs === undefined ? {} : { replayProgressMs }),
        initialState: () => reducer.initial(),
        applyBatch: async (state, deliveries, work) => {
          work?.reset()
          let nextState = state
          for (const delivery of deliveries) {
            nextState = await reducer.reduce(nextState, delivery)
            await work?.checkpoint()
          }
          return nextState
        },
        ...(reduceSide
          ? {
              applySide: async (state: State, side: unknown, work) => {
                const nextState = await reduceSide(state, side as Side)
                await work?.checkpoint()
                return nextState
              },
            }
          : {}),
        buildSnapshot: (base) => base,
      },
      accept
    ) as ResumableJetStreamLease<Value, State>
}

function isBrokered<T extends { readonly transport?: unknown }>(
  options: T
): options is Extract<T, { transport: BrokeredJetStreamTransport<unknown> }> {
  return options.transport !== undefined
}

/** Defines one atomic replay/live reduced state shared by every local projection. */
export function defineReducingJetStreamSession<Value, State, Side = never>(
  runtime: NatsRuntime,
  key: string,
  options: (
    | ReducingJetStreamSessionOptions<Value>
    | BrokeredReducingJetStreamSessionOptions<Value, Side>
  ) & {
    /** `false` keeps this session out of a registry's `retain`. See `SessionDefinition.retain`. */
    readonly retain?: false
  },
  reducer: JetStreamStateReducer<Value, State, Side>
): SessionDefinition<JetStreamStateSnapshot<State>> {
  const { retain, ...sourceOptions } = options
  const effectiveOptions = { ...sourceOptions, recovery: options.recovery ?? {} }
  const target = isBrokered(effectiveOptions)
    ? JSON.stringify({
        kind: 'jetstream-brokered',
        heartbeatMs: validateBrokeredJetStreamTransport(effectiveOptions.transport),
        scope: effectiveOptions.transport.scope,
        decodeFailurePolicy: effectiveOptions.decodeFailurePolicy ?? 'error',
        recovery: recoveryContract(effectiveOptions.recovery),
      })
    : sessionContract(effectiveOptions)
  return defineSession({
    key,
    contract: `${target}|reducer:${reducer.scope}|${reducingBatchContractSuffix(reducingBatchPolicy(options), options.workBudget)}${options.replayProgressMs === undefined ? '' : `|progress:${options.replayProgressMs}`}`,
    source: createReducingJetStreamSessionSource(runtime, effectiveOptions, reducer),
    ...(retain === undefined ? {} : { retain }),
  })
}

/**
 * A `CursorSessionSource` from @natsail/session whose cursor is the stream sequence in `delivery.cursor.sequence`.
 * `'start'` opens the broker with no `afterSequence`.
 */
export type BrokeredJetStreamSessionSource<T> = (
  accept: (value: JetStreamDelivery<T>) => Promise<void>,
  start: SessionSourceStart<number>
) => JetStreamLease<T>

/**
 * Reads deliveries from a broker-created push consumer. Every lease recovers: a delivery gap,
 * missed heartbeats, a reconnect, or a failed `open` closes the consumer and opens a new one
 * after the last delivered sequence, following `recovery`.
 */
export function createBrokeredJetStreamSessionSource<T, Side = never>(
  runtime: NatsRuntime,
  options: BrokeredJetStreamSessionSourceOptions<T, Side>
): BrokeredJetStreamSessionSource<T> {
  validateBrokeredJetStreamTransport(options.transport)
  validateDecodeFailurePolicy(options.decodeFailurePolicy)
  const recovery = options.recovery ?? {}
  validateRecovery(recovery)
  const accept = options.side
  if (accept !== undefined && typeof accept !== 'function') {
    throw new TypeError('A brokered JetStream side option must be a function')
  }
  const side: JetStreamSideSink | undefined = accept
    ? async (value) => {
        try {
          await accept(value as Side)
        } catch (error) {
          markApplicationDeliveryFailure(error)
        }
      }
    : undefined
  return (acceptDelivery, start) => {
    const subscriptionOptions = brokeredSubscriptionOptions(
      options,
      start === 'start' ? 'all' : { after: start.after }
    )
    const transport = brokeredJetStreamTransport(
      runtime,
      options.transport as BrokeredJetStreamTransport<unknown>,
      { decodeFailurePolicy: options.decodeFailurePolicy }
    )
    const attemptTransport: JetStreamTransport = {
      streamReader: () => transport.streamReader(),
      open: (from, signal) => transport.open(from, signal, side),
    }
    const lease = recoverJetStream(
      runtime,
      subscriptionOptions,
      recovery,
      () =>
        new JetStreamSubscription(runtime, subscriptionOptions, acceptDelivery, attemptTransport)
    )
    return endingWithLease(lease, transport)
  }
}

/** Closes the brokered lease's last consumer before the lease reports that it closed. */
function endingWithLease<T>(
  lease: JetStreamLease<T>,
  transport: BrokeredLeaseTransport
): JetStreamLease<T> {
  const closed = lease.closed.then(
    () => transport.end('close'),
    async (error: unknown) => {
      await transport.end('close')
      throw error
    }
  )
  void closed.catch(() => undefined)
  return {
    ready: lease.ready,
    caughtUp: lease.caughtUp,
    closed,
    close: () =>
      lease.close().then(
        () => closed,
        () => closed
      ),
    inspect: () => lease.inspect(),
    subscribe: (listener) => lease.subscribe(listener),
  }
}

/** Names brokered sessions in diagnostics and their in-memory checkpoints. */
const BROKERED_STREAM_LABEL = 'brokered'

function brokeredSubscriptionOptions<T>(
  options: BrokeredJetStreamSubscriptionOptions<T, unknown>,
  start: JetStreamStart
): JetStreamSubscriptionOptions<T> {
  return {
    stream: BROKERED_STREAM_LABEL,
    filter: [],
    start,
    codec: options.codec,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(options.decodeFailurePolicy === undefined
      ? {}
      : { decodeFailurePolicy: options.decodeFailurePolicy }),
    // Recovery attempts reopen after the last delivered sequence.
    resume: { key: 'logical-session', store: createMemoryCheckpointStore() },
  }
}
