import {
  AckPolicy,
  DeliverPolicy,
  jetstreamManager,
  ReplayPolicy,
  type ConsumerAPI,
  type ConsumerConfig,
  type ConsumerInfo,
  type ConsumerResetResponse,
  type JetStreamManager,
} from '@nats-io/jetstream'

import { type NatsConnection, type NatsRuntime } from '@natsail/core'

export type JetStreamProcessorStart = 'all' | 'new' | { after: number }

export type JetStreamProcessorConsumer =
  | { mode: 'bind'; name: string }
  | { mode: 'ensure'; name: string }
  | { mode: 'owned'; name: string }

export type JetStreamProcessorDriftPolicy = 'error' | 'update-editable' | 'recreate-owned'

export interface JetStreamProcessorAdminOptions {
  stream: string
  consumer: JetStreamProcessorConsumer
  filter: string | readonly string[]
  start: JetStreamProcessorStart
  /** Server wait before an unacknowledged delivery becomes eligible for redelivery. */
  ackWaitMs?: number
  /** Ordered redelivery delays. The first delay is also the effective acknowledgement wait. */
  backoffMs?: readonly number[]
  maxDeliver?: number
  maxAckPending?: number
  /** Consumer metadata. Keys beginning with `_nats` and NATSail's ownership and resume keys are reserved. */
  metadata?: Readonly<Record<string, string>>
  /** Percentage of acknowledgements sampled by the server, from 0 through 100. */
  ackSamplePercent?: number
  /** Consumer replica count. */
  replicas?: number
  /** Keeps consumer state in memory instead of inheriting the stream storage. */
  memoryStorage?: boolean
  replayPolicy?: ReplayPolicy
  /** Action when the named consumer's active configuration differs from the requested contract. */
  driftPolicy?: JetStreamProcessorDriftPolicy
}

const ownedMetadataKey = 'natsail.io/processor-owner'
/** Boundary an owned consumer was recreated from; lets a later controller adopt its start. */
const resumeAfterMetadataKey = 'natsail.io/processor-resume-after'
const reservedMetadataKeys: ReadonlySet<string> = new Set([
  ownedMetadataKey,
  resumeAfterMetadataKey,
])
const ownedMetadataValue = 'natsail'

export type JetStreamProcessorEditableField =
  | 'filters'
  | 'ackWaitMs'
  | 'backoffMs'
  | 'maxDeliver'
  | 'maxAckPending'
  | 'metadata'
  | 'ackSamplePercent'
  | 'replicas'

export type JetStreamProcessorImmutableField =
  | 'durableName'
  | 'deliveryKind'
  | 'ackPolicy'
  | 'deliverPolicy'
  | 'startSequence'
  | 'replayPolicy'
  | 'memoryStorage'

export interface JetStreamProcessorNormalizedConfig {
  readonly durableName: string
  readonly deliveryKind: 'pull' | 'push'
  readonly ackPolicy: string
  readonly deliverPolicy: string
  readonly startSequence?: number
  readonly replayPolicy: string
  readonly filters: readonly string[]
  readonly ackWaitMs?: number
  readonly backoffMs?: readonly number[]
  readonly maxDeliver?: number
  readonly maxAckPending?: number
  readonly metadata?: Readonly<Record<string, string>>
  readonly ackSamplePercent?: number
  readonly replicas?: number
  readonly memoryStorage?: boolean
}

export interface JetStreamProcessorSequenceInspection {
  readonly consumer: number
  readonly stream: number
}

export interface JetStreamProcessorConsumerStateInspection {
  readonly pendingAcknowledgements: number
  readonly pendingMessages: number
  readonly delivered: JetStreamProcessorSequenceInspection
  readonly acknowledged: JetStreamProcessorSequenceInspection
  readonly redeliveries: number
  readonly paused: boolean
}

export interface JetStreamProcessorReconciliationInspection {
  readonly stream: string
  readonly consumer: {
    readonly name: string
    readonly mode: JetStreamProcessorConsumer['mode']
    readonly owned: boolean
  }
  readonly desired: JetStreamProcessorNormalizedConfig
  readonly active?: JetStreamProcessorNormalizedConfig
  readonly state?: JetStreamProcessorConsumerStateInspection
  readonly lastReconciliation?: JetStreamProcessorReconciliationResult
}

interface JetStreamProcessorReconciliationBase {
  readonly policy: JetStreamProcessorDriftPolicy
  readonly editableDrift: readonly JetStreamProcessorEditableField[]
  readonly immutableDrift: readonly JetStreamProcessorImmutableField[]
  readonly before?: JetStreamProcessorNormalizedConfig
  readonly after?: JetStreamProcessorNormalizedConfig
  /** First stream sequence eligible after recreation (the prior acknowledgement floor plus one). */
  readonly deliveryBoundary?: number
}

export type JetStreamProcessorReconciliationResult =
  | (JetStreamProcessorReconciliationBase & { readonly status: 'unchanged' })
  | (JetStreamProcessorReconciliationBase & { readonly status: 'created' })
  | (JetStreamProcessorReconciliationBase & { readonly status: 'updated' })
  | (JetStreamProcessorReconciliationBase & { readonly status: 'recreated' })
  | (JetStreamProcessorReconciliationBase & {
      readonly status: 'rejected'
      readonly reason: 'missing' | 'drift' | 'ownership'
    })

export type JetStreamProcessorConfigurationErrorCode =
  | 'consumer-missing'
  | 'reconciliation-rejected'
  | 'ownership-required'
  | 'unsupported-server'

export class JetStreamProcessorConfigurationError extends Error {
  readonly name: string = 'JetStreamProcessorConfigurationError'

  constructor(
    readonly code: JetStreamProcessorConfigurationErrorCode,
    message: string
  ) {
    super(message)
  }
}

export class JetStreamProcessorReconciliationError extends JetStreamProcessorConfigurationError {
  override readonly name = 'JetStreamProcessorReconciliationError'

  constructor(
    readonly result: Extract<JetStreamProcessorReconciliationResult, { status: 'rejected' }>
  ) {
    super(
      result.reason === 'missing'
        ? 'consumer-missing'
        : result.reason === 'ownership'
          ? 'ownership-required'
          : 'reconciliation-rejected',
      result.reason === 'missing'
        ? 'The requested JetStream processor consumer does not exist'
        : result.reason === 'ownership'
          ? 'This JetStream processor operation requires an owned consumer'
          : `JetStream processor configuration drift was rejected by policy ${result.policy}`
    )
  }
}

export interface JetStreamProcessorController {
  /** Returns the latest cached management view without performing I/O. */
  inspect(): JetStreamProcessorReconciliationInspection
  /** Refreshes the authoritative server view. */
  refresh(): Promise<JetStreamProcessorReconciliationInspection>
  /** Creates, validates, updates, or safely recreates the consumer according to its mode and policy. */
  reconcile(): Promise<JetStreamProcessorReconciliationResult>
  pause(until: Date): Promise<JetStreamProcessorPauseResult>
  resume(): Promise<JetStreamProcessorResumeResult>
  /** Resets an owned consumer to resume delivery after `options.after`. */
  reset(options: JetStreamProcessorResetOptions): Promise<JetStreamProcessorResetResult>
  /** Deletes only package-owned consumers. The ownership guard is enforced at runtime. */
  delete(): Promise<JetStreamProcessorDeleteResult>
}

export interface JetStreamProcessorResetOptions {
  /** Stream sequence after which delivery resumes (next delivered sequence is `after + 1`). */
  readonly after: number
  /** Optional cancellation signal for this reset operation. */
  readonly signal?: AbortSignal
}

export interface JetStreamProcessorResetResult {
  readonly status: 'reset'
  readonly after: number
  readonly resetSequence: number
  readonly inspection: JetStreamProcessorReconciliationInspection
}

export interface JetStreamProcessorPauseResult {
  readonly status: 'paused'
  readonly until: string
  readonly inspection: JetStreamProcessorReconciliationInspection
}

export interface JetStreamProcessorResumeResult {
  readonly status: 'resumed'
  readonly inspection: JetStreamProcessorReconciliationInspection
}

export interface JetStreamProcessorDeleteResult {
  readonly status: 'deleted'
}

interface JetStreamProcessorReconcileContext {
  /** Safe local acknowledgement boundary used when a deleted owned consumer must be recreated. */
  resumeAfter?: number | undefined
}

function millisecondsToNanos(value: number): number {
  const nanos = value * 1_000_000
  if (!Number.isSafeInteger(nanos)) {
    throw new RangeError('JetStream millisecond duration is too large')
  }
  return nanos
}

function nanosToMilliseconds(value: number | undefined): number | undefined {
  return value === undefined ? undefined : value / 1_000_000
}

function normalizedFilters(filter: string | readonly string[]): readonly string[] {
  return (typeof filter === 'string' ? [filter] : [...filter]).sort()
}

function normalizedMetadata(
  metadata: Readonly<Record<string, string>> | undefined
): Readonly<Record<string, string>> | undefined {
  if (metadata === undefined) return undefined
  return Object.fromEntries(
    Object.entries(metadata)
      .filter(([key]) => !key.startsWith('_nats'))
      .sort(([left], [right]) => left.localeCompare(right))
  )
}

function desiredPolicy(options: JetStreamProcessorAdminOptions): JetStreamProcessorDriftPolicy {
  return (
    options.driftPolicy ??
    (options.consumer.mode === 'bind'
      ? 'error'
      : options.consumer.mode === 'ensure'
        ? 'update-editable'
        : 'recreate-owned')
  )
}

export function validateJetStreamProcessorAdminOptions(
  options: JetStreamProcessorAdminOptions
): void {
  if (options.stream.trim().length === 0) {
    throw new TypeError('JetStream processor stream must not be empty')
  }
  if (options.consumer.name.trim().length === 0) {
    throw new TypeError('JetStream processor consumer name must not be empty')
  }
  const consumerModes: readonly JetStreamProcessorConsumer['mode'][] = ['bind', 'ensure', 'owned']
  if (!consumerModes.includes(options.consumer.mode)) {
    throw new TypeError('JetStream processor consumer.mode must be bind, ensure, or owned')
  }
  const filters = typeof options.filter === 'string' ? [options.filter] : options.filter
  if (filters.length === 0 || filters.some((filter) => filter.trim().length === 0)) {
    throw new TypeError('JetStream processor filter must contain at least one subject')
  }
  if (options.start !== 'all' && options.start !== 'new' && typeof options.start !== 'object') {
    throw new TypeError('JetStream processor start must be all, new, or an after sequence')
  }
  if (
    typeof options.start === 'object' &&
    (options.start === null ||
      !Number.isSafeInteger(options.start.after) ||
      options.start.after < 0 ||
      options.start.after === Number.MAX_SAFE_INTEGER)
  ) {
    throw new RangeError(
      'JetStream processor start.after must be a non-negative safe integer with room for the next sequence'
    )
  }
  if (
    options.ackWaitMs !== undefined &&
    (!Number.isSafeInteger(options.ackWaitMs) || options.ackWaitMs <= 0)
  ) {
    throw new RangeError('JetStream processor ackWaitMs must be a positive integer')
  }
  if (options.ackWaitMs !== undefined) millisecondsToNanos(options.ackWaitMs)
  if (options.backoffMs !== undefined) {
    if (
      options.backoffMs.length === 0 ||
      options.backoffMs.some((delay) => !Number.isSafeInteger(delay) || delay <= 0)
    ) {
      throw new RangeError('JetStream processor backoffMs must contain positive integers')
    }
    for (let index = 1; index < options.backoffMs.length; index += 1) {
      if (options.backoffMs[index]! < options.backoffMs[index - 1]!) {
        throw new RangeError('JetStream processor backoffMs must be ordered')
      }
    }
    for (const delay of options.backoffMs) millisecondsToNanos(delay)
    if (options.ackWaitMs !== undefined && options.ackWaitMs !== options.backoffMs[0]) {
      throw new RangeError('JetStream processor ackWaitMs must equal the first backoffMs delay')
    }
  }
  if (
    options.maxDeliver !== undefined &&
    options.maxDeliver !== -1 &&
    (!Number.isSafeInteger(options.maxDeliver) || options.maxDeliver <= 0)
  ) {
    throw new RangeError('JetStream processor maxDeliver must be -1 or a positive integer')
  }
  if (
    options.backoffMs !== undefined &&
    options.maxDeliver !== undefined &&
    options.maxDeliver !== -1 &&
    options.backoffMs.length > options.maxDeliver
  ) {
    throw new RangeError('JetStream processor backoffMs length must not exceed maxDeliver')
  }
  if (
    options.maxAckPending !== undefined &&
    (!Number.isSafeInteger(options.maxAckPending) || options.maxAckPending <= 0)
  ) {
    throw new RangeError('JetStream processor maxAckPending must be a positive integer')
  }
  if (
    options.ackSamplePercent !== undefined &&
    (!Number.isInteger(options.ackSamplePercent) ||
      options.ackSamplePercent < 0 ||
      options.ackSamplePercent > 100)
  ) {
    throw new RangeError('JetStream processor ackSamplePercent must be an integer from 0 to 100')
  }
  if (
    options.replicas !== undefined &&
    (!Number.isSafeInteger(options.replicas) || options.replicas <= 0)
  ) {
    throw new RangeError('JetStream processor replicas must be a positive integer')
  }
  if (options.memoryStorage !== undefined && typeof options.memoryStorage !== 'boolean') {
    throw new TypeError('JetStream processor memoryStorage must be a boolean')
  }
  if (options.metadata !== undefined) {
    for (const [key, value] of Object.entries(options.metadata)) {
      if (
        key.trim().length === 0 ||
        key.startsWith('_nats') ||
        reservedMetadataKeys.has(key) ||
        typeof value !== 'string'
      ) {
        throw new TypeError(
          'JetStream processor metadata must use non-empty, non-reserved keys and string values'
        )
      }
    }
  }
  if (
    options.replayPolicy !== undefined &&
    options.replayPolicy !== ReplayPolicy.Instant &&
    options.replayPolicy !== ReplayPolicy.Original
  ) {
    throw new TypeError('JetStream processor replayPolicy must be Instant or Original')
  }
  const policies: readonly JetStreamProcessorDriftPolicy[] = [
    'error',
    'update-editable',
    'recreate-owned',
  ]
  if (options.driftPolicy !== undefined && !policies.includes(options.driftPolicy)) {
    throw new TypeError(
      'JetStream processor driftPolicy must be error, update-editable, or recreate-owned'
    )
  }
  const policy = desiredPolicy(options)
  if (options.consumer.mode === 'bind' && policy !== 'error') {
    throw new TypeError('A bound JetStream processor only supports driftPolicy error')
  }
  if (options.consumer.mode === 'ensure' && policy === 'recreate-owned') {
    throw new TypeError('An ensured JetStream processor cannot use driftPolicy recreate-owned')
  }
}

type JetStreamProcessorField = JetStreamProcessorEditableField | JetStreamProcessorImmutableField

interface ConsumerFieldSpec<V> {
  readonly mutability: 'editable' | 'immutable'
  /** Whether drift is checked; optional fields count only when the caller supplies them. */
  requested(options: JetStreamProcessorAdminOptions): boolean
  desired(options: JetStreamProcessorAdminOptions, start: JetStreamProcessorStart): V | undefined
  active(info: ConsumerInfo): V | undefined
  write(value: V, config: Partial<ConsumerConfig>): void
}

const always = (): boolean => true

const fields: {
  readonly [F in JetStreamProcessorField]: ConsumerFieldSpec<
    NonNullable<JetStreamProcessorNormalizedConfig[F]>
  > & {
    readonly mutability: F extends JetStreamProcessorEditableField ? 'editable' : 'immutable'
  }
} = {
  durableName: {
    mutability: 'immutable',
    requested: always,
    desired: (options) => options.consumer.name,
    active: (info) => info.config.durable_name ?? info.config.name ?? info.name,
    write: (value, config) => {
      config.durable_name = value
    },
  },
  deliveryKind: {
    mutability: 'immutable',
    requested: always,
    desired: () => 'pull',
    active: (info) => (info.config.deliver_subject ? 'push' : 'pull'),
    write: () => undefined,
  },
  ackPolicy: {
    mutability: 'immutable',
    requested: always,
    desired: () => AckPolicy.Explicit,
    active: (info) => info.config.ack_policy,
    write: (value, config) => {
      config.ack_policy = value as AckPolicy
    },
  },
  deliverPolicy: {
    mutability: 'immutable',
    requested: always,
    desired: (_options, start) =>
      start === 'all'
        ? DeliverPolicy.All
        : start === 'new'
          ? DeliverPolicy.New
          : DeliverPolicy.StartSequence,
    active: (info) => info.config.deliver_policy,
    write: (value, config) => {
      config.deliver_policy = value as DeliverPolicy
    },
  },
  startSequence: {
    mutability: 'immutable',
    requested: always,
    desired: (_options, start) => (typeof start === 'object' ? start.after + 1 : undefined),
    active: (info) => info.config.opt_start_seq,
    write: (value, config) => {
      config.opt_start_seq = value
    },
  },
  replayPolicy: {
    mutability: 'immutable',
    requested: (options) => options.replayPolicy !== undefined,
    desired: (options) => options.replayPolicy ?? ReplayPolicy.Instant,
    active: (info) => info.config.replay_policy,
    write: (value, config) => {
      config.replay_policy = value as ReplayPolicy
    },
  },
  memoryStorage: {
    mutability: 'immutable',
    requested: (options) => options.memoryStorage !== undefined,
    desired: (options) => options.memoryStorage,
    // The server omits mem_storage for file-backed consumers.
    active: (info) => info.config.mem_storage ?? false,
    write: (value, config) => {
      config.mem_storage = value
    },
  },
  filters: {
    mutability: 'editable',
    requested: always,
    desired: (options) => normalizedFilters(options.filter),
    active: (info) =>
      [
        ...(info.config.filter_subject ? [info.config.filter_subject] : []),
        ...(info.config.filter_subjects ?? []),
      ].sort(),
    write: (value, config) => {
      if (value.length === 1) config.filter_subject = value[0]!
      else config.filter_subjects = [...value]
    },
  },
  ackWaitMs: {
    mutability: 'editable',
    requested: (options) => options.ackWaitMs !== undefined || options.backoffMs !== undefined,
    desired: (options) => options.ackWaitMs ?? options.backoffMs?.[0],
    active: (info) => nanosToMilliseconds(info.config.ack_wait),
    write: (value, config) => {
      config.ack_wait = millisecondsToNanos(value)
    },
  },
  backoffMs: {
    mutability: 'editable',
    requested: (options) => options.backoffMs !== undefined,
    desired: (options) => (options.backoffMs === undefined ? undefined : [...options.backoffMs]),
    active: (info) => info.config.backoff?.map((delay) => nanosToMilliseconds(delay)!),
    write: (value, config) => {
      config.backoff = value.map(millisecondsToNanos)
    },
  },
  maxDeliver: {
    mutability: 'editable',
    requested: (options) => options.maxDeliver !== undefined,
    desired: (options) => options.maxDeliver,
    active: (info) => info.config.max_deliver,
    write: (value, config) => {
      config.max_deliver = value
    },
  },
  maxAckPending: {
    mutability: 'editable',
    requested: (options) => options.maxAckPending !== undefined,
    desired: (options) => options.maxAckPending,
    active: (info) => info.config.max_ack_pending,
    write: (value, config) => {
      config.max_ack_pending = value
    },
  },
  metadata: {
    mutability: 'editable',
    requested: (options) => options.metadata !== undefined || options.consumer.mode === 'owned',
    desired: (options, start) =>
      options.consumer.mode === 'owned'
        ? normalizedMetadata({
            ...options.metadata,
            [ownedMetadataKey]: ownedMetadataValue,
            ...(typeof start === 'object' && start.after !== configuredBoundary(options.start)
              ? { [resumeAfterMetadataKey]: String(start.after) }
              : {}),
          })
        : normalizedMetadata(options.metadata),
    active: (info) => normalizedMetadata(info.config.metadata),
    write: (value, config) => {
      config.metadata = { ...value }
    },
  },
  ackSamplePercent: {
    mutability: 'editable',
    requested: (options) => options.ackSamplePercent !== undefined,
    desired: (options) => options.ackSamplePercent,
    active: (info) => {
      const sample = info.config.sample_freq?.replace('%', '')
      const parsed = sample === undefined ? undefined : Number(sample)
      return parsed === undefined || Number.isNaN(parsed) ? undefined : parsed
    },
    write: (value, config) => {
      config.sample_freq = `${value}%`
    },
  },
  replicas: {
    mutability: 'editable',
    requested: (options) => options.replicas !== undefined,
    desired: (options) => options.replicas,
    active: (info) => info.config.num_replicas,
    write: (value, config) => {
      config.num_replicas = value
    },
  },
}

const fieldNames = Object.keys(fields) as readonly JetStreamProcessorField[]

function isEditable(field: JetStreamProcessorField): field is JetStreamProcessorEditableField {
  return fields[field].mutability === 'editable'
}

function isImmutable(field: JetStreamProcessorField): field is JetStreamProcessorImmutableField {
  return fields[field].mutability === 'immutable'
}

function normalizedConfig(
  read: (spec: ConsumerFieldSpec<unknown>) => unknown
): JetStreamProcessorNormalizedConfig {
  const config: Record<string, unknown> = {}
  for (const field of fieldNames) {
    const value = read(fields[field])
    if (value !== undefined) config[field] = value
  }
  return config as unknown as JetStreamProcessorNormalizedConfig
}

function normalizeJetStreamProcessorDesired(
  options: JetStreamProcessorAdminOptions,
  start: JetStreamProcessorStart
): JetStreamProcessorNormalizedConfig {
  return normalizedConfig((spec) => spec.desired(options, start))
}

function normalizeJetStreamProcessorActive(info: ConsumerInfo): JetStreamProcessorNormalizedConfig {
  return normalizedConfig((spec) => spec.active(info))
}

export function inspectJetStreamProcessorConsumerState(
  info: ConsumerInfo
): JetStreamProcessorConsumerStateInspection {
  const partial = info as ConsumerInfo & {
    delivered?: Partial<ConsumerInfo['delivered']>
    ack_floor?: Partial<ConsumerInfo['ack_floor']>
    num_ack_pending?: number
    num_pending?: number
    num_redelivered?: number
  }
  return {
    pendingAcknowledgements: partial.num_ack_pending ?? 0,
    pendingMessages: partial.num_pending ?? 0,
    delivered: {
      consumer: partial.delivered?.consumer_seq ?? 0,
      stream: partial.delivered?.stream_seq ?? 0,
    },
    acknowledged: {
      consumer: partial.ack_floor?.consumer_seq ?? 0,
      stream: partial.ack_floor?.stream_seq ?? 0,
    },
    redeliveries: partial.num_redelivered ?? 0,
    paused: info.paused ?? false,
  }
}

function same(left: unknown, right: unknown): boolean {
  return JSON.stringify(left) === JSON.stringify(right)
}

function classifyJetStreamProcessorDrift(
  options: JetStreamProcessorAdminOptions,
  desired: JetStreamProcessorNormalizedConfig,
  active: JetStreamProcessorNormalizedConfig
): {
  readonly editable: readonly JetStreamProcessorEditableField[]
  readonly immutable: readonly JetStreamProcessorImmutableField[]
} {
  const drifted = fieldNames.filter(
    (field) => fields[field].requested(options) && !same(desired[field], active[field])
  )
  return { editable: drifted.filter(isEditable), immutable: drifted.filter(isImmutable) }
}

function writeConsumerFields(
  desired: JetStreamProcessorNormalizedConfig,
  selected: readonly JetStreamProcessorField[]
): Partial<ConsumerConfig> {
  const config: Partial<ConsumerConfig> = {}
  for (const field of selected) {
    const value = desired[field]
    if (value !== undefined) (fields[field] as ConsumerFieldSpec<unknown>).write(value, config)
  }
  return config
}

function jetStreamProcessorConsumerConfig(
  desired: JetStreamProcessorNormalizedConfig
): ConsumerConfig {
  return writeConsumerFields(desired, fieldNames) as ConsumerConfig
}

function isInvalidResetError(error: unknown): error is Error {
  if (typeof error !== 'object' || error === null) return false
  const candidate = error as { code?: unknown; api_error?: { err_code?: unknown } }
  return candidate.code === 10_204 || candidate.api_error?.err_code === 10_204
}

interface Deferred<T> {
  readonly promise: Promise<T>
  readonly resolve: (value: T | PromiseLike<T>) => void
  readonly reject: (reason?: unknown) => void
}

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted', 'AbortError')
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal)
}

async function raceWithAbort<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (!signal) return promise
  throwIfAborted(signal)
  let onAbort!: () => void
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_resolve, reject) => {
        onAbort = () => reject(abortReason(signal))
        signal.addEventListener('abort', onAbort, { once: true })
      }),
    ])
  } finally {
    signal.removeEventListener('abort', onAbort)
  }
}

/** @internal Live processor target coordinated around consumer resets. */
export interface JetStreamProcessorResetTarget {
  /**
   * Stops pulling and resolves once no delivery is in flight: `true` when it closed a live
   * pull, whose prefetched messages the server still holds as pending.
   */
  pauseForReset(): Promise<boolean>
  finishResetPause(): void
  applyReset(after: number, info: ConsumerInfo): void
  /** Stops advancing the recovery boundary past messages a failed reset left pending. */
  holdRecoveryBoundary(): void
}

/**
 * Gives one operation at a time a turn on a `(runtime, stream, consumer)`:
 * resets, and processor startup reconciliation.
 */
export class ConsumerResetCoordinator {
  private tail: Promise<void> = Promise.resolve()
  private turns = 0
  readonly processors = new Set<JetStreamProcessorResetTarget>()
  readonly resetListeners = new Set<(after: number) => void>()

  constructor(private readonly onEmpty: () => void) {}

  register<T>(set: Set<T>, item: T): () => void {
    set.add(item)
    return () => {
      set.delete(item)
      this.cleanupIfIdle()
    }
  }

  async acquire(signal: AbortSignal | undefined): Promise<() => void> {
    const previous = this.tail
    const current = deferred<void>()
    this.tail = current.promise
    this.turns += 1
    const release = () => {
      this.turns -= 1
      current.resolve()
      this.cleanupIfIdle()
    }
    try {
      await raceWithAbort(previous, signal)
    } catch (error) {
      // An abandoned turn still passes the queue on in order.
      void previous.then(release)
      throw error
    }
    return release
  }

  private cleanupIfIdle(): void {
    if (this.turns === 0 && this.processors.size === 0 && this.resetListeners.size === 0) {
      this.onEmpty()
    }
  }
}

const resetCoordinators = new WeakMap<NatsRuntime, Map<string, ConsumerResetCoordinator>>()

/** @internal Returns the coordinator for one consumer, creating it on first use. */
export function jetStreamResetCoordinator(
  runtime: NatsRuntime,
  stream: string,
  consumerName: string
): ConsumerResetCoordinator {
  let byConsumer = resetCoordinators.get(runtime)
  if (!byConsumer) {
    byConsumer = new Map()
    resetCoordinators.set(runtime, byConsumer)
  }
  const key = JSON.stringify([stream, consumerName])
  let coordinator = byConsumer.get(key)
  if (!coordinator) {
    coordinator = new ConsumerResetCoordinator(() => {
      if (byConsumer.get(key) === coordinator) byConsumer.delete(key)
    })
    byConsumer.set(key, coordinator)
  }
  return coordinator
}

/**
 * Runs one reset in the consumer's turn. Every check runs before any processor stops pulling.
 * If the reset fails after a pause closed a live pull, the consumer restarts at its
 * acknowledgement floor so the dropped prefetched messages are redelivered; if that fails
 * too, those processors keep their recovery boundaries below the stranded messages. An
 * abort while processors pause rejects at once and hands that cleanup to `linger`.
 */
async function runConsumerReset(
  coordinator: ConsumerResetCoordinator,
  signal: AbortSignal | undefined,
  after: number,
  validate: () => Promise<void>,
  reset: (sequence?: number) => Promise<ConsumerResetResponse>,
  linger: (cleanup: Promise<void>) => void
): Promise<ConsumerResetResponse> {
  const release = await coordinator.acquire(signal)
  let paused: JetStreamProcessorResetTarget[] = []
  let pauses: Promise<boolean>[] = []
  const apply = (resetAfter: number, info: ConsumerInfo) => {
    for (const processor of coordinator.processors) processor.applyReset(resetAfter, info)
    for (const listener of coordinator.resetListeners) listener(resetAfter)
  }
  const recover = async () => {
    const results = await Promise.allSettled(pauses)
    const stranded = paused.filter((_, index) => {
      const result = results[index]!
      return result.status === 'fulfilled' && result.value
    })
    if (stranded.length > 0) {
      try {
        const info = await reset()
        apply(info.reset_seq - 1, info)
      } catch {
        for (const processor of stranded) processor.holdRecoveryBoundary()
      }
    }
    for (const processor of paused) processor.finishResetPause()
    release()
  }
  let lingering = false
  try {
    await raceWithAbort(validate(), signal)
    paused = [...coordinator.processors]
    pauses = paused.map((processor) => processor.pauseForReset())
    const allPaused = Promise.all(pauses)
    void allPaused.catch(() => undefined)
    try {
      await raceWithAbort(allPaused, signal)
    } catch (error) {
      if (signal?.aborted) {
        lingering = true
        linger(recover())
      }
      throw error
    }
    throwIfAborted(signal)
    const info = await reset(after + 1)
    apply(after, info)
    for (const processor of paused) processor.finishResetPause()
    release()
    return info
  } catch (error) {
    if (!lingering) await recover()
    throw error
  }
}

function supportsConsumerReset(version: string | undefined): boolean {
  if (version === undefined) return true
  const [major = 0, minor = 0] = version.split('.').map(Number)
  return major > 2 || (major === 2 && minor >= 14)
}

function isMissingConsumer(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false
  const candidate = error as {
    name?: unknown
    code?: unknown
    status?: unknown
    api_error?: { code?: unknown; err_code?: unknown }
  }
  return (
    candidate.name === 'ConsumerNotFoundError' ||
    candidate.code === 10_014 ||
    candidate.code === '404' ||
    candidate.code === 404 ||
    candidate.api_error?.err_code === 10_014 ||
    (candidate.status === 404 && candidate.name === 'ConsumerNotFoundError')
  )
}

function deliverySequenceAfter(boundary: number): number {
  if (!Number.isSafeInteger(boundary) || boundary < 0 || boundary === Number.MAX_SAFE_INTEGER) {
    throw new JetStreamProcessorConfigurationError(
      'reconciliation-rejected',
      'The JetStream acknowledgement boundary cannot be represented safely'
    )
  }
  return boundary + 1
}

/** Restores the replaced consumer: unchanged when its own start is the boundary, else marked. */
function rollbackConfigAtBoundary(info: ConsumerInfo, boundary: number): ConsumerConfig {
  const config = info.config
  if (config.deliver_policy !== DeliverPolicy.New && startBoundary(info) === boundary) return config
  const { opt_start_seq: _startSequence, opt_start_time: _startTime, ...retained } = config
  return {
    ...retained,
    deliver_policy: DeliverPolicy.StartSequence,
    opt_start_seq: deliverySequenceAfter(boundary),
    metadata: { ...config.metadata, [resumeAfterMetadataKey]: String(boundary) },
  }
}

/** Last stream sequence a replacement consumer may skip without losing unacknowledged work. */
export function recoveryBoundary(info: ConsumerInfo): number | undefined {
  const acknowledged = inspectJetStreamProcessorConsumerState(info).acknowledged.stream
  return acknowledged > 0 ? acknowledged : startBoundary(info)
}

/** Sequence just before the consumer's first eligible message, ignoring acknowledgement progress. */
function startBoundary(info: ConsumerInfo): number | undefined {
  const { deliver_policy: policy, opt_start_seq: startSequence } = info.config
  if (policy === DeliverPolicy.StartSequence) {
    return startSequence !== undefined && startSequence > 0 ? startSequence - 1 : undefined
  }
  if (policy === DeliverPolicy.New) {
    const state = inspectJetStreamProcessorConsumerState(info)
    // The creation tail is observable only until the first delivery.
    return state.delivered.consumer === 0 && state.pendingAcknowledgements === 0
      ? state.delivered.stream
      : undefined
  }
  return policy === DeliverPolicy.All ? 0 : undefined
}

/** The boundary implied by the configured start, when the start itself fixes one. */
function configuredBoundary(start: JetStreamProcessorStart): number | undefined {
  return start === 'all' ? 0 : start === 'new' ? undefined : start.after
}

function snapshotAdminOptions(
  options: JetStreamProcessorAdminOptions
): JetStreamProcessorAdminOptions {
  const { start, filter, backoffMs, metadata } = options
  return {
    ...options,
    consumer: { ...options.consumer },
    filter: typeof filter === 'string' ? filter : [...filter],
    start: typeof start === 'object' && start !== null ? { ...start } : start,
    ...(backoffMs === undefined ? {} : { backoffMs: [...backoffMs] }),
    ...(metadata === undefined ? {} : { metadata: { ...metadata } }),
  }
}

/**
 * Reconciles, inspects, and deletes one processor consumer. Running processors need only
 * this; the public controller adds the operator actions, so processors do not bundle them.
 */
class ProcessorController {
  private tail: Promise<void> = Promise.resolve()
  protected consumerConnection?: NatsConnection
  private managerApi?: JetStreamManager
  private active: JetStreamProcessorNormalizedConfig | undefined
  /** Creation time of the consumer instance `active` describes. */
  private activeCreated: string | undefined
  private state: JetStreamProcessorConsumerStateInspection | undefined
  private lastReconciliation?: JetStreamProcessorReconciliationResult
  private desired: JetStreamProcessorNormalizedConfig
  private desiredStart: JetStreamProcessorStart
  /** Boundary of an owned consumer this controller deleted but could not replace. */
  private replacementBoundary: number | undefined

  constructor(
    protected readonly runtime: NatsRuntime,
    protected readonly options: JetStreamProcessorAdminOptions,
    private readonly context: JetStreamProcessorReconcileContext,
    private readonly tracksRecoveryBoundary: boolean
  ) {
    this.desiredStart = options.start
    this.desired = normalizeJetStreamProcessorDesired(options, options.start)
  }

  inspect(): JetStreamProcessorReconciliationInspection {
    return structuredClone({
      stream: this.options.stream,
      consumer: {
        name: this.options.consumer.name,
        mode: this.options.consumer.mode,
        owned: this.options.consumer.mode === 'owned',
      },
      desired: this.desired,
      ...(this.active === undefined ? {} : { active: this.active }),
      ...(this.state === undefined ? {} : { state: this.state }),
      ...(this.lastReconciliation === undefined
        ? {}
        : { lastReconciliation: this.lastReconciliation }),
    })
  }

  reconcile(): Promise<JetStreamProcessorReconciliationResult> {
    return this.serialize(async () => {
      const consumers = await this.consumers()
      const result = await this.reconcileWith(consumers)
      this.lastReconciliation = result
      return structuredClone(result)
    })
  }

  delete(): Promise<JetStreamProcessorDeleteResult> {
    if (this.options.consumer.mode !== 'owned') {
      return Promise.reject(
        new JetStreamProcessorConfigurationError(
          'ownership-required',
          'Only an owned JetStream processor consumer can be deleted'
        )
      )
    }
    return this.deleteOwned().then(() => ({ status: 'deleted' }))
  }

  /**
   * @internal
   * Deletes the owned consumer only while it is still the instance created at `created`.
   * Resolves false and keeps a replacement that took the name, even one NATSail owns.
   */
  deleteInstance(created: string): Promise<boolean> {
    return this.deleteOwned(created)
  }

  /** @internal Creation time of the consumer the last read or reconcile observed. */
  activeConsumerCreated(): string | undefined {
    return this.activeCreated
  }

  private deleteOwned(created?: string): Promise<boolean> {
    return this.serialize(async () => {
      const consumers = await this.consumers()
      let current: ConsumerInfo
      try {
        current = await this.read(consumers)
      } catch (error) {
        // The instance is already gone, which is what a scoped delete wants.
        if (created !== undefined && isMissingConsumer(error)) return false
        throw error
      }
      if (created !== undefined && current.created !== created) return false
      if (!this.isOwned(current)) {
        throw new JetStreamProcessorConfigurationError(
          'ownership-required',
          'The active JetStream consumer is not marked as owned by NATSail'
        )
      }
      const deleted = await consumers.delete(this.options.stream, this.options.consumer.name)
      if (!deleted) {
        throw new JetStreamProcessorConfigurationError(
          'reconciliation-rejected',
          'The owned JetStream consumer was not deleted'
        )
      }
      this.active = undefined
      this.activeCreated = undefined
      this.state = undefined
      this.replacementBoundary = undefined
      this.context.resumeAfter = undefined
      this.commitDesired(this.options.start)
      return true
    })
  }

  /**
   * Runs operations one at a time. An operation that rejects early but leaves work running
   * hands that work to `hold`, and the next operation waits for it too.
   */
  protected serialize<T>(
    operation: (hold: (cleanup: Promise<void>) => void) => Promise<T>
  ): Promise<T> {
    let held = Promise.resolve()
    const start = () =>
      operation((cleanup) => {
        held = cleanup
      })
    const run = this.tail.then(start, start)
    const settle = () => held.catch(() => undefined)
    this.tail = run.then(settle, settle)
    return run
  }

  protected async manager(
    allowCachedOnShutdown = true,
    signal?: AbortSignal
  ): Promise<JetStreamManager> {
    let connection: NatsConnection
    try {
      connection = await raceWithAbort(this.runtime.connection(), signal)
    } catch (error) {
      // Runtime shutdown rejects new connection acquisition before managed
      // processor resources close. The already-bound API remains the only path
      // for deleting an owned consumer during that ordered shutdown.
      if (allowCachedOnShutdown && this.managerApi !== undefined) return this.managerApi
      throw error
    }
    if (this.managerApi !== undefined && this.consumerConnection === connection) {
      return this.managerApi
    }
    // Cache the pair only once the manager exists, so an aborted acquisition cannot leave
    // the new connection paired with the old connection's manager.
    const manager = await raceWithAbort(jetstreamManager(connection), signal)
    this.consumerConnection = connection
    this.managerApi = manager
    return manager
  }

  protected async consumers(): Promise<ConsumerAPI> {
    return (await this.manager(true)).consumers
  }

  protected async read(consumers: ConsumerAPI): Promise<ConsumerInfo> {
    let info: ConsumerInfo
    try {
      info = await consumers.info(this.options.stream, this.options.consumer.name)
    } catch (error) {
      if (isMissingConsumer(error)) {
        this.active = undefined
        this.activeCreated = undefined
        this.state = undefined
      }
      throw error
    }
    this.active = normalizeJetStreamProcessorActive(info)
    this.activeCreated = info.created
    this.state = inspectJetStreamProcessorConsumerState(info)
    // A foreign consumer under the name is not our replacement; keep the boundary until ours exists.
    if (this.options.consumer.mode !== 'owned' || this.isOwned(info)) {
      this.replacementBoundary = undefined
    }
    return info
  }

  /** Normalized desired config for a start, rebuilt only when the start changes. */
  private desiredFor(start: JetStreamProcessorStart): JetStreamProcessorNormalizedConfig {
    if (!same(start, this.desiredStart)) {
      return normalizeJetStreamProcessorDesired(this.options, start)
    }
    return this.desired
  }

  private commitDesired(start: JetStreamProcessorStart): void {
    this.desired = this.desiredFor(start)
    this.desiredStart = start
  }

  /**
   * Bounds a replacement boundary: never past this processor's recovery boundary, which would skip
   * work it has not processed, and never before the configured start, which config excludes. The
   * result is either the configured boundary or one `recoveredStart` adopts.
   */
  private boundedBoundary(boundary: number): number {
    const resumeAfter = this.context.resumeAfter
    const configured = configuredBoundary(this.options.start)
    const capped = resumeAfter === undefined ? boundary : Math.min(boundary, resumeAfter)
    return configured === undefined ? capped : Math.max(capped, configured)
  }

  /**
   * Boundary for restoring the original consumer. The cap only rewinds acknowledgement progress:
   * it never moves before the original consumer's own start, and the new configured start never
   * applies because the new config is what failed.
   */
  private rollbackBoundary(info: ConsumerInfo, consumerBoundary: number): number {
    const resumeAfter = this.context.resumeAfter
    const capped =
      resumeAfter === undefined ? consumerBoundary : Math.min(consumerBoundary, resumeAfter)
    const start = startBoundary(info)
    return start === undefined ? capped : Math.max(capped, start)
  }

  /** @internal Updates cached consumer state and recovery boundary after a reset. */
  applyResetState(after: number, info: ConsumerInfo): void {
    this.active = normalizeJetStreamProcessorActive(info)
    this.activeCreated = info.created
    this.state = inspectJetStreamProcessorConsumerState(info)
    if (this.tracksRecoveryBoundary) {
      this.context.resumeAfter = after
    }
    this.replacementBoundary = undefined
  }

  /** @internal Boundary of a consumer deleted for replacement that could not be recreated. */
  pendingReplacementBoundary(): number | undefined {
    return this.replacementBoundary
  }

  /** The start a consumer recreated after `boundary` uses: the configured start when they coincide. */
  private startAfter(boundary: number): JetStreamProcessorStart {
    return boundary === configuredBoundary(this.options.start)
      ? this.options.start
      : { after: boundary }
  }

  /**
   * The recovery start of an owned consumer NATSail recreated, proven by its resume marker. The
   * boundary must not precede the configured start and, for a recovering processor, must not pass
   * its own recovery boundary. Without one, the marker is the only evidence: this controller has
   * no local progress that the consumer could skip.
   */
  private recoveredStart(info: ConsumerInfo): JetStreamProcessorStart | undefined {
    if (this.options.consumer.mode !== 'owned') return undefined
    const boundary = startBoundary(info)
    if (
      info.config.deliver_policy !== DeliverPolicy.StartSequence ||
      boundary === undefined ||
      info.config.metadata?.[resumeAfterMetadataKey] !== String(boundary)
    ) {
      return undefined
    }
    const configured = configuredBoundary(this.options.start)
    const resumeAfter = this.context.resumeAfter
    const inRange =
      (configured === undefined || boundary > configured) &&
      (resumeAfter === undefined || boundary <= resumeAfter)
    return inRange ? { after: boundary } : undefined
  }

  protected isOwned(info: ConsumerInfo): boolean {
    return info.config.metadata?.[ownedMetadataKey] === ownedMetadataValue
  }

  private rejected(
    policy: JetStreamProcessorDriftPolicy,
    reason: 'missing' | 'drift' | 'ownership',
    editableDrift: readonly JetStreamProcessorEditableField[],
    immutableDrift: readonly JetStreamProcessorImmutableField[],
    before?: JetStreamProcessorNormalizedConfig
  ): Extract<JetStreamProcessorReconciliationResult, { status: 'rejected' }> {
    return {
      status: 'rejected',
      reason,
      policy,
      editableDrift,
      immutableDrift,
      ...(before === undefined ? {} : { before, after: before }),
    }
  }

  private async reconcileWith(
    consumers: ConsumerAPI
  ): Promise<JetStreamProcessorReconciliationResult> {
    const policy = desiredPolicy(this.options)
    let beforeInfo: ConsumerInfo | undefined
    try {
      beforeInfo = await this.read(consumers)
    } catch (error) {
      if (!isMissingConsumer(error)) throw error
    }

    if (beforeInfo === undefined) {
      if (this.options.consumer.mode === 'bind') {
        return this.rejected(policy, 'missing', [], ['durableName'])
      }
      const recorded =
        this.options.consumer.mode === 'owned'
          ? (this.replacementBoundary ?? this.context.resumeAfter)
          : undefined
      const boundary = recorded === undefined ? undefined : this.boundedBoundary(recorded)
      const deliveryBoundary = boundary === undefined ? undefined : deliverySequenceAfter(boundary)
      const start = boundary === undefined ? this.options.start : this.startAfter(boundary)
      await consumers.add(
        this.options.stream,
        jetStreamProcessorConsumerConfig(this.desiredFor(start))
      )
      this.replacementBoundary = undefined
      this.commitDesired(start)
      const afterInfo = await this.read(consumers)
      return {
        status: 'created',
        policy,
        editableDrift: [],
        immutableDrift: [],
        after: normalizeJetStreamProcessorActive(afterInfo),
        ...(deliveryBoundary === undefined ? {} : { deliveryBoundary }),
      }
    }

    const before = normalizeJetStreamProcessorActive(beforeInfo)
    if (this.options.consumer.mode === 'owned' && !this.isOwned(beforeInfo)) {
      return this.rejected(policy, 'ownership', [], [], before)
    }
    const start = this.recoveredStart(beforeInfo) ?? this.options.start
    const desired = this.desiredFor(start)
    const drift = classifyJetStreamProcessorDrift(this.options, desired, before)
    if (drift.editable.length === 0 && drift.immutable.length === 0) {
      this.commitDesired(start)
      return {
        status: 'unchanged',
        policy,
        editableDrift: [],
        immutableDrift: [],
        before,
        after: before,
      }
    }

    if (this.options.consumer.mode === 'bind' || policy === 'error') {
      return this.rejected(policy, 'drift', drift.editable, drift.immutable, before)
    }

    if (drift.immutable.length > 0) {
      if (this.options.consumer.mode !== 'owned' || policy !== 'recreate-owned') {
        return this.rejected(policy, 'drift', drift.editable, drift.immutable, before)
      }
      const consumerBoundary = recoveryBoundary(beforeInfo)
      if (consumerBoundary === undefined) {
        throw new JetStreamProcessorConfigurationError(
          'reconciliation-rejected',
          'The JetStream consumer has no safe recovery boundary; refusing unsafe recreation'
        )
      }
      const boundary = this.boundedBoundary(consumerBoundary)
      const deliveryBoundary = deliverySequenceAfter(boundary)
      const replacementStart = this.startAfter(boundary)
      // A delete can remove the consumer and still fail, so the boundary is recorded first.
      this.replacementBoundary = boundary
      await consumers.delete(this.options.stream, this.options.consumer.name)
      try {
        await consumers.add(
          this.options.stream,
          jetStreamProcessorConsumerConfig(this.desiredFor(replacementStart))
        )
        this.replacementBoundary = undefined
      } catch (error) {
        let rollbackInfo: ConsumerInfo
        try {
          rollbackInfo = await consumers.add(
            this.options.stream,
            rollbackConfigAtBoundary(
              beforeInfo,
              this.rollbackBoundary(beforeInfo, consumerBoundary)
            )
          )
        } catch (rollbackError) {
          this.active = undefined
          this.activeCreated = undefined
          this.state = undefined
          throw new AggregateError(
            [error, rollbackError],
            'JetStream consumer recreation and safe rollback both failed'
          )
        }
        this.active = normalizeJetStreamProcessorActive(rollbackInfo)
        this.activeCreated = rollbackInfo.created
        this.state = inspectJetStreamProcessorConsumerState(rollbackInfo)
        this.replacementBoundary = undefined
        throw error
      }
      this.commitDesired(replacementStart)
      const afterInfo = await this.read(consumers)
      return {
        status: 'recreated',
        policy,
        editableDrift: drift.editable,
        immutableDrift: drift.immutable,
        before,
        after: normalizeJetStreamProcessorActive(afterInfo),
        deliveryBoundary,
      }
    }

    await consumers.update(
      this.options.stream,
      this.options.consumer.name,
      writeConsumerFields(desired, drift.editable)
    )
    const afterInfo = await this.read(consumers)
    const remaining = classifyJetStreamProcessorDrift(
      this.options,
      desired,
      normalizeJetStreamProcessorActive(afterInfo)
    )
    if (remaining.editable.length > 0 || remaining.immutable.length > 0) {
      throw new JetStreamProcessorConfigurationError(
        'reconciliation-rejected',
        `JetStream consumer update did not produce the requested configuration (editable: ${remaining.editable.join(', ') || 'none'}; immutable: ${remaining.immutable.join(', ') || 'none'})`
      )
    }
    this.commitDesired(start)
    return {
      status: 'updated',
      policy,
      editableDrift: drift.editable,
      immutableDrift: [],
      before,
      after: normalizeJetStreamProcessorActive(afterInfo),
    }
  }
}

class OperatorProcessorController
  extends ProcessorController
  implements JetStreamProcessorController
{
  refresh(): Promise<JetStreamProcessorReconciliationInspection> {
    return this.serialize(async () => {
      const consumers = await this.consumers()
      await this.read(consumers)
      return this.inspect()
    })
  }

  pause(until: Date): Promise<JetStreamProcessorPauseResult> {
    if (this.options.consumer.mode === 'bind') {
      return Promise.reject(
        new JetStreamProcessorConfigurationError(
          'ownership-required',
          'A bound JetStream processor is inspect-only and cannot be paused'
        )
      )
    }
    if (Number.isNaN(until.getTime()) || until.getTime() <= Date.now()) {
      return Promise.reject(new RangeError('JetStream processor pause date must be in the future'))
    }
    return this.serialize(async () => {
      const consumers = await this.consumers()
      await consumers.pause(this.options.stream, this.options.consumer.name, until)
      await this.read(consumers)
      return { status: 'paused', until: until.toISOString(), inspection: this.inspect() }
    })
  }

  resume(): Promise<JetStreamProcessorResumeResult> {
    if (this.options.consumer.mode === 'bind') {
      return Promise.reject(
        new JetStreamProcessorConfigurationError(
          'ownership-required',
          'A bound JetStream processor is inspect-only and cannot be resumed'
        )
      )
    }
    return this.serialize(async () => {
      const consumers = await this.consumers()
      await consumers.resume(this.options.stream, this.options.consumer.name)
      await this.read(consumers)
      return { status: 'resumed', inspection: this.inspect() }
    })
  }

  reset(options: JetStreamProcessorResetOptions): Promise<JetStreamProcessorResetResult> {
    if (this.options.consumer.mode !== 'owned') {
      return Promise.reject(
        new JetStreamProcessorConfigurationError(
          'ownership-required',
          'Only an owned JetStream processor consumer can be reset'
        )
      )
    }
    if (
      typeof options !== 'object' ||
      options === null ||
      !Number.isSafeInteger(options.after) ||
      options.after < 0 ||
      options.after === Number.MAX_SAFE_INTEGER
    ) {
      return Promise.reject(
        new RangeError(
          'JetStream processor reset after must be a non-negative safe integer with room for the next sequence'
        )
      )
    }
    if (options.signal?.aborted) {
      return Promise.reject(abortReason(options.signal))
    }
    const configured = configuredBoundary(this.options.start)
    if (configured !== undefined && options.after < configured) {
      return Promise.reject(
        new JetStreamProcessorConfigurationError(
          'reconciliation-rejected',
          `Cannot reset JetStream consumer below its configured start boundary ${configured}`
        )
      )
    }

    const { stream, consumer } = this.options
    return this.serialize(async (hold) => {
      let consumers!: ConsumerAPI
      const info = await runConsumerReset(
        jetStreamResetCoordinator(this.runtime, stream, consumer.name),
        options.signal,
        options.after,
        async () => {
          const manager = await this.manager(false, options.signal)
          if (!supportsConsumerReset(this.consumerConnection?.info?.version)) {
            throw new JetStreamProcessorConfigurationError(
              'unsupported-server',
              'Resetting a JetStream consumer requires NATS server 2.14 or later'
            )
          }
          consumers = manager.consumers
          const current = await this.read(consumers)
          if (!this.isOwned(current)) {
            throw new JetStreamProcessorConfigurationError(
              'ownership-required',
              'The active JetStream consumer is not marked as owned by NATSail'
            )
          }
          if (current.config.deliver_policy === DeliverPolicy.New) {
            throw new JetStreamProcessorConfigurationError(
              'reconciliation-rejected',
              'Cannot reset a JetStream consumer with deliver policy "new"'
            )
          }
          if (
            current.config.deliver_policy === DeliverPolicy.StartSequence &&
            current.config.opt_start_seq !== undefined &&
            options.after + 1 < current.config.opt_start_seq
          ) {
            throw new JetStreamProcessorConfigurationError(
              'reconciliation-rejected',
              `Cannot reset JetStream consumer before its start sequence ${current.config.opt_start_seq}`
            )
          }
          const { last_seq } = (await manager.streams.info(stream)).state
          if (options.after > last_seq) {
            throw new RangeError(
              `Cannot reset JetStream consumer after sequence ${options.after} past stream last sequence ${last_seq}`
            )
          }
        },
        async (sequence) => {
          let reset: ConsumerResetResponse
          try {
            reset = await consumers.reset(stream, consumer.name, sequence)
          } catch (error) {
            if (isInvalidResetError(error)) {
              throw new JetStreamProcessorConfigurationError(
                'reconciliation-rejected',
                error.message
              )
            }
            throw error
          }
          this.applyResetState(reset.reset_seq - 1, reset)
          return reset
        },
        // Operations queued after this reset, even before the abort, wait for its processors.
        hold
      )
      return {
        status: 'reset',
        after: options.after,
        resetSequence: info.reset_seq,
        inspection: this.inspect(),
      }
    })
  }
}

export function createJetStreamProcessorController(
  runtime: NatsRuntime,
  options: JetStreamProcessorAdminOptions
): JetStreamProcessorController {
  const snapshot = snapshotAdminOptions(options)
  validateJetStreamProcessorAdminOptions(snapshot)
  return new OperatorProcessorController(runtime, snapshot, {}, false)
}

/** @internal Lets a recovering processor carry a failed replacement boundary to its next attempt. */
export interface JetStreamProcessorRecoveryController extends Pick<
  JetStreamProcessorController,
  'inspect' | 'reconcile' | 'delete'
> {
  deleteInstance(created: string): Promise<boolean>
  activeConsumerCreated(): string | undefined
  pendingReplacementBoundary(): number | undefined
  applyResetState(after: number, info: ConsumerInfo): void
}

/** @internal Recovery-only factory. The public controller cannot claim a missing boundary. */
export function createJetStreamProcessorControllerForRecovery(
  runtime: NatsRuntime,
  options: JetStreamProcessorAdminOptions,
  resumeAfter: number | undefined
): JetStreamProcessorRecoveryController {
  const snapshot = snapshotAdminOptions(options)
  validateJetStreamProcessorAdminOptions(snapshot)
  return new ProcessorController(
    runtime,
    snapshot,
    resumeAfter === undefined ? {} : { resumeAfter },
    true
  )
}
