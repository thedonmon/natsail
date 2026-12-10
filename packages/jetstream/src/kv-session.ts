import type { JsMsg } from '@nats-io/jetstream'

import type {
  NatsailBatchPolicy,
  NatsailScheduler,
  NatsailWorkBudget,
  NatsPayloadCodec,
  NatsRuntime,
} from '@natsail/core'
import { defineSession, type SessionDefinition } from '@natsail/session'

import {
  JetStreamResumeError,
  openBatchReducingSession,
  reducingBatchContractSuffix,
  reducingBatchPolicy,
  sessionContract,
  terminalRecoveryError,
  validateBufferOptions,
  validateRecovery,
  type JetStreamBufferOptions,
  type JetStreamDelivery,
  type JetStreamDuplicateDeliveryPolicy,
  type JetStreamLease,
  type JetStreamSessionRecoveryOptions,
  type JetStreamStateSnapshot,
  type JetStreamSubscriptionOptions,
} from './ordered-session.js'

const VALID_BUCKET_RE = /^[-\w]+$/
const VALID_SEARCH_KEY_RE = /^[-/=.>*\w]+$/
const STREAM_NOT_FOUND_CODE = 10_059

type KvChange<T> =
  | { readonly kind: 'put'; readonly key: string; readonly value: T; readonly bytes: number }
  | { readonly kind: 'delete'; readonly key: string; readonly bytes: number }

/**
 * Error raised when a KV session targets a JetStream KV bucket whose
 * `KV_<bucket>` stream does not exist.
 */
export class JetStreamKvBucketNotFoundError extends Error {
  readonly name = 'JetStreamKvBucketNotFoundError'
  readonly code = 'kv-bucket-not-found' as const

  constructor(
    readonly bucket: string,
    cause?: unknown
  ) {
    super(
      `JetStream KV bucket ${bucket} was not found`,
      cause === undefined ? undefined : { cause }
    )
    terminalRecoveryError(this)
  }
}

/**
 * Configuration for watching a NATS JetStream Key-Value bucket as a materialized map.
 */
export type KvSessionOptions<T> = {
  /** JetStream KV bucket name (backed by stream `KV_<bucket>`). */
  readonly bucket: string
  /** KV key or search pattern(s) to watch. Defaults to `'>'`. */
  readonly keys?: string | readonly string[]
  /** Payload codec used to decode `PUT` entry values. */
  readonly codec: NatsPayloadCodec<T>
  /** Optional version or domain scope for `SessionRegistry` contract disambiguation. */
  readonly scope?: string
  /** Cancellation signal that closes the session cleanly. */
  readonly signal?: AbortSignal
  /** Server cleanup delay for an abandoned ordered consumer. Defaults to 5 minutes. */
  readonly inactiveThresholdMs?: number
  /** Action for a sequence at or behind the committed cursor. Defaults to `drop`. */
  readonly duplicateDeliveryPolicy?: JetStreamDuplicateDeliveryPolicy
  /** Reopens a failed ordered consumer after its last accepted in-memory cursor. */
  readonly recovery?: JetStreamSessionRecoveryOptions
  /** Shared batch bounds for replay reduction and live coalescing. */
  readonly batchPolicy?: Omit<NatsailBatchPolicy<unknown>, 'sizeOf'>
  /** Live batch time window in milliseconds. Defaults to 16ms and must be positive. */
  readonly liveBatchMs?: number
  /** Timer and monotonic clock for state batching when the default host scheduler is unsuitable. */
  readonly scheduler?: NatsailScheduler
  /** Cooperative serial reducer time slice. */
  readonly workBudget?: NatsailWorkBudget
} & JetStreamBufferOptions

/**
 * Materialized state snapshot emitted by a JetStream KV session.
 * `entries` and `data` reference the same `ReadonlyMap<string, T>`, which the session
 * never changes after publishing it. Callers must not change it either.
 */
export interface KvSessionSnapshot<T> extends JetStreamStateSnapshot<ReadonlyMap<string, T>> {
  /** The current KV entries; the same reference as `data`. */
  readonly entries: ReadonlyMap<string, T>
}

function validateBucketName(bucket: string): void {
  if (typeof bucket !== 'string' || !VALID_BUCKET_RE.test(bucket)) {
    throw new TypeError(`Invalid JetStream KV bucket name: ${String(bucket)}`)
  }
}

function validateSearchKey(key: string): void {
  if (
    typeof key !== 'string' ||
    key.length === 0 ||
    key.startsWith('.') ||
    key.endsWith('.') ||
    key.includes('..') ||
    !VALID_SEARCH_KEY_RE.test(key)
  ) {
    throw new TypeError(`Invalid JetStream KV search key: ${String(key)}`)
  }
  const tokens = key.split('.')
  for (let index = 0; index < tokens.length; index += 1) {
    const token = tokens[index]!
    if (token.length === 0) {
      throw new TypeError(`Invalid JetStream KV search key: ${key}`)
    }
    if (token.includes('*') && token !== '*') {
      throw new TypeError(`Invalid JetStream KV search key ${key}: '*' must be a standalone token`)
    }
    if (token.includes('>') && (token !== '>' || index !== tokens.length - 1)) {
      throw new TypeError(
        `Invalid JetStream KV search key ${key}: '>' must be a standalone final token`
      )
    }
  }
}

/** Whether some subject matches both patterns. The server rejects overlapping consumer filters. */
function keysOverlap(left: readonly string[], right: readonly string[]): boolean {
  for (let index = 0; ; index += 1) {
    const a = left[index]
    const b = right[index]
    if (a === undefined || b === undefined) return a === b
    if (a === '>' || b === '>') return true
    if (a !== '*' && b !== '*' && a !== b) return false
  }
}

function normalizeKvKeys(keys: string | readonly string[] | undefined): readonly string[] {
  if (keys === undefined) return ['>']
  if (typeof keys === 'string') {
    validateSearchKey(keys)
    return [keys]
  }
  if (!Array.isArray(keys) || keys.length === 0) {
    throw new TypeError('JetStream KV keys must be a non-empty string or non-empty string array')
  }
  const unique: string[] = []
  const seen = new Set<string>()
  for (const key of keys) {
    validateSearchKey(key)
    if (!seen.has(key)) {
      seen.add(key)
      unique.push(key)
    }
  }
  for (let index = 0; index < unique.length; index += 1) {
    for (let other = index + 1; other < unique.length; other += 1) {
      if (keysOverlap(unique[index]!.split('.'), unique[other]!.split('.'))) {
        throw new TypeError(
          `JetStream KV keys ${unique[index]} and ${unique[other]} overlap; use one pattern that covers both`
        )
      }
    }
  }
  return unique
}

function validateCodec<T>(codec: NatsPayloadCodec<T>): void {
  if (
    codec === null ||
    typeof codec !== 'object' ||
    typeof codec.encode !== 'function' ||
    typeof codec.decode !== 'function'
  ) {
    throw new TypeError('JetStream KV session requires a valid NatsPayloadCodec')
  }
}

function isStreamNotFoundError(error: unknown): boolean {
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

function mapKvStreamError(bucket: string, error: unknown): unknown {
  return isStreamNotFoundError(error) ? new JetStreamKvBucketNotFoundError(bucket, error) : error
}

function prepareKvSession<T>(options: KvSessionOptions<T>) {
  if (options === null || typeof options !== 'object') {
    throw new TypeError('JetStream KV session options must be an object')
  }
  validateBucketName(options.bucket)
  const keys = normalizeKvKeys(options.keys)
  validateCodec(options.codec)
  if (
    options.scope !== undefined &&
    (typeof options.scope !== 'string' || options.scope.length === 0)
  ) {
    throw new TypeError('JetStream KV scope must not be empty')
  }
  if (options.recovery) validateRecovery(options.recovery)
  validateBufferOptions(options)
  // With no time window, live changes would wait for a full batch.
  if (options.liveBatchMs === 0) {
    throw new TypeError('JetStream KV liveBatchMs must be a positive number')
  }
  if (
    options.duplicateDeliveryPolicy !== undefined &&
    !(['deliver', 'drop', 'error'] as const).includes(options.duplicateDeliveryPolicy)
  ) {
    throw new TypeError('JetStream duplicateDeliveryPolicy must be deliver, drop, or error')
  }

  const batchPolicy = reducingBatchPolicy<KvChange<T>>({
    ...(options.batchPolicy === undefined
      ? {}
      : {
          batchPolicy: {
            ...options.batchPolicy,
            ...(options.batchPolicy.maxBytes === undefined
              ? {}
              : { sizeOf: (delivery: JetStreamDelivery<KvChange<T>>) => delivery.value.bytes }),
          },
        }),
    ...(options.liveBatchMs === undefined ? {} : { liveBatchMs: options.liveBatchMs }),
  })

  const prefix = `$KV.${options.bucket}.`
  const filters = keys.map((key) => `${prefix}${key}`)
  const filter = filters.length === 1 ? filters[0]! : filters

  const decode = (message: JsMsg): KvChange<T> => {
    const key = message.subject.slice(prefix.length)
    const bytes = message.data.byteLength
    // Per-key TTL expiry and server-eviction markers omit KV-Operation and have no user payload.
    if (message.headers?.has('Nats-Marker-Reason')) {
      return { kind: 'delete', key, bytes }
    }
    const operation = message.headers?.get('KV-Operation') || 'PUT'
    if (operation === 'DEL' || operation === 'PURGE') {
      return { kind: 'delete', key, bytes }
    }
    return {
      kind: 'put',
      key,
      value: options.codec.decode(message.data),
      bytes,
    }
  }

  const bufferOptions: JetStreamBufferOptions =
    options.maxBufferedBytes === undefined
      ? options.maxBufferedMessages === undefined
        ? {}
        : { maxBufferedMessages: options.maxBufferedMessages }
      : { maxBufferedBytes: options.maxBufferedBytes }

  const subscriptionOptions: JetStreamSubscriptionOptions<KvChange<T>> = {
    stream: `KV_${options.bucket}`,
    filter,
    start: 'last-per-subject',
    decode,
    ...bufferOptions,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(options.inactiveThresholdMs === undefined
      ? {}
      : { inactiveThresholdMs: options.inactiveThresholdMs }),
    ...(options.duplicateDeliveryPolicy === undefined
      ? {}
      : { duplicateDeliveryPolicy: options.duplicateDeliveryPolicy }),
  }

  return {
    subscriptionOptions,
    batchPolicy,
    recovery: options.recovery ?? {},
  }
}

function applyKvChangeInPlace<T>(target: Map<string, T>, change: KvChange<T>): void {
  if (change.kind === 'put') target.set(change.key, change.value)
  else target.delete(change.key)
}

function applyKvChangeCopyOnWrite<T>(
  currentMap: ReadonlyMap<string, T>,
  nextMap: Map<string, T> | undefined,
  change: KvChange<T>
): Map<string, T> | undefined {
  if (change.kind === 'put') {
    const target = nextMap ?? new Map(currentMap)
    target.set(change.key, change.value)
    return target
  }
  if ((nextMap ?? currentMap).has(change.key)) {
    const target = nextMap ?? new Map(currentMap)
    target.delete(change.key)
    return target
  }
  return nextMap
}

/**
 * Creates a registry-compatible KV session source that hydrates a bucket's
 * current state using `last-per-subject` replay and then coalesces live puts,
 * deletes, purges, and TTL expiry markers with at most one Map copy per live batch.
 */
export function createKvSessionSource<T>(
  runtime: NatsRuntime,
  options: KvSessionOptions<T>
): (accept: (value: KvSessionSnapshot<T>) => Promise<void>) => JetStreamLease<unknown> {
  const { subscriptionOptions, batchPolicy, recovery } = prepareKvSession(options)

  return (accept) => {
    const emptyMap: ReadonlyMap<string, T> = new Map<string, T>()
    let publishedWorkingMap = false

    return openBatchReducingSession(
      {
        runtime,
        subscriptionOptions,
        recovery,
        batchPolicy,
        scheduler: options.scheduler,
        workBudget: options.workBudget,
        transformError: (error, rebuild) => {
          // On a busy bucket, retention drops superseded revisions behind the cursor.
          // Replay the latest revision of each key into a new map instead of failing.
          if (error instanceof JetStreamResumeError && error.code === 'retention-gap') {
            rebuild()
            return new Error(`${error.message}; replaying the bucket into a new map`, {
              cause: error,
            })
          }
          return mapKvStreamError(options.bucket, error)
        },
        initialState: () => {
          publishedWorkingMap = false
          return new Map<string, T>() as ReadonlyMap<string, T>
        },
        applyBatch: async (currentState, deliveries, work) => {
          work?.reset()
          let nextMap: Map<string, T> | undefined
          for (const delivery of deliveries) {
            if (!publishedWorkingMap) {
              applyKvChangeInPlace(currentState as Map<string, T>, delivery.value)
            } else {
              nextMap = applyKvChangeCopyOnWrite(currentState, nextMap, delivery.value)
            }
            await work?.checkpoint()
          }
          return nextMap ?? currentState
        },
        onCatchUp: (currentState) => {
          publishedWorkingMap = true
          return currentState
        },
        buildSnapshot: (base) => {
          const entries = base.phase === 'replaying' ? emptyMap : base.data
          return { ...base, data: entries, entries }
        },
      },
      accept
    )
  }
}

/**
 * Defines a validated, shareable KV state session for `SessionRegistry` and
 * React, RxJS, or Effect adapters.
 */
export function defineKvSession<T>(
  runtime: NatsRuntime,
  key: string,
  options: KvSessionOptions<T>
): SessionDefinition<KvSessionSnapshot<T>> {
  const { subscriptionOptions, batchPolicy, recovery } = prepareKvSession(options)
  const contractOptions = { ...subscriptionOptions, recovery }
  return defineSession({
    key,
    contract: `${sessionContract(contractOptions)}|kv:${JSON.stringify({ bucket: options.bucket, scope: options.scope ?? null })}|${reducingBatchContractSuffix(batchPolicy, options.workBudget)}`,
    source: createKvSessionSource(runtime, { ...options, recovery }),
  })
}
