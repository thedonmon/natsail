import { jetstreamManager, JetStreamError, type StoredMsg } from '@nats-io/jetstream'

import {
  NATS_RUNTIME_ADAPTER,
  NatsRuntimeRequestAbortedError,
  type NatsPayloadCodec,
  type NatsRuntime,
} from '@natsail/core'

import {
  isStreamNotFoundError,
  JetStreamDecodeError,
  JetStreamResumeError,
  terminalRecoveryError,
} from './ordered-session.js'

/** Default for {@link LoadEarlierJetStreamMessagesOptions.scanLimit}. */
const DEFAULT_SCAN_LIMIT = 10_000
/** Largest direct get batch one request asks for. */
const MAX_REQUEST_BATCH = 1_024

/** One stream message, as kept by a message window or returned in a page of earlier messages. */
export interface JetStreamMessage<T> {
  readonly value: T
  readonly subject: string
  /** Stream sequence. */
  readonly sequence: number
}

export type JetStreamDirectGetErrorCode = 'direct-get-disabled' | 'stream-not-found'

/** Error raised when a direct get read cannot run against its stream. */
export class JetStreamDirectGetError extends Error {
  readonly name = 'JetStreamDirectGetError'

  constructor(
    readonly code: JetStreamDirectGetErrorCode,
    readonly stream: string,
    cause?: unknown
  ) {
    super(
      code === 'stream-not-found'
        ? `JetStream stream ${stream} was not found`
        : `JetStream stream ${stream} does not allow direct get; set allow_direct to read earlier messages`,
      cause === undefined ? undefined : { cause }
    )
    terminalRecoveryError(this)
  }
}

export interface LoadEarlierJetStreamMessagesOptions<T> {
  /** Stream to read. It must set `allow_direct`. */
  readonly stream: string
  /** One subject or wildcard pattern. */
  readonly filter: string
  /** Returns messages with a stream sequence below this one. A positive integer. */
  readonly before: number
  /** Most messages to return. A positive integer. */
  readonly limit: number
  readonly codec: NatsPayloadCodec<T>
  /**
   * Most stream sequences one call examines, counted back from `before`. Defaults to 10,000.
   * A call also receives at most this many messages from the server.
   */
  readonly scanLimit?: number
  readonly signal?: AbortSignal
}

export interface JetStreamMessagePage<T> {
  /** Matching messages, oldest first. */
  readonly messages: readonly JetStreamMessage<T>[]
  /** Pass as `before` to load the next older page. */
  readonly before: number
  /** True when the stream holds no matching message older than this page. */
  readonly exhausted: boolean
}

/** @internal */
export function validateScanLimit(scanLimit: number | undefined): number {
  const value = scanLimit ?? DEFAULT_SCAN_LIMIT
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError('JetStream scanLimit must be a positive integer')
  }
  return value
}

function isMessageNotFound(error: unknown): boolean {
  return (
    error instanceof JetStreamError &&
    error.name === 'JetStreamStatusError' &&
    (error as JetStreamError & { code?: unknown }).code === 404
  )
}

/** @internal */
export interface EarlierMessagesRead<T> {
  readonly page: JetStreamMessagePage<T>
  /** The stream's last sequence, read before the scan. */
  readonly lastSequence: number
  /** The stream's `created` time. */
  readonly epoch: string
}

/**
 * @internal Reads the newest messages below `before`, or below the stream's last sequence plus
 * one when `before` is undefined. Options must already be valid.
 */
export async function readEarlierMessages<T>(
  runtime: NatsRuntime,
  options: Omit<LoadEarlierJetStreamMessagesOptions<T>, 'before' | 'scanLimit'> & {
    readonly before: number | undefined
    readonly scanLimit: number
    /**
     * Rereads the stream after the scan and fails with a `retention-gap` resume error when
     * retention removed messages after `lastSequence`, which a consumer starting there would miss.
     */
    readonly confirmRetained?: boolean
  }
): Promise<EarlierMessagesRead<T>> {
  const { stream, filter, limit, scanLimit, signal } = options
  if (signal?.aborted) throw new NatsRuntimeRequestAbortedError()

  const cancellation = new AbortController()
  let finished!: () => void
  const closed = new Promise<void>((resolve) => (finished = resolve))
  const cancel = () => cancellation.abort(new NatsRuntimeRequestAbortedError())
  runtime[NATS_RUNTIME_ADAPTER].manage(() => ({
    closed,
    close: () => {
      cancel()
      return closed
    },
  }))
  signal?.addEventListener('abort', cancel, { once: true })
  if (signal?.aborted) cancel()

  /** Starts `operation` unless cancelled, and rejects as soon as the call is cancelled. */
  const untilCancelled = <V>(operation: () => Promise<V>): Promise<V> => {
    const aborted = cancellation.signal
    if (aborted.aborted) return Promise.reject(aborted.reason)
    const promise = operation()
    return new Promise<V>((resolve, reject) => {
      const onAbort = () => reject(aborted.reason)
      aborted.addEventListener('abort', onAbort, { once: true })
      promise.then(resolve, reject).finally(() => aborted.removeEventListener('abort', onAbort))
    })
  }

  try {
    const connection = await untilCancelled(() => runtime.connection())
    const manager = await untilCancelled(() => jetstreamManager(connection, { checkAPI: false }))
    const info = await untilCancelled(() => manager.streams.info(stream)).catch((error) => {
      throw isStreamNotFoundError(error)
        ? new JetStreamDirectGetError('stream-not-found', stream, error)
        : error
    })
    if (!info.config.allow_direct) throw new JetStreamDirectGetError('direct-get-disabled', stream)

    /** Matching messages in `[from, to)`, ascending. */
    const readRange = async (from: number, to: number): Promise<StoredMsg[]> => {
      const found: StoredMsg[] = []
      let next = from
      while (next < to) {
        const batch = Math.min(to - next, MAX_REQUEST_BATCH)
        const messages = await untilCancelled(() => {
          const opening = manager.direct.getBatch(stream, {
            seq: next,
            next_by_subj: filter,
            batch,
          })
          // A cancel while the request opens stops the iterator it resolves to.
          opening.then(
            (iterator) => {
              if (cancellation.signal.aborted) iterator.stop()
            },
            () => undefined
          )
          return opening
        })
        const stop = () => messages.stop()
        cancellation.signal.addEventListener('abort', stop, { once: true })
        let received = 0
        let passedRange = false
        try {
          if (cancellation.signal.aborted) stop()
          for await (const message of messages) {
            received += 1
            // The server ignores an upper bound on batch reads, so drop the overshoot.
            if (message.seq >= to) {
              passedRange = true
              break
            }
            found.push(message)
          }
        } catch (error) {
          // No matching message at or after `next`.
          if (!isMessageNotFound(error)) throw error
        } finally {
          cancellation.signal.removeEventListener('abort', stop)
          // Releases the request's inbox even when the batch ended early.
          messages.stop()
        }
        if (cancellation.signal.aborted) throw cancellation.signal.reason
        // A short batch means the stream has no more matches.
        if (passedRange || received < batch) break
        next = found.at(-1)!.seq + 1
      }
      return found
    }

    const lastSequence = info.state.last_seq
    let upper = Math.min(options.before ?? lastSequence + 1, lastSequence + 1)
    // An empty stream can report first_seq 0; it has nothing below any cursor.
    const lowest = info.state.messages === 0 ? upper : Math.max(info.state.first_seq, 1)
    // Ranges are read newest first; each holds its messages in ascending order.
    const ranges: StoredMsg[][] = []
    let total = 0
    let remaining = scanLimit
    let span = Math.min(limit, scanLimit)
    while (upper > lowest && remaining > 0) {
      const lower = Math.max(lowest, upper - span)
      const range = await readRange(lower, upper)
      remaining -= upper - lower
      upper = lower
      ranges.push(range)
      total += range.length
      if (total >= limit) break
      span = Math.min(span * 2, remaining)
    }

    const kept = ranges.reverse().flat().slice(-limit)
    const messages = kept.map((message): JetStreamMessage<T> => {
      let value: T
      try {
        value = options.codec.decode(message.data)
      } catch (error) {
        throw terminalRecoveryError(
          new JetStreamDecodeError(message.subject, { stream, sequence: message.seq }, error)
        )
      }
      return { value, subject: message.subject, sequence: message.seq }
    })
    if (options.confirmRetained) {
      const firstSequence = (await untilCancelled(() => manager.streams.info(stream))).state
        .first_seq
      if (firstSequence > lastSequence + 1) {
        throw new JetStreamResumeError(
          'retention-gap',
          `Stream ${stream} removed messages after sequence ${lastSequence} while reading its tail`,
          { checkpointSequence: lastSequence, firstAvailableSequence: firstSequence }
        )
      }
    }
    return {
      page: {
        messages,
        before: total >= limit ? messages[0]!.sequence : upper,
        exhausted: upper <= lowest && total <= limit,
      },
      lastSequence,
      epoch: info.created,
    }
  } finally {
    signal?.removeEventListener('abort', cancel)
    finished()
  }
}

/**
 * Reads one page of the newest messages matching `filter` with a stream sequence below
 * `before`, oldest first. It uses direct get, so it creates no consumer, and the page never
 * enters a live session's state.
 *
 * Direct get reads forward only. The call reads forward over the `limit` sequences below
 * `before`, then over twice as many below those, and so on, until it has `limit` messages,
 * reaches the stream's first sequence, or has examined `scanLimit` sequences. When it stops at
 * the scan limit, the page can hold fewer than `limit` messages, or none, with `exhausted`
 * false; pass its `before` to continue the scan.
 *
 * A missing stream, or one without `allow_direct`, rejects with `JetStreamDirectGetError`.
 * Aborting `signal` or closing the runtime rejects with `NatsRuntimeRequestAbortedError`.
 */
export async function loadEarlierJetStreamMessages<T>(
  runtime: NatsRuntime,
  options: LoadEarlierJetStreamMessagesOptions<T>
): Promise<JetStreamMessagePage<T>> {
  if (options === null || typeof options !== 'object') {
    throw new TypeError('loadEarlierJetStreamMessages options must be an object')
  }
  if (typeof options.stream !== 'string' || options.stream.length === 0) {
    throw new TypeError('loadEarlierJetStreamMessages stream must be a non-empty string')
  }
  if (typeof options.filter !== 'string' || options.filter.length === 0) {
    throw new TypeError('loadEarlierJetStreamMessages filter must be a non-empty string')
  }
  if (!Number.isSafeInteger(options.before) || options.before < 1) {
    throw new RangeError('loadEarlierJetStreamMessages before must be a positive integer')
  }
  if (!Number.isSafeInteger(options.limit) || options.limit < 1) {
    throw new RangeError('loadEarlierJetStreamMessages limit must be a positive integer')
  }
  const scanLimit = validateScanLimit(options.scanLimit)
  if (
    options.codec === null ||
    typeof options.codec !== 'object' ||
    typeof options.codec.decode !== 'function'
  ) {
    throw new TypeError('loadEarlierJetStreamMessages requires a NatsPayloadCodec')
  }
  return (await readEarlierMessages(runtime, { ...options, scanLimit })).page
}
