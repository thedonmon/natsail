import { jetstreamManager, type StoredMsg } from '@nats-io/jetstream'

import {
  NATS_RUNTIME_ADAPTER,
  NatsRuntimeRequestAbortedError,
  type NatsPayloadCodec,
  type NatsRuntime,
} from '@natsail/core'

import { JetStreamDecodeError } from './ordered-session.js'

/** Default for {@link LoadEarlierJetStreamMessagesOptions.scanLimit}. */
const DEFAULT_SCAN_LIMIT = 10_000
/** Largest direct get batch one request asks for. */
const MAX_REQUEST_BATCH = 1_024
const MESSAGE_NOT_FOUND = 404

/** One stream message, as kept by a message window or returned in a page of earlier messages. */
export interface JetStreamMessage<T> {
  readonly value: T
  readonly subject: string
  /** Stream sequence. */
  readonly sequence: number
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

function validate<T>(options: LoadEarlierJetStreamMessagesOptions<T>): number {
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
  const scanLimit = options.scanLimit ?? DEFAULT_SCAN_LIMIT
  if (!Number.isSafeInteger(scanLimit) || scanLimit < 1) {
    throw new RangeError('loadEarlierJetStreamMessages scanLimit must be a positive integer')
  }
  if (
    options.codec === null ||
    typeof options.codec !== 'object' ||
    typeof options.codec.decode !== 'function'
  ) {
    throw new TypeError('loadEarlierJetStreamMessages requires a NatsPayloadCodec')
  }
  return scanLimit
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
 * Aborting `signal` or closing the runtime rejects with `NatsRuntimeRequestAbortedError`.
 */
export async function loadEarlierJetStreamMessages<T>(
  runtime: NatsRuntime,
  options: LoadEarlierJetStreamMessagesOptions<T>
): Promise<JetStreamMessagePage<T>> {
  const scanLimit = validate(options)
  const { stream, filter, limit, signal } = options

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
  if (signal?.aborted) cancel()
  else signal?.addEventListener('abort', cancel, { once: true })

  /** Settles with `promise`, or rejects as soon as the call is cancelled. */
  const untilCancelled = <V>(promise: Promise<V>): Promise<V> => {
    void promise.catch(() => undefined)
    const aborted = cancellation.signal
    if (aborted.aborted) return Promise.reject(aborted.reason)
    return new Promise<V>((resolve, reject) => {
      const onAbort = () => reject(aborted.reason)
      aborted.addEventListener('abort', onAbort, { once: true })
      promise.then(resolve, reject).finally(() => aborted.removeEventListener('abort', onAbort))
    })
  }

  try {
    const connection = await untilCancelled(runtime.connection())
    const manager = await untilCancelled(jetstreamManager(connection, { checkAPI: false }))
    const info = await untilCancelled(manager.streams.info(stream))
    if (!info.config.allow_direct) {
      throw new TypeError(
        `JetStream stream ${stream} does not allow direct get; set allow_direct to load earlier messages`
      )
    }

    /** Matching messages in `[from, to)`, ascending. */
    const readRange = async (from: number, to: number): Promise<StoredMsg[]> => {
      const found: StoredMsg[] = []
      let next = from
      while (next < to) {
        const batch = Math.min(to - next, MAX_REQUEST_BATCH)
        const messages = await untilCancelled(
          manager.direct.getBatch(stream, { seq: next, next_by_subj: filter, batch })
        )
        const stop = () => messages.stop()
        cancellation.signal.addEventListener('abort', stop, { once: true })
        let received = 0
        let passedRange = false
        try {
          for await (const message of messages) {
            received += 1
            // The server ignores an upper bound on batch reads, so drop the overshoot.
            if (message.seq >= to) {
              passedRange = true
              messages.stop()
              break
            }
            found.push(message)
          }
        } catch (error) {
          // No matching message at or after `next`.
          if ((error as { code?: unknown }).code !== MESSAGE_NOT_FOUND) throw error
        } finally {
          cancellation.signal.removeEventListener('abort', stop)
        }
        if (cancellation.signal.aborted) throw cancellation.signal.reason
        // A short batch means the stream has no more matches.
        if (passedRange || received < batch) break
        next = found.at(-1)!.seq + 1
      }
      return found
    }

    const firstSeq = info.state.first_seq
    let upper = Math.min(options.before, info.state.last_seq + 1)
    // Ranges are read newest first; each holds its messages in ascending order.
    const ranges: StoredMsg[][] = []
    let total = 0
    let remaining = scanLimit
    let span = Math.min(limit, scanLimit)
    while (info.state.messages > 0 && upper > firstSeq && remaining > 0) {
      const lower = Math.max(firstSeq, upper - span)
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
        throw new JetStreamDecodeError(message.subject, { stream, sequence: message.seq }, error)
      }
      return { value, subject: message.subject, sequence: message.seq }
    })
    const exhausted = upper <= firstSeq && total <= limit
    return {
      messages,
      before: total >= limit ? messages[0]!.sequence : upper,
      exhausted,
    }
  } finally {
    signal?.removeEventListener('abort', cancel)
    finished()
  }
}
