import type {
  NatsailBatchPolicy,
  NatsailScheduler,
  NatsPayloadCodec,
  NatsRuntime,
} from '@natsail/core'
import { defineSession, type SessionDefinition } from '@natsail/session'

import {
  JetStreamDirectGetError,
  readEarlierMessages,
  validateScanLimit,
  type JetStreamMessage,
} from './load-earlier.js'
import {
  isStreamNotFoundError,
  JetStreamResumeError,
  openBatchReducingSession,
  reducingBatchContractSuffix,
  reducingBatchPolicy,
  sessionContract,
  validateRecovery,
  type JetStreamBufferOptions,
  type JetStreamDelivery,
  type JetStreamLease,
  type JetStreamSessionRecoveryOptions,
  type JetStreamStart,
  type JetStreamStateSnapshot,
  type JetStreamSubscriptionBaseOptions,
  type JetStreamSubscriptionOptions,
} from './ordered-session.js'

/**
 * The newest messages of a windowed session, oldest first. A window never changes after the
 * session publishes it.
 */
export interface JetStreamMessageWindow<T> extends Iterable<JetStreamMessage<T>> {
  readonly length: number
  /** The message at `index`; a negative index counts back from the newest. */
  at(index: number): JetStreamMessage<T> | undefined
  /** The messages as an array, built on first call and then reused. */
  toArray(): readonly JetStreamMessage<T>[]
}

/**
 * `'tail'` reads only the newest `window` messages with direct get, then consumes from the
 * stream's last sequence. The other starts replay through an ordered consumer.
 */
export type WindowedJetStreamStart = JetStreamStart | 'tail'

export type WindowedJetStreamSessionOptions<T> = Omit<
  JetStreamSubscriptionBaseOptions,
  'start' | 'resume'
> &
  JetStreamBufferOptions & {
    /** Defaults to `'tail'`, which needs a single `filter` and a stream with `allow_direct`. */
    readonly start?: WindowedJetStreamStart
    readonly codec: NatsPayloadCodec<T>
    /** Number of newest messages the state keeps. A positive integer. */
    readonly window: number
    /** Most stream sequences the `'tail'` start examines. Defaults to 10,000. */
    readonly scanLimit?: number
    readonly recovery?: JetStreamSessionRecoveryOptions
    /** Shared delivery bounds for replay and live batches. */
    readonly batchPolicy?: NatsailBatchPolicy<JetStreamDelivery<T>>
    /** Live batch time window. Defaults to 16ms; use 0 to disable time flushes. */
    readonly liveBatchMs?: number
    /** Timer and monotonic clock for state batching when the default host scheduler is unsuitable. */
    readonly scheduler?: NatsailScheduler
  }

class MessageWindow<T> implements JetStreamMessageWindow<T> {
  private array: readonly JetStreamMessage<T>[] | undefined

  constructor(
    /** Shared with the next window, which appends past this window's end. */
    readonly items: JetStreamMessage<T>[],
    readonly start: number,
    readonly length: number
  ) {}

  at(index: number): JetStreamMessage<T> | undefined {
    if (!Number.isInteger(index)) return undefined
    const offset = index < 0 ? this.length + index : index
    if (offset < 0 || offset >= this.length) return undefined
    return this.items[this.start + offset]
  }

  toArray(): readonly JetStreamMessage<T>[] {
    return (this.array ??= Object.freeze(this.items.slice(this.start, this.start + this.length)))
  }

  *[Symbol.iterator](): Iterator<JetStreamMessage<T>> {
    for (let index = 0; index < this.length; index += 1) yield this.items[this.start + index]!
  }
}

/**
 * Appends past the newest window's end, which no published window reads. Once the dropped
 * prefix reaches the window size, the live range moves to a new array, so each message is
 * copied at most once on average and memory stays under twice the window.
 */
function appendToWindow<T>(
  window: MessageWindow<T>,
  messages: readonly JetStreamMessage<T>[],
  size: number
): MessageWindow<T> {
  let { items, start } = window
  // Only the newest window may share its array with the next one.
  if (items.length !== start + window.length) {
    items = items.slice(start, start + window.length)
    start = 0
  }
  for (const message of messages) {
    items.push(message)
    if (items.length - start > size) start = items.length - size
    if (start >= size) {
      items = items.slice(start)
      start = 0
    }
  }
  return new MessageWindow(items, start, items.length - start)
}

function prepareWindowedSession<T>(options: WindowedJetStreamSessionOptions<T>) {
  if (options === null || typeof options !== 'object') {
    throw new TypeError('Windowed JetStream session options must be an object')
  }
  if (!Number.isSafeInteger(options.window) || options.window < 1) {
    throw new RangeError('JetStream session window must be a positive integer')
  }
  const {
    window,
    start = 'tail',
    scanLimit: configuredScanLimit,
    codec,
    batchPolicy: configuredBatchPolicy,
    liveBatchMs,
    scheduler,
    recovery = {},
    ...rest
  } = options
  const scanLimit = validateScanLimit(configuredScanLimit)
  if ((options as { resume?: unknown }).resume !== undefined) {
    throw new TypeError(
      'A windowed JetStream session cannot resume an event cursor without restoring its window'
    )
  }
  // Direct get treats an empty filter as every subject.
  if (start === 'tail' && (typeof options.filter !== 'string' || options.filter.length === 0)) {
    throw new TypeError(
      "A windowed JetStream session with start 'tail' needs a single non-empty filter"
    )
  }
  if (codec === null || typeof codec !== 'object' || typeof codec.decode !== 'function') {
    throw new TypeError('A windowed JetStream session requires a NatsPayloadCodec')
  }
  validateRecovery(recovery)
  const batchPolicy = reducingBatchPolicy<T>({
    ...(configuredBatchPolicy === undefined ? {} : { batchPolicy: configuredBatchPolicy }),
    ...(liveBatchMs === undefined ? {} : { liveBatchMs }),
  })
  const subscriptionOptions: JetStreamSubscriptionOptions<T> = {
    ...rest,
    // A seeded checkpoint replaces this for 'tail'.
    start: start === 'tail' ? 'all' : start,
    codec,
  } as JetStreamSubscriptionOptions<T>
  return { window, start, scanLimit, codec, batchPolicy, scheduler, recovery, subscriptionOptions }
}

/**
 * Creates a registry-compatible session source whose state is the newest `window` messages.
 * The window publishes once at catch-up; each live batch then publishes a new window in time
 * proportional to the batch, not the window. When retention removes messages behind the
 * session's cursor during recovery, it rebuilds the window from its start instead of failing.
 */
export function createWindowedJetStreamSessionSource<T>(
  runtime: NatsRuntime,
  options: WindowedJetStreamSessionOptions<T>
): (
  accept: (value: JetStreamStateSnapshot<JetStreamMessageWindow<T>>) => Promise<void>
) => JetStreamLease<T> {
  const { window, start, scanLimit, codec, batchPolicy, scheduler, recovery, subscriptionOptions } =
    prepareWindowedSession(options)

  return (accept) =>
    openBatchReducingSession<
      T,
      JetStreamMessageWindow<T>,
      JetStreamStateSnapshot<JetStreamMessageWindow<T>>
    >(
      {
        runtime,
        subscriptionOptions,
        recovery,
        batchPolicy,
        scheduler,
        workBudget: undefined,
        transformError: (error, rebuild) => {
          if (error instanceof JetStreamResumeError && error.code === 'retention-gap') {
            rebuild()
            return new Error(`${error.message}; rebuilding the window`, { cause: error })
          }
          // The consumer reads stream info alongside the tail scan, so either can see it missing.
          if (start === 'tail' && isStreamNotFoundError(error)) {
            return new JetStreamDirectGetError(
              'stream-not-found',
              subscriptionOptions.stream,
              error
            )
          }
          return error
        },
        initialState: () => new MessageWindow<T>([], 0, 0),
        ...(start === 'tail'
          ? {
              // History covers sequences up to the stream's last sequence, read before the
              // scan; the consumer starts after it, so no message is missed or repeated.
              seed: async (signal: AbortSignal) => {
                const { page, lastSequence, epoch } = await readEarlierMessages(runtime, {
                  stream: subscriptionOptions.stream,
                  filter: subscriptionOptions.filter as string,
                  before: undefined,
                  limit: window,
                  scanLimit,
                  codec,
                  signal,
                  confirmRetained: true,
                })
                const messages = [...page.messages]
                return {
                  state: new MessageWindow(messages, 0, messages.length),
                  after: lastSequence,
                  epoch,
                }
              },
            }
          : {}),
        applyBatch: (state, deliveries) => {
          const appended: JetStreamMessage<T>[] = []
          for (const delivery of deliveries) {
            // A duplicate sequence is already in the window or was dropped from it.
            if (delivery.duplicate) continue
            appended.push({
              value: delivery.value,
              subject: delivery.subject,
              sequence: delivery.cursor.sequence,
            })
          }
          return appended.length === 0
            ? state
            : appendToWindow(state as MessageWindow<T>, appended, window)
        },
        buildSnapshot: (base) => base,
      },
      accept
    )
}

/**
 * Defines a validated, shareable session whose state is the newest `window` messages, for
 * `SessionRegistry` and the React, RxJS, and Effect adapters.
 */
export function defineWindowedJetStreamSession<T>(
  runtime: NatsRuntime,
  key: string,
  options: WindowedJetStreamSessionOptions<T>
): SessionDefinition<JetStreamStateSnapshot<JetStreamMessageWindow<T>>> {
  const { window, start, scanLimit, batchPolicy, subscriptionOptions, recovery } =
    prepareWindowedSession(options)
  const windowContract = JSON.stringify({ size: window, start, scanLimit })
  return defineSession({
    key,
    contract: `${sessionContract({ ...subscriptionOptions, recovery })}|window:${windowContract}|${reducingBatchContractSuffix(batchPolicy, undefined)}`,
    source: createWindowedJetStreamSessionSource(runtime, { ...options, recovery }),
  })
}
