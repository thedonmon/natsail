import type { NatsailBatchPolicy, NatsailScheduler, NatsRuntime } from '@natsail/core'
import { defineSession, type SessionDefinition } from '@natsail/session'

import type { JetStreamMessage } from './load-earlier.js'
import {
  openBatchReducingSession,
  reducingBatchContractSuffix,
  reducingBatchPolicy,
  sessionContract,
  validateRecovery,
  type JetStreamDelivery,
  type JetStreamLease,
  type JetStreamSessionRecoveryOptions,
  type JetStreamStateSnapshot,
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

export type WindowedJetStreamSessionOptions<T> = JetStreamSubscriptionOptions<T> & {
  readonly resume?: never
  /** Number of newest messages the state keeps. A positive integer. */
  readonly window: number
  recovery?: JetStreamSessionRecoveryOptions
  /** Shared delivery bounds for replay and live batches. */
  batchPolicy?: NatsailBatchPolicy<JetStreamDelivery<T>>
  /** Live batch time window. Defaults to 16ms; use 0 to disable time flushes. */
  liveBatchMs?: number
  /** Timer and monotonic clock for state batching when the default host scheduler is unsuitable. */
  scheduler?: NatsailScheduler
}

class MessageWindow<T> implements JetStreamMessageWindow<T> {
  private array: readonly JetStreamMessage<T>[] | undefined

  constructor(
    private readonly items: readonly JetStreamMessage<T>[],
    private readonly start: number,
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
 * Appends to one backing array. Published windows read a fixed range of it, so appending never
 * changes them. Once the dropped prefix reaches the window size, the live range moves to a new
 * array, so each message is copied at most once on average and memory stays under twice the window.
 */
function createWindowWriter<T>(size: number) {
  let items: JetStreamMessage<T>[] = []
  let start = 0
  return {
    append(message: JetStreamMessage<T>): void {
      items.push(message)
      if (items.length - start > size) start = items.length - size
      if (start >= size) {
        items = items.slice(start)
        start = 0
      }
    },
    view(): JetStreamMessageWindow<T> {
      return new MessageWindow(items, start, items.length - start)
    },
  }
}

function prepareWindowedSession<T>(options: WindowedJetStreamSessionOptions<T>) {
  if (!Number.isSafeInteger(options.window) || options.window < 1) {
    throw new RangeError('JetStream session window must be a positive integer')
  }
  if (options.resume) {
    throw new TypeError(
      'A windowed JetStream session cannot resume an event cursor without restoring its window'
    )
  }
  if (options.recovery) validateRecovery(options.recovery)
  const batchPolicy = reducingBatchPolicy(options)
  const {
    window,
    batchPolicy: _batchPolicy,
    liveBatchMs: _liveBatchMs,
    scheduler,
    recovery = {},
    ...subscriptionOptions
  } = options
  return { window, batchPolicy, scheduler, recovery, subscriptionOptions }
}

/**
 * Creates a registry-compatible session source whose state is the newest `window` messages.
 * Replay folds silently and publishes once at catch-up; each live batch then publishes a new
 * window in time proportional to the batch, not the window.
 */
export function createWindowedJetStreamSessionSource<T>(
  runtime: NatsRuntime,
  options: WindowedJetStreamSessionOptions<T>
): (
  accept: (value: JetStreamStateSnapshot<JetStreamMessageWindow<T>>) => Promise<void>
) => JetStreamLease<T> {
  const { window, batchPolicy, scheduler, recovery, subscriptionOptions } =
    prepareWindowedSession(options)

  return (accept) => {
    let writer = createWindowWriter<T>(window)
    return openBatchReducingSession(
      {
        runtime,
        subscriptionOptions,
        recovery,
        batchPolicy,
        scheduler,
        workBudget: undefined,
        initialState: () => {
          writer = createWindowWriter<T>(window)
          return writer.view()
        },
        applyBatch: (state, deliveries) => {
          let appended = false
          for (const delivery of deliveries) {
            // A duplicate sequence is already in the window or was dropped from it.
            if (delivery.duplicate) continue
            writer.append({
              value: delivery.value,
              subject: delivery.subject,
              sequence: delivery.cursor.sequence,
            })
            appended = true
          }
          return appended ? writer.view() : state
        },
        buildSnapshot: (base) => base,
      },
      accept
    )
  }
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
  const effectiveOptions = { ...options, recovery: options.recovery ?? {} }
  const { window, batchPolicy, subscriptionOptions, recovery } =
    prepareWindowedSession(effectiveOptions)
  return defineSession({
    key,
    contract: `${sessionContract({ ...subscriptionOptions, recovery })}|window:${window}|${reducingBatchContractSuffix(batchPolicy, undefined)}`,
    source: createWindowedJetStreamSessionSource(runtime, effectiveOptions),
  })
}
