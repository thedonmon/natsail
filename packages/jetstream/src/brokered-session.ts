import {
  NATS_RUNTIME_ADAPTER,
  type NatsConnection,
  type NatsRuntime,
  type NatsRuntimeDiagnostic,
  type NatsRuntimeEvent,
} from '@natsail/core'

import type {
  JetStreamDecodeFailurePolicy,
  JetStreamFeed,
  JetStreamFeedMessage,
  JetStreamSideSink,
  JetStreamStart,
  JetStreamTransport,
} from './ordered-session.js'
import { JetStreamResumeError } from './resume-error.js'
import { terminalRecoveryError } from './terminal-errors.js'

type CoreSubscription = ReturnType<NatsConnection['subscribe']>
type CoreMsg = Parameters<
  NonNullable<NonNullable<Parameters<NatsConnection['subscribe']>[1]>['callback']>
>[1]

type MsgHdrs = NonNullable<CoreMsg['headers']>

/** A message on a subject the session subscribed to with `listen`. */
export interface BrokeredJetStreamSideMessage {
  readonly subject: string
  readonly reply?: string
  readonly data: Uint8Array
  readonly headers?: MsgHdrs
}

/**
 * What one side subject message does. `side` reaches the session in arrival order with stream
 * deliveries. `refuse` ends the lease with `BrokeredJetStreamRefusedError(reason)`. `restart` says
 * the session's cursor is lost: a reducing session rebuilds from its start, and a delivery-level
 * source fails with `JetStreamResumeError('retention-gap')`. `reopen` ends this attempt and opens
 * again after the cursor, following `recovery`.
 */
export type BrokeredJetStreamSideAction<Side> =
  | { readonly side: Side }
  | { readonly refuse: string }
  | { readonly restart: true }
  | { readonly reopen: true }

/**
 * How `listen` reads a side subject. `core` (the default) hands every message to `read`.
 * `push-consumer` reads a broker's push consumer: flow control and stalled heartbeats are answered
 * in order with the session's other messages, so the server paces to the session, and status
 * messages never reach `read`.
 */
export interface BrokeredJetStreamSideOptions {
  readonly kind?: 'core' | 'push-consumer'
}

/** Reads one side subject message. Return `undefined` to ignore it. */
export type BrokeredJetStreamSideReader<Side> = (
  message: BrokeredJetStreamSideMessage
) => BrokeredJetStreamSideAction<Side> | undefined

export interface BrokeredJetStreamOpenRequest<Side = never> {
  /** The last stream sequence the session applied. Absent when the session starts fresh. */
  readonly afterSequence?: number
  /**
   * The newest `handle` a consumer of this lease returned, or the one a kept checkpoint carries.
   * Absent until the broker returns one.
   */
  readonly handle?: unknown
  /** Aborts when the session closes before the broker answers. */
  readonly signal: AbortSignal
  /**
   * Subscribes to a side subject at once, so call it before sending the open request: a broker may
   * publish there before it replies. The subscription belongs to this attempt and closes with it.
   * Throws a `TypeError` once `open` has settled.
   */
  readonly listen: (
    subject: string,
    read: BrokeredJetStreamSideReader<Side>,
    options?: BrokeredJetStreamSideOptions
  ) => void
}

export interface BrokeredJetStreamCloseRequest {
  readonly deliverSubject: string
  /** The handle of the closed consumer's broker session, if the broker returned one. */
  readonly handle?: unknown
  /**
   * `reopen` when another attempt follows, `suspend` when a session registry keeps the session to
   * resume it, and `close` when the lease closes, aborts, or fails for good.
   */
  readonly reason: 'reopen' | 'suspend' | 'close'
}

export interface BrokeredJetStreamConsumer {
  /** The subject the broker's push consumer delivers to. */
  readonly deliverSubject: string
  /** The consumer's pending message count when the broker created it. */
  readonly pending: number
  /** The stream the consumer reads. When given, a delivery from any other stream fails the attempt. */
  readonly stream?: string
  /**
   * The consumer's name. When given, a delivery from any other consumer on the deliver subject
   * fails the attempt. Without it, the name of the first delivery is used. A broker that reuses
   * both the deliver subject and the consumer name must return it, or a late delivery from the
   * closed consumer cannot be told apart from the new one.
   */
  readonly consumer?: string
  /**
   * Names the broker's session, so a later `open` can resume it instead of creating one. The lease
   * keeps the newest handle and passes it back in `request.handle`.
   */
  readonly handle?: unknown
}

/**
 * Reaches a push consumer that a trusted broker creates for this client. The broker must create
 * a new consumer on every `open` with `AckPolicy.None`, flow control, and an idle heartbeat of
 * `heartbeatMs`, and the client needs subscribe permission on the deliver subject and publish
 * permission on `$JS.FC.>` for flow control replies.
 */
export interface BrokeredJetStreamTransport<Side = never> {
  /**
   * Opens a consumer after `afterSequence`. When the stream no longer holds the message after it,
   * reject with `JetStreamResumeError('retention-gap', ...)`; a reducing session then rebuilds
   * from the start. Reject with `BrokeredJetStreamRefusedError` when the broker
   * refuses for good; any other rejection is retried per `recovery`.
   */
  readonly open: (request: BrokeredJetStreamOpenRequest<Side>) => Promise<BrokeredJetStreamConsumer>
  /**
   * Asks the broker to delete the consumer, once the lease knows what follows it: before the next
   * attempt opens, or when the lease ends. A rejection is reported, not thrown.
   */
  readonly close: (request: BrokeredJetStreamCloseRequest) => Promise<void>
  /**
   * Names what the broker serves through this transport, such as `chat:42`. It is part of a
   * reducing session's contract, so a kept checkpoint is only resumed on the same view.
   */
  readonly scope: string
  /** The consumer's idle heartbeat. Two silent intervals fail the attempt. Defaults to 5,000. */
  readonly heartbeatMs?: number
}

export type BrokeredJetStreamErrorCode =
  | 'open-failed'
  | 'delivery-gap'
  | 'heartbeats-missed'
  | 'reconnected'
  | 'consumer-status'
  | 'subscription-closed'
  | 'reopen-requested'

/** Ends one brokered consumer attempt. Session recovery reopens after the last applied cursor. */
export class BrokeredJetStreamError extends Error {
  readonly name = 'BrokeredJetStreamError'

  constructor(
    readonly code: BrokeredJetStreamErrorCode,
    message: string,
    options?: ErrorOptions
  ) {
    super(message, options)
  }
}

/**
 * The broker refused the session for good, for example because the user may not read the view
 * or lost access to it. It ends the lease without a retry. `reason` is the broker's own code.
 */
export class BrokeredJetStreamRefusedError extends Error {
  readonly name = 'BrokeredJetStreamRefusedError'

  constructor(
    readonly reason: string,
    message = `The broker refused the session: ${reason}`,
    options?: ErrorOptions
  ) {
    super(message, options)
    terminalRecoveryError(this)
  }
}

/** Delivery metadata carried in a JetStream `$JS.ACK` reply subject. */
export interface JetStreamAckMetadata {
  /** Empty when the subject has no domain. */
  readonly domain: string
  readonly accountHash: string
  readonly stream: string
  readonly consumer: string
  readonly deliveryCount: number
  readonly streamSequence: number
  readonly deliverySequence: number
  readonly timestampNanos: number
  readonly pending: number
}

/**
 * Parses a `$JS.ACK` reply subject in both server formats. Mirrors `parseInfo` in
 * @nats-io/jetstream 3.5 (lib/jsmsg.js), which the package does not export:
 * `$JS.ACK.<stream>.<consumer>.<deliveryCount>.<streamSeq>.<deliverySeq>.<timestamp>.<pending>`, and
 * `$JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<deliveryCount>.<streamSeq>.<deliverySeq>.<timestamp>.<pending>[.<random>]`
 * where a domain of `_` means none. Returns undefined for any other subject.
 */
export function parseJetStreamAckSubject(subject: string): JetStreamAckMetadata | undefined {
  const tokens = subject.split('.')
  if (tokens.length === 9) tokens.splice(2, 0, '_', '')
  // 11 tokens, or 12 with the trailing random token.
  if (tokens.length < 11 || tokens.length > 12) return undefined
  if (tokens[0] !== '$JS' || tokens[1] !== 'ACK' || !tokens[4] || !tokens[5]) return undefined
  const [deliveryCount, streamSequence, deliverySequence, timestampNanos, pending] = tokens
    .slice(6, 11)
    .map((token) => (/^\d+$/.test(token) ? Number(token) : Number.NaN))
  if (
    ![deliveryCount, streamSequence, deliverySequence, pending].every(Number.isSafeInteger) ||
    !Number.isFinite(timestampNanos)
  ) {
    return undefined
  }
  return {
    domain: tokens[2] === '_' ? '' : tokens[2]!,
    accountHash: tokens[3]!,
    stream: tokens[4]!,
    consumer: tokens[5]!,
    deliveryCount: deliveryCount!,
    streamSequence: streamSequence!,
    deliverySequence: deliverySequence!,
    timestampNanos: timestampNanos!,
    pending: pending!,
  }
}

const brokerRestarts = new WeakSet<object>()

/** @internal True when the broker said the session's cursor is lost. */
export function isBrokerRestart(error: unknown): boolean {
  return typeof error === 'object' && error !== null && brokerRestarts.has(error)
}

/** @internal Fails fast on a transport that can never open. */
export function validateBrokeredJetStreamTransport(
  transport: BrokeredJetStreamTransport<unknown>
): number {
  if (typeof transport?.open !== 'function' || typeof transport.close !== 'function') {
    throw new TypeError('A brokered JetStream transport requires open and close functions')
  }
  if (typeof transport.scope !== 'string' || transport.scope.length === 0) {
    throw new TypeError('A brokered JetStream transport requires a non-empty scope')
  }
  const heartbeatMs = transport.heartbeatMs ?? 5_000
  if (!Number.isFinite(heartbeatMs) || heartbeatMs <= 0) {
    throw new RangeError('A brokered JetStream heartbeatMs must be a positive finite number')
  }
  return heartbeatMs
}

function streamMismatch(stream: string, expected: string): JetStreamResumeError {
  return new JetStreamResumeError(
    'checkpoint-stream-mismatch',
    `The brokered JetStream consumer reads stream ${stream}, but the cursor is in ${expected}`
  )
}

/** Consumers this lease left behind; a late delivery from one of them is ignored. */
const RETIRED_CONSUMERS = 16

/** A consumer an attempt closed, on the deliver subject it used. */
interface RetiredConsumer {
  readonly deliverSubject: string
  readonly name: string
}

/** @internal A brokered transport that also closes the last consumer once its lease ends. */
export interface BrokeredLeaseTransport extends JetStreamTransport {
  /** Closes the consumer of the last attempt. Runs once the lease has ended. */
  end(reason: 'suspend' | 'close'): Promise<void>
  /** The newest broker session handle. */
  handle(): unknown
}

/**
 * @internal One logical lease's transport. Each attempt asks the broker for a new push consumer
 * and reads it with a Core subscription.
 */
export function brokeredJetStreamTransport(
  runtime: NatsRuntime,
  transport: BrokeredJetStreamTransport<unknown>,
  {
    resumedStream,
    resumedHandle,
    decodeFailurePolicy = 'error',
  }: {
    /** The stream of the cursor the lease resumes after, if any. */
    readonly resumedStream?: string | undefined
    /** The broker session handle the lease resumes, if any. */
    readonly resumedHandle?: unknown
    /** `skip` ignores a side message whose reader throws, with a diagnostic. */
    readonly decodeFailurePolicy?: JetStreamDecodeFailurePolicy | undefined
  } = {}
): BrokeredLeaseTransport {
  const heartbeatMs = validateBrokeredJetStreamTransport(transport)
  const retired: RetiredConsumer[] = []
  // The stream every delivery after a cursor must come from: the resumed cursor's stream, then
  // the stream of the newest delivery. It also names a reopened attempt's starting cursor.
  const lastStream: { value?: string } = resumedStream === undefined ? {} : { value: resumedStream }
  let handle = resumedHandle
  type Released = { readonly deliverSubject: string; readonly handle: unknown }
  // The consumer of the attempt that ended, closed once the lease knows what follows it.
  let ended: Released | undefined
  // The consumer last closed for a reopen. If no later attempt opens one, the lease's end closes
  // its broker session through it.
  let reopened: Released | undefined
  const close = async (consumer: Released, reason: BrokeredJetStreamCloseRequest['reason']) => {
    try {
      await transport.close({
        deliverSubject: consumer.deliverSubject,
        ...(consumer.handle === undefined ? {} : { handle: consumer.handle }),
        reason,
      })
    } catch (error) {
      runtime[NATS_RUNTIME_ADAPTER].reportDiagnostic({
        source: 'jetstream',
        code: 'brokered-close-failed',
        level: 'warning',
        message: 'The broker did not close a brokered JetStream consumer',
        ...(error instanceof Error ? { error } : {}),
      })
    }
  }
  const closeForReopen = async () => {
    const consumer = ended
    ended = undefined
    if (consumer === undefined) return
    reopened = consumer
    await close(consumer, 'reopen')
  }
  const end = async (reason: 'suspend' | 'close') => {
    const consumer = ended
    ended = undefined
    if (consumer !== undefined) return close(consumer, reason)
    // A reopen that never opened a consumer leaves the broker session open; end it as well.
    const last = reopened
    reopened = undefined
    if (last !== undefined && last.handle !== undefined) await close(last, reason)
  }

  return {
    streamReader: async () => undefined,
    end,
    handle: () => handle,
    async open(
      start: JetStreamStart,
      signal: AbortSignal,
      side?: JetStreamSideSink
    ): Promise<JetStreamFeed> {
      // A lease that is closing names why when it ends; never close its consumer for a reopen.
      signal.throwIfAborted()
      await closeForReopen()
      // An attempt that starts over may read any stream; one after a cursor must stay on it.
      if (typeof start !== 'object') delete lastStream.value
      const connection = await runtime.connection()
      signal.throwIfAborted()
      const sides = new SideSubjects(connection, side, decodeFailurePolicy, (diagnostic) =>
        runtime[NATS_RUNTIME_ADAPTER].reportDiagnostic(diagnostic)
      )
      const closeSides = () => sides.close()
      signal.addEventListener('abort', closeSides, { once: true })
      let consumer: BrokeredJetStreamConsumer
      try {
        consumer = await transport.open({
          ...(typeof start === 'object' ? { afterSequence: start.after } : {}),
          ...(handle === undefined ? {} : { handle }),
          signal,
          listen: sides.listen,
        })
      } catch (error) {
        sides.close()
        // A misused `listen`, a lost cursor, or a refusal is not worth retrying.
        if (
          sides.misuse !== undefined ||
          error instanceof JetStreamResumeError ||
          error instanceof BrokeredJetStreamRefusedError
        ) {
          throw sides.misuse ?? error
        }
        throw new BrokeredJetStreamError('open-failed', 'The broker did not open a consumer', {
          cause: error,
        })
      } finally {
        sides.seal()
        signal.removeEventListener('abort', closeSides)
      }
      const { deliverSubject } = consumer ?? {}
      if (typeof deliverSubject !== 'string' || !/^[^\s*>]+$/.test(deliverSubject)) {
        sides.close()
        throw new TypeError('A brokered JetStream deliverSubject must be a concrete subject')
      }
      if (consumer.handle !== undefined) handle = consumer.handle
      reopened = undefined
      const release = () => {
        ended = { deliverSubject, handle }
      }
      try {
        validateConsumer(consumer, lastStream.value)
        // The attempt can close while the broker answers; never subscribe for a closed attempt.
        signal.throwIfAborted()
        return new BrokeredFeed(
          runtime,
          connection,
          consumer,
          heartbeatMs,
          retired,
          lastStream,
          sides,
          release
        )
      } catch (error) {
        sides.close()
        release()
        throw error
      }
    },
  }
}

/** Checks what the broker answered `open` with, beyond its deliver subject. */
function validateConsumer(consumer: BrokeredJetStreamConsumer, expectedStream: string | undefined) {
  if (!Number.isSafeInteger(consumer.pending) || consumer.pending < 0) {
    throw new TypeError('A brokered JetStream pending count must be a non-negative integer')
  }
  for (const name of ['stream', 'consumer'] as const) {
    const value = consumer[name]
    if (value !== undefined && (typeof value !== 'string' || value.length === 0)) {
      throw new TypeError(`A brokered JetStream ${name} must be a non-empty string`)
    }
  }
  if (
    consumer.stream !== undefined &&
    expectedStream !== undefined &&
    consumer.stream !== expectedStream
  ) {
    throw streamMismatch(consumer.stream, expectedStream)
  }
}

/** A queued step of a feed: flow control replies and side subject actions, run in order. */
type FeedStep = (fail: (error: unknown) => void) => void | Promise<void>

/** One attempt's side subject subscriptions. Steps wait here until the attempt's feed exists. */
class SideSubjects {
  readonly steps: FeedStep[] = []
  /** Set by the feed; until then steps wait in `steps`. */
  deliver: ((step: FeedStep) => void) | undefined
  /** The `TypeError` a misused `listen` threw, which fails the attempt for good. */
  misuse: TypeError | undefined
  private readonly subscriptions: CoreSubscription[] = []
  private accepting = true
  private closed = false

  /** Flow control subjects already waiting in the queue, so none is queued twice. */
  private readonly flowControl = new Set<string>()

  constructor(
    private readonly connection: NatsConnection,
    private readonly sink: JetStreamSideSink | undefined,
    private readonly decodeFailurePolicy: JetStreamDecodeFailurePolicy,
    private readonly report: (diagnostic: NatsRuntimeDiagnostic) => void
  ) {}

  readonly listen = (
    subject: string,
    read: BrokeredJetStreamSideReader<unknown>,
    options?: BrokeredJetStreamSideOptions
  ): void => {
    if (!this.accepting) {
      throw new TypeError(
        'A brokered JetStream side subject must be listened to before open settles'
      )
    }
    const kind = options?.kind ?? 'core'
    if (
      typeof subject !== 'string' ||
      !/^\S+$/.test(subject) ||
      typeof read !== 'function' ||
      (kind !== 'core' && kind !== 'push-consumer')
    ) {
      this.misuse ??= new TypeError(
        "A brokered JetStream listen needs a subject, a read function, and a kind of 'core' or 'push-consumer'"
      )
      throw this.misuse
    }
    if (this.closed) return
    const subscription = this.connection.subscribe(subject, {
      callback: (error, message) => {
        if (this.closed) return
        if (error) {
          this.fail(
            new BrokeredJetStreamError('subscription-closed', error.message, { cause: error })
          )
        } else if (kind === 'push-consumer' && (message.headers?.code ?? 0) > 0) {
          this.receiveStatus(message, message.headers!)
        } else {
          this.receive(subject, read, message)
        }
      },
    })
    this.subscriptions.push(subscription)
    void subscription.closed.then((error) => {
      if (!this.closed) {
        this.fail(
          new BrokeredJetStreamError(
            'subscription-closed',
            `The brokered JetStream side subscription to ${subject} closed`,
            error ? { cause: error } : undefined
          )
        )
      }
    })
  }

  /** Refuses later `listen` calls. */
  seal(): void {
    this.accepting = false
  }

  close(): void {
    this.accepting = false
    if (this.closed) return
    this.closed = true
    for (const subscription of this.subscriptions) subscription.unsubscribe()
  }

  private fail(error: unknown): void {
    this.enqueue(() => {
      throw error
    })
  }

  /** A side push consumer's status: flow control and stalled heartbeats wait their turn. */
  private receiveStatus(message: CoreMsg, headers: NonNullable<CoreMsg['headers']>): void {
    if (headers.code !== 100) return
    const description = headers.description.toLowerCase()
    const reply =
      description === 'flowcontrol request'
        ? message.reply
        : description === 'idle heartbeat'
          ? headers.get('Nats-Consumer-Stalled')
          : undefined
    if (!reply || this.flowControl.has(reply)) return
    this.flowControl.add(reply)
    this.enqueue(() => {
      this.flowControl.delete(reply)
      if (!this.closed) this.connection.publish(reply)
    })
  }

  private enqueue(step: FeedStep): void {
    if (this.deliver) this.deliver(step)
    else this.steps.push(step)
  }

  private receive(
    subject: string,
    read: BrokeredJetStreamSideReader<unknown>,
    message: CoreMsg
  ): void {
    let action: BrokeredJetStreamSideAction<unknown> | undefined
    try {
      action = read({
        subject: message.subject,
        ...(message.reply ? { reply: message.reply } : {}),
        data: message.data,
        ...(message.headers ? { headers: message.headers } : {}),
      })
    } catch (cause) {
      const error = new Error(`The brokered JetStream reader for ${subject} failed`, { cause })
      if (this.decodeFailurePolicy === 'skip') {
        this.report({
          source: 'jetstream',
          code: 'decode-skipped',
          level: 'warning',
          message: error.message,
          error,
          details: { subject: message.subject },
        })
        return
      }
      // Like a payload the codec rejects, a message the reader cannot read is terminal.
      this.fail(terminalRecoveryError(error))
      return
    }
    if (action === undefined) return
    const sink = this.sink
    if (typeof action === 'object' && action !== null) {
      if ('side' in action) {
        const value = action.side
        if (sink) {
          this.enqueue((fail) => sink(value, fail))
          return
        }
        this.fail(
          new TypeError('The broker sent a side value, but the session has no side value handler')
        )
        return
      }
      if ('refuse' in action && typeof action.refuse === 'string') {
        this.fail(new BrokeredJetStreamRefusedError(action.refuse))
        return
      }
      if ('restart' in action && action.restart === true) {
        const error = new JetStreamResumeError(
          'retention-gap',
          'The broker lost the session cursor'
        )
        brokerRestarts.add(error)
        this.fail(error)
        return
      }
      if ('reopen' in action && action.reopen === true) {
        this.fail(new BrokeredJetStreamError('reopen-requested', 'The broker asked to reopen'))
        return
      }
    }
    this.fail(
      new TypeError(`The brokered JetStream reader for ${subject} returned an unknown action`)
    )
  }
}

/** Reads a push consumer's deliveries in order, answering flow control as it reaches it. */
class BrokeredFeed implements JetStreamFeed {
  readonly pending: number
  readonly stream: string | undefined
  readonly messages: AsyncIterable<JetStreamFeedMessage>

  private readonly queue: Array<JetStreamFeedMessage | FeedStep> = []
  private readonly early: FeedStep[]
  private readonly subscription: CoreSubscription
  private readonly events: AsyncIterator<NatsRuntimeEvent>
  private readonly heartbeat: ReturnType<typeof setInterval>
  private readonly stopped: Promise<void>
  private stop!: () => void
  private wake: (() => void) | undefined
  private done = false
  private failure: unknown
  private readonly deliverSubject: string
  private readonly consumerStream: string | undefined
  private consumerName: string | undefined
  /** Flow control subjects waiting in `queue` for a reply. */
  private readonly reportedRetired = new Set<string>()
  private readonly flowControl = new Set<string>()
  private lastDelivery = 0
  private lastActivity = Date.now()
  private disconnected = false
  private released = false

  constructor(
    private readonly runtime: NatsRuntime,
    private readonly connection: NatsConnection,
    consumer: BrokeredJetStreamConsumer,
    heartbeatMs: number,
    private readonly retired: RetiredConsumer[],
    private readonly lastStream: { value?: string },
    private readonly sides: SideSubjects,
    /** Hands the consumer to the lease, which closes it once it knows what follows. */
    private readonly closeConsumer: () => void
  ) {
    this.pending = consumer.pending
    this.deliverSubject = consumer.deliverSubject
    this.consumerStream = consumer.stream
    this.consumerName = consumer.consumer
    this.stream = consumer.stream ?? lastStream.value
    // A broker may reuse a consumer name; the one it names now is not retired.
    if (consumer.consumer !== undefined) {
      const index = retired.findIndex(
        (entry) => entry.deliverSubject === this.deliverSubject && entry.name === consumer.consumer
      )
      if (index >= 0) retired.splice(index, 1)
    }
    this.stopped = new Promise((resolve) => (this.stop = resolve))
    this.messages = { [Symbol.asyncIterator]: () => this.iterate() }
    // Side messages that arrived while the broker answered run in `prepare`, before the attempt
    // reports ready; later ones queue in order with deliveries.
    this.early = sides.steps.splice(0)
    sides.deliver = (step) => this.push(step)
    this.subscription = connection.subscribe(consumer.deliverSubject, {
      callback: (error, message) => this.receive(error, message),
    })
    void this.subscription.closed.then((error) => {
      this.fail(
        new BrokeredJetStreamError(
          'subscription-closed',
          'The brokered JetStream subscription closed',
          error ? { cause: error } : undefined
        )
      )
    })
    this.heartbeat = setInterval(() => {
      if (!this.disconnected && Date.now() - this.lastActivity > 2 * heartbeatMs) {
        this.fail(
          new BrokeredJetStreamError(
            'heartbeats-missed',
            'The brokered JetStream consumer missed two heartbeats'
          )
        )
      }
    }, heartbeatMs)
    this.events = runtime.events[Symbol.asyncIterator]()
    void this.watchConnection()
  }

  async close(): Promise<void> {
    this.end()
  }

  async closed(): Promise<unknown> {
    await this.stopped
    return this.failure
  }

  async prepare(): Promise<void> {
    for (const step of this.early.splice(0)) {
      if (this.done) break
      // A step that fails later, such as a side value whose batch fails, ends the feed.
      await step((error) => this.fail(error))
    }
    // A failure the feed saw meanwhile, such as a closed subscription, fails the attempt too.
    if (this.failure !== undefined) throw this.failure
  }

  async release(): Promise<void> {
    this.end()
    if (this.released) return
    this.released = true
    // A late delivery from this consumer can still reach a reused deliver subject.
    if (this.consumerName !== undefined) {
      this.retired.push({ deliverSubject: this.deliverSubject, name: this.consumerName })
      if (this.retired.length > RETIRED_CONSUMERS) this.retired.shift()
    }
    this.closeConsumer()
  }

  private async *iterate(): AsyncGenerator<JetStreamFeedMessage> {
    while (!this.done) {
      const item = this.queue.shift()
      if (item === undefined) {
        await new Promise<void>((resolve) => (this.wake = resolve))
      } else if (typeof item === 'function') {
        try {
          await item((error) => this.fail(error))
        } catch (error) {
          this.fail(error)
        }
      } else {
        yield item
      }
    }
  }

  private push(item: JetStreamFeedMessage | FeedStep): void {
    this.queue.push(item)
    this.wake?.()
  }

  private fail(error: unknown): void {
    if (this.done) return
    this.failure = error
    this.end()
  }

  private end(): void {
    if (this.done) return
    this.done = true
    this.queue.length = 0
    clearInterval(this.heartbeat)
    this.subscription.unsubscribe()
    this.sides.close()
    void this.events.return?.()
    this.wake?.()
    this.stop()
  }

  private async watchConnection(): Promise<void> {
    // The first event is the current state.
    for (let next = await this.events.next(); !next.done; next = await this.events.next()) {
      const event = next.value
      if (event.type !== 'status') continue
      if (event.state === 'connected') {
        if (this.disconnected) {
          // The consumer may have pushed into the gap, so reopen after the cursor.
          this.fail(new BrokeredJetStreamError('reconnected', 'The connection reconnected'))
        }
      } else if (event.state !== 'idle' && event.state !== 'connecting') {
        this.disconnected = true
      }
    }
  }

  private receive(error: Error | null, message: CoreMsg): void {
    if (this.done) return
    if (error) {
      this.fail(new BrokeredJetStreamError('subscription-closed', error.message, { cause: error }))
      return
    }
    // Deliveries carry their stream subject; only status messages use the deliver subject,
    // as in the push consumer of @nats-io/jetstream 3.5 (lib/pushconsumer.js).
    if (message.subject === this.deliverSubject) {
      const headers = message.headers
      if (headers && headers.code > 0) this.receiveStatus(message, headers)
      return
    }
    const info = parseJetStreamAckSubject(message.reply ?? '')
    // Not a consumer delivery.
    if (!info) return
    // Only a reused deliver subject can carry a late delivery from a consumer already closed.
    if (
      this.retired.some(
        (entry) => entry.deliverSubject === this.deliverSubject && entry.name === info.consumer
      )
    ) {
      this.reportRetired(info.consumer)
      return
    }
    if (this.consumerName === undefined) {
      this.consumerName = info.consumer
    } else if (info.consumer !== this.consumerName) {
      // The broker replaced the consumer; reopen rather than trust where the new one starts.
      this.fail(
        new BrokeredJetStreamError(
          'delivery-gap',
          `Consumer ${info.consumer} replaced the brokered JetStream consumer`
        )
      )
      return
    }
    if (this.consumerStream !== undefined && info.stream !== this.consumerStream) {
      this.fail(
        new TypeError(
          `The brokered JetStream consumer delivered from stream ${info.stream}, not ${this.consumerStream}`
        )
      )
      return
    }
    if (this.lastStream.value !== undefined && info.stream !== this.lastStream.value) {
      this.fail(streamMismatch(info.stream, this.lastStream.value))
      return
    }
    this.lastActivity = Date.now()
    if (info.deliveryCount > 1) {
      this.fail(
        new TypeError(
          'The brokered JetStream consumer redelivered a message; the broker must create it with AckPolicy.None'
        )
      )
      return
    }
    if (info.deliverySequence !== this.lastDelivery + 1) {
      this.fail(
        new BrokeredJetStreamError(
          'delivery-gap',
          `The brokered JetStream consumer skipped from delivery ${this.lastDelivery} to ${info.deliverySequence}`
        )
      )
      return
    }
    this.lastDelivery = info.deliverySequence
    this.lastStream.value = info.stream
    this.push({
      subject: message.subject,
      data: message.data,
      ...(message.headers ? { headers: message.headers } : {}),
      redelivered: false,
      info: {
        stream: info.stream,
        streamSequence: info.streamSequence,
        pending: info.pending,
      },
    })
  }

  /** Reports, once per consumer and attempt, deliveries dropped from a closed consumer. */
  private reportRetired(consumer: string): void {
    if (this.reportedRetired.has(consumer)) return
    this.reportedRetired.add(consumer)
    this.runtime[NATS_RUNTIME_ADAPTER].reportDiagnostic({
      source: 'jetstream',
      code: 'brokered-retired-delivery',
      level: 'warning',
      message: `Ignoring deliveries from closed consumer ${consumer} on a reused deliver subject; a broker that reuses consumer names there must return consumer from open`,
      details: { consumer },
    })
  }

  /**
   * Replies to a flow control subject once every earlier delivery has been read, so the server
   * paces to the reader. A subject already waiting in the queue is not queued twice.
   */
  private replyFlowControl(subject: string): void {
    if (this.flowControl.has(subject)) return
    this.flowControl.add(subject)
    this.push(() => {
      this.flowControl.delete(subject)
      this.connection.publish(subject)
    })
  }

  /** Status handling follows the push consumer in @nats-io/jetstream 3.5 (lib/pushconsumer.js). */
  private receiveStatus(message: CoreMsg, headers: NonNullable<CoreMsg['headers']>): void {
    this.lastActivity = Date.now()
    const description = headers.description.toLowerCase()
    if (headers.code === 100 && description === 'flowcontrol request') {
      if (message.reply) this.replyFlowControl(message.reply)
      return
    }
    if (headers.code === 100 && description === 'idle heartbeat') {
      const stalled = headers.get('Nats-Consumer-Stalled')
      // The server waits for this reply. It joins the queue like any flow control reply, so a
      // reader that is behind keeps pacing the server; once the queue drains it is sent at once.
      if (stalled) {
        this.replyFlowControl(stalled)
        return
      }
      const lastConsumer = headers.get('Nats-Last-Consumer')
      // No later message can reveal a lost tail, so the heartbeat reports it. A different count
      // also means another consumer now sends to this subject.
      if (lastConsumer && Number.parseInt(lastConsumer, 10) !== this.lastDelivery) {
        this.fail(
          new BrokeredJetStreamError(
            'delivery-gap',
            `The brokered JetStream consumer sent delivery ${lastConsumer}, but the last one received was ${this.lastDelivery}`
          )
        )
      }
      return
    }
    if (headers.code === 100) return
    this.fail(
      new BrokeredJetStreamError(
        'consumer-status',
        `The brokered JetStream consumer reported ${headers.code} ${headers.description}`
      )
    )
  }
}
