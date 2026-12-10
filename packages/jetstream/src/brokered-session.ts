import {
  NATS_RUNTIME_ADAPTER,
  type NatsConnection,
  type NatsRuntime,
  type NatsRuntimeEvent,
} from '@natsail/core'

import type {
  JetStreamFeed,
  JetStreamFeedMessage,
  JetStreamStart,
  JetStreamTransport,
} from './ordered-session.js'

type CoreSubscription = ReturnType<NatsConnection['subscribe']>
type CoreMsg = Parameters<
  NonNullable<NonNullable<Parameters<NatsConnection['subscribe']>[1]>['callback']>
>[1]

export interface BrokeredJetStreamOpenRequest {
  /** The last stream sequence the session applied. Absent when the session starts fresh. */
  readonly afterSequence?: number
  /** Aborts when the session closes before the broker answers. */
  readonly signal: AbortSignal
}

export interface BrokeredJetStreamConsumer {
  /** The subject the broker's push consumer delivers to. */
  readonly deliverSubject: string
  /** The consumer's pending message count when the broker created it. */
  readonly pending: number
}

/**
 * Reaches a push consumer that a trusted broker creates for this client. The broker must create
 * a new consumer on every `open` with `AckPolicy.None`, flow control, and an idle heartbeat of
 * `heartbeatMs`, and the client needs subscribe permission on the deliver subject and publish
 * permission on `$JS.FC.>` for flow control replies.
 */
export interface BrokeredJetStreamTransport {
  open(request: BrokeredJetStreamOpenRequest): Promise<BrokeredJetStreamConsumer>
  /** Asks the broker to delete the consumer. A rejection is reported, not thrown. */
  close(consumer: { readonly deliverSubject: string }): Promise<void>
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
  if (tokens.length < 11 || tokens[0] !== '$JS' || tokens[1] !== 'ACK') return undefined
  const [deliveryCount, streamSequence, deliverySequence, timestampNanos, pending] = tokens
    .slice(6, 11)
    .map((token) => (/^\d+$/.test(token) ? Number(token) : Number.NaN))
  if (
    ![deliveryCount, streamSequence, deliverySequence, pending].every(Number.isSafeInteger) ||
    Number.isNaN(timestampNanos)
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

/** @internal Fails fast on a transport that can never open. */
export function validateBrokeredJetStreamTransport(transport: BrokeredJetStreamTransport): number {
  if (typeof transport?.open !== 'function' || typeof transport.close !== 'function') {
    throw new TypeError('A brokered JetStream transport requires open and close functions')
  }
  const heartbeatMs = transport.heartbeatMs ?? 5_000
  if (!Number.isFinite(heartbeatMs) || heartbeatMs <= 0) {
    throw new RangeError('A brokered JetStream heartbeatMs must be a positive finite number')
  }
  return heartbeatMs
}

/** Consumers this lease left behind; a late delivery from one of them is ignored. */
const RETIRED_CONSUMERS = 16

/**
 * @internal One logical lease's transport. Each attempt asks the broker for a new push consumer
 * and reads it with a Core subscription.
 */
export function brokeredJetStreamTransport(
  runtime: NatsRuntime,
  transport: BrokeredJetStreamTransport
): JetStreamTransport {
  const heartbeatMs = validateBrokeredJetStreamTransport(transport)
  const retired: string[] = []
  const release = async (deliverSubject: string) => {
    try {
      await transport.close({ deliverSubject })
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

  return {
    streamReader: async () => undefined,
    async open(start: JetStreamStart, signal: AbortSignal): Promise<JetStreamFeed> {
      let consumer: BrokeredJetStreamConsumer
      try {
        consumer = await transport.open({
          ...(typeof start === 'object' ? { afterSequence: start.after } : {}),
          signal,
        })
      } catch (error) {
        throw new BrokeredJetStreamError('open-failed', 'The broker did not open a consumer', {
          cause: error,
        })
      }
      const { deliverSubject, pending } = consumer ?? {}
      if (typeof deliverSubject !== 'string' || !/^[^\s*>]+$/.test(deliverSubject)) {
        throw new TypeError('A brokered JetStream deliverSubject must be a concrete subject')
      }
      try {
        if (!Number.isSafeInteger(pending) || pending < 0) {
          throw new TypeError('A brokered JetStream pending count must be a non-negative integer')
        }
        const connection = await runtime.connection()
        return new BrokeredFeed(runtime, connection, consumer, heartbeatMs, retired, () =>
          release(deliverSubject)
        )
      } catch (error) {
        await release(deliverSubject)
        throw error
      }
    },
  }
}

/** Reads a push consumer's deliveries in order, answering flow control as it reaches it. */
class BrokeredFeed implements JetStreamFeed {
  readonly pending: number
  readonly messages: AsyncIterable<JetStreamFeedMessage>

  private readonly queue: Array<JetStreamFeedMessage | (() => void)> = []
  private readonly subscription: CoreSubscription
  private readonly events: AsyncIterator<NatsRuntimeEvent>
  private readonly heartbeat: ReturnType<typeof setInterval>
  private readonly stopped: Promise<void>
  private stop!: () => void
  private wake: (() => void) | undefined
  private done = false
  private failure: unknown
  private identity: string | undefined
  private lastDelivery = 0
  private lastActivity = Date.now()
  private disconnected = false
  private released: Promise<void> | undefined

  constructor(
    runtime: NatsRuntime,
    private readonly connection: NatsConnection,
    consumer: BrokeredJetStreamConsumer,
    heartbeatMs: number,
    private readonly retired: string[],
    private readonly closeConsumer: () => Promise<void>
  ) {
    this.pending = consumer.pending
    this.stopped = new Promise((resolve) => (this.stop = resolve))
    this.messages = { [Symbol.asyncIterator]: () => this.iterate() }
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

  release(): Promise<void> {
    this.end()
    this.released ??= (async () => {
      // A late delivery from this consumer can still reach a reused deliver subject.
      if (this.identity !== undefined) {
        this.retired.push(this.identity)
        if (this.retired.length > RETIRED_CONSUMERS) this.retired.shift()
      }
      await this.closeConsumer()
    })()
    return this.released
  }

  private async *iterate(): AsyncGenerator<JetStreamFeedMessage> {
    while (!this.done) {
      const item = this.queue.shift()
      if (item === undefined) {
        await new Promise<void>((resolve) => (this.wake = resolve))
      } else if (typeof item === 'function') {
        item()
      } else {
        yield item
      }
    }
  }

  private push(item: JetStreamFeedMessage | (() => void)): void {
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
    this.lastActivity = Date.now()
    const headers = message.headers
    if (headers && headers.code > 0) {
      this.receiveStatus(message, headers)
      return
    }
    const info = parseJetStreamAckSubject(message.reply ?? '')
    // Not a consumer delivery.
    if (!info) return
    const identity = `${info.stream} ${info.consumer}`
    if (this.retired.includes(identity)) return
    if (this.identity === undefined) {
      this.identity = identity
    } else if (identity !== this.identity) {
      // The broker replaced the consumer; reopen rather than trust where the new one starts.
      this.fail(
        new BrokeredJetStreamError(
          'delivery-gap',
          `Consumer ${info.consumer} replaced the brokered JetStream consumer`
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
    if (info.deliveryCount > 1) {
      this.fail(
        new TypeError(
          'The brokered JetStream consumer redelivered a message; the broker must create it with AckPolicy.None'
        )
      )
      return
    }
    this.lastDelivery = info.deliverySequence
    this.push({
      subject: message.subject,
      data: message.data,
      ...(headers ? { headers } : {}),
      redelivered: false,
      info: {
        stream: info.stream,
        streamSequence: info.streamSequence,
        pending: info.pending,
      },
    })
  }

  /** Status handling mirrors the push consumer in @nats-io/jetstream 3.5 (lib/pushconsumer.js). */
  private receiveStatus(message: CoreMsg, headers: NonNullable<CoreMsg['headers']>): void {
    const description = headers.description.toLowerCase()
    if (headers.code === 100 && description === 'flowcontrol request') {
      // Answer once every earlier delivery has been read, so the server paces to the reader.
      if (message.reply) this.push(() => message.respond())
      return
    }
    if (headers.code === 100 && description === 'idle heartbeat') {
      const stalled = headers.get('Nats-Consumer-Stalled')
      // The server waits for this flow control reply before it sends more.
      if (stalled) {
        try {
          this.connection.publish(stalled)
        } catch (error) {
          this.fail(error)
          return
        }
      }
      const lastDelivery = Number.parseInt(headers.get('Nats-Last-Consumer') || '0', 10)
      // No later message can reveal a lost tail, so the heartbeat reports it.
      if (lastDelivery > this.lastDelivery) {
        this.fail(
          new BrokeredJetStreamError(
            'delivery-gap',
            `The brokered JetStream consumer sent delivery ${lastDelivery}, but the last one received was ${this.lastDelivery}`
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
