import { AckPolicy, DeliverPolicy, jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { createInbox, type Msg } from '@nats-io/nats-core'
import { afterEach, describe, expect, it } from 'vitest'

import {
  createNatsRuntime,
  natsCodecs,
  type NatsRuntimeEvent,
} from '@natsail/core'
import {
  BrokeredJetStreamError,
  BrokeredJetStreamRefusedError,
  createBrokeredJetStreamSessionSource,
  createReducingJetStreamSessionSource,
  defineReducingJetStreamSession,
  JetStreamDecodeError,
  JetStreamResumeError,
  type BrokeredJetStreamCloseRequest,
  type BrokeredJetStreamConsumer,
  type BrokeredJetStreamOpenRequest,
  type BrokeredJetStreamSideAction,
  type BrokeredJetStreamSessionSourceOptions,
  type BrokeredJetStreamTransport,
  type JetStreamDelivery,
  type JetStreamStateReducer,
  type JetStreamStateSnapshot,
} from '@natsail/jetstream'

import {
  createSessionRegistry,
  type CursorSessionSource,
  type SessionSourceStart,
} from '@natsail/session'

import { connectToTestNats, uniqueSubject } from './helpers.js'

const HEARTBEAT_MS = 500
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
const json = natsCodecs.json<number>()

type OpenReply =
  | BrokeredJetStreamConsumer
  | { error: string; retentionGap?: true; refused?: true }

describe('brokered JetStream push consumers', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  })

  /**
   * A tiny trusted broker: a Core responder that creates a real push consumer (flow control,
   * idle heartbeats, AckNone) for each open and deletes it on close.
   */
  async function fixture(prefix: string, heartbeatMs = HEARTBEAT_MS, maxMessages?: number) {
    const admin = await connectToTestNats()
    const manager = await jetstreamManager(admin)
    const client = jetstream(admin)
    const stream = `BROKERED_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const subject = uniqueSubject(prefix)
    await manager.streams.add({
      name: stream,
      subjects: [subject],
      storage: StorageType.Memory,
      ...(maxMessages === undefined ? {} : { max_msgs: maxMessages }),
    })
    const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
    const events: NatsRuntimeEvent[] = []
    void (async () => {
      for await (const event of runtime.events) events.push(event)
    })()

    const broker = {
      opens: [] as Array<number | undefined>,
      closes: [] as string[],
      /** The handle each open passed, and each close's reason and handle. */
      handles: [] as unknown[],
      closeRequests: [] as Array<Omit<BrokeredJetStreamCloseRequest, 'deliverSubject'>>,
      /** The side subject the client listens to for each open. */
      sideSubjects: [] as string[],
      /** Side actions published to the open's side subject before the broker replies. */
      beforeReply: [] as BrokeredJetStreamSideAction<string>[],
      /** Side actions published before the reply to every open. */
      beforeEveryReply: [] as BrokeredJetStreamSideAction<string>[],
      /** Hand out a broker session handle, keeping the one the client passes back. */
      sessions: false,
      /** Consumer name by deliver subject. */
      consumers: new Map<string, string>(),
      /** Reuse one per-user deliver subject instead of a fresh inbox per open. */
      deliverSubject: undefined as string | undefined,
      /** Idle heartbeat of each next consumer; falls back to HEARTBEAT_MS. */
      heartbeats: [] as number[],
      rejections: 0,
      /** Report a retention gap on this many next opens after a cursor, as after a session expired. */
      gaps: 0,
      /** Acknowledge closes without deleting, as if the broker lost them. */
      keepClosed: false,
      /** Name the stream and consumer in each open reply. */
      named: false,
      /** Open at `afterSequence` itself rather than the message after it. */
      openAtCursor: false,
      /** Refuse every open for good with this reason. */
      refuse: undefined as string | undefined,
      /** Give every consumer this name, as a broker that keeps one name per session does. */
      consumerName: undefined as string | undefined,
      /** Serve another stream than the fixture's from the next open. */
      stream: undefined as string | undefined,
    }
    const openSubject = uniqueSubject(`${prefix}-open`)
    const closeSubject = uniqueSubject(`${prefix}-close`)
    const reply = (message: Msg, value: unknown) => message.respond(JSON.stringify(value))
    const consumerStreams = new Map<string, string>()
    const openResponder = admin.subscribe(openSubject, {
      callback: (_error, message) => void open(message),
    })
    let sessionCount = 0
    async function open(message: Msg) {
      const { afterSequence, handle, sideSubject } = message.json<{
        afterSequence?: number
        handle?: string
        sideSubject: string
      }>()
      broker.opens.push(afterSequence)
      broker.handles.push(handle)
      broker.sideSubjects.push(sideSubject)
      for (const action of [...broker.beforeReply.splice(0), ...broker.beforeEveryReply]) {
        admin.publish(sideSubject, JSON.stringify(action))
      }
      if (broker.refuse !== undefined) {
        reply(message, { error: broker.refuse, refused: true })
        return
      }
      if (broker.rejections > 0) {
        broker.rejections -= 1
        reply(message, { error: 'broker unavailable' })
        return
      }
      const served = broker.stream ?? stream
      if (afterSequence !== undefined && broker.gaps > 0) {
        broker.gaps -= 1
        reply(message, { error: 'session expired and retention passed the cursor', retentionGap: true })
        return
      }
      if (afterSequence !== undefined) {
        const { state } = await manager.streams.info(served)
        if (afterSequence + 1 < state.first_seq) {
          reply(message, { error: `sequence ${afterSequence + 1} is gone`, retentionGap: true })
          return
        }
      }
      const deliverSubject = broker.deliverSubject ?? createInbox()
      const info = await manager.consumers.add(served, {
        ...(broker.consumerName === undefined ? {} : { name: broker.consumerName }),
        deliver_subject: deliverSubject,
        ack_policy: AckPolicy.None,
        flow_control: true,
        idle_heartbeat: (broker.heartbeats.shift() ?? heartbeatMs) * 1_000_000,
        ...(afterSequence === undefined
          ? { deliver_policy: DeliverPolicy.All }
          : {
              deliver_policy: DeliverPolicy.StartSequence,
              opt_start_seq: broker.openAtCursor ? afterSequence : afterSequence + 1,
            }),
      })
      broker.consumers.set(deliverSubject, info.name)
      consumerStreams.set(deliverSubject, served)
      reply(message, {
        deliverSubject,
        pending: info.num_pending,
        ...(broker.named ? { stream: served, consumer: info.name } : {}),
        ...(broker.sessions ? { handle: handle ?? `session-${(sessionCount += 1)}` } : {}),
      })
    }
    const closeResponder = admin.subscribe(closeSubject, {
      callback: (_error, message) => void close(message),
    })
    async function close(message: Msg) {
      const { deliverSubject, ...request } = message.json<BrokeredJetStreamCloseRequest>()
      broker.closes.push(deliverSubject)
      broker.closeRequests.push(request)
      const name = broker.consumers.get(deliverSubject)
      if (name && !broker.keepClosed) {
        await manager.consumers
          .delete(consumerStreams.get(deliverSubject) ?? stream, name)
          .catch(() => undefined)
      }
      reply(message, {})
    }
    const listened: Array<BrokeredJetStreamOpenRequest<string>['listen']> = []
    const transport: BrokeredJetStreamTransport<string> = {
      scope: 'values',
      heartbeatMs,
      async open({ afterSequence, handle, signal, listen }) {
        // Listen before asking, so a side message the broker sends before it replies arrives.
        const sideSubject = createInbox()
        // An empty message, such as a probe for subscribers, is ignored.
        listen(sideSubject, ({ data }) =>
          data.length === 0
            ? undefined
            : (JSON.parse(new TextDecoder().decode(data)) as BrokeredJetStreamSideAction<string>)
        )
        listened.push(listen)
        const response = await runtime.request<OpenReply>({
          subject: openSubject,
          data: JSON.stringify({ afterSequence, handle, sideSubject }),
          codec: natsCodecs.json<OpenReply>(),
          signal,
        })
        if ('error' in response) {
          if (response.refused) throw new BrokeredJetStreamRefusedError(response.error)
          throw response.retentionGap
            ? new JetStreamResumeError('retention-gap', response.error)
            : new Error(response.error)
        }
        return response
      },
      async close(request) {
        await runtime.request({
          subject: closeSubject,
          data: JSON.stringify(request),
          codec: natsCodecs.json<unknown>(),
        })
      },
    }

    cleanups.push(async () => {
      await runtime.close().catch(() => undefined)
      openResponder.unsubscribe()
      closeResponder.unsubscribe()
      await manager.streams.delete(stream).catch(() => undefined)
      await admin.drain()
    })

    const publish = async (...values: number[]) => {
      for (const value of values) await client.publish(subject, JSON.stringify(value))
    }
    const streamConsumers = async () => {
      const names: string[] = []
      for await (const info of manager.consumers.list(stream)) names.push(info.name)
      return names
    }
    /** A Core request finds no responder once nothing subscribes to the subject. */
    const hasSubscriber = (deliverSubject: string) =>
      admin.request(deliverSubject, '', { timeout: 200 }).then(
        () => true,
        (error: { isNoResponders?: () => boolean }) => error.isNoResponders?.() !== true
      )
    /** Publishes a side action to the newest open's side subject. */
    const side = async (action: BrokeredJetStreamSideAction<string>) => {
      admin.publish(broker.sideSubjects.at(-1)!, JSON.stringify(action))
      await admin.flush()
    }
    const retrying = () =>
      events.flatMap((event) =>
        event.type === 'diagnostic' && event.code === 'session-retrying' ? [event.error] : []
      )

    return {
      admin,
      broker,
      client,
      events,
      hasSubscriber,
      listened,
      manager,
      publish,
      retrying,
      runtime,
      side,
      stream,
      streamConsumers,
      subject,
      transport,
    }
  }

  type Setup = Awaited<ReturnType<typeof fixture>>

  function deliveries(
    setup: Setup,
    options: Partial<BrokeredJetStreamSessionSourceOptions<number, string>> = {},
    start: SessionSourceStart<number> = 'start'
  ) {
    const source = createBrokeredJetStreamSessionSource(setup.runtime, {
      transport: setup.transport,
      codec: json,
      recovery: { delayMs: 0 },
      ...options,
    }) satisfies CursorSessionSource<JetStreamDelivery<number>, number>
    const received: JetStreamDelivery<number>[] = []
    const lease = source(async (delivery) => {
      received.push(delivery)
    }, start)
    cleanups.unshift(() => lease.close().catch(() => undefined))
    const values = () => received.map((delivery) => delivery.value)
    return { lease, received, values }
  }

  it('publishes one snapshot at catch-up, then reduces live deliveries', async () => {
    const setup = await fixture('brokered-catch-up')
    await setup.publish(1, 2, 3)
    const snapshots: JetStreamStateSnapshot<readonly number[]>[] = []
    const lease = createReducingJetStreamSessionSource(
      setup.runtime,
      { transport: setup.transport, codec: json },
      {
        scope: 'values',
        initial: (): readonly number[] => [],
        reduce: (state, { value }) => [...state, value],
      }
    )(async (snapshot) => {
      snapshots.push(snapshot)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))

    await lease.caughtUp
    await setup.publish(4)
    await expect.poll(() => snapshots.at(-1)?.data).toEqual([1, 2, 3, 4])

    expect(snapshots.map(({ phase, data }) => [phase, data])).toEqual([
      ['replaying', []],
      ['live', [1, 2, 3]],
      ['live', [1, 2, 3, 4]],
    ])
    expect(snapshots.at(-1)?.cursor).toEqual({ stream: setup.stream, sequence: 4 })
    expect(setup.broker.opens).toEqual([undefined])
  })

  it('resumes a kept session after its cursor through a session registry', async () => {
    const setup = await fixture('brokered-retained')
    await setup.publish(1, 2, 3)
    const registry = createSessionRegistry({ retain: {} })
    cleanups.unshift(() => registry.close())
    const definition = defineReducingJetStreamSession(
      setup.runtime,
      'values',
      { transport: setup.transport, codec: json },
      { scope: 'values', initial: (): readonly number[] => [], reduce: (state, { value }) => [...state, value] }
    )
    const first = registry.acquire(definition)
    await first.ready
    await first.release()

    await setup.publish(4)
    const second = registry.acquire(definition)
    expect(second.getSnapshot().value).toMatchObject({ phase: 'resuming', data: [1, 2, 3] })
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({ phase: 'live', data: [1, 2, 3, 4] })
    expect(setup.broker.opens).toEqual([undefined, 3])
  })

  it('rebuilds once from the start when the broker no longer has the kept cursor', async () => {
    const setup = await fixture('brokered-retained-gap', HEARTBEAT_MS, 2)
    await setup.publish(1, 2)
    const registry = createSessionRegistry({ retain: {} })
    cleanups.unshift(() => registry.close())
    const definition = defineReducingJetStreamSession(
      setup.runtime,
      'values',
      { transport: setup.transport, codec: json },
      { scope: 'values', initial: (): readonly number[] => [], reduce: (state, { value }) => [...state, value] }
    )
    const first = registry.acquire(definition)
    await first.ready
    await first.release()

    // The stream keeps two messages, so sequence 3 is gone before the resume.
    await setup.publish(3, 4, 5)
    const second = registry.acquire(definition)
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({ phase: 'live', data: [4, 5] })
    expect(setup.broker.opens).toEqual([undefined, 2, undefined])
  })

  it('never resumes a kept checkpoint through a transport with another scope', async () => {
    const setup = await fixture('brokered-retained-scope')
    await setup.publish(1, 2)
    const registry = createSessionRegistry({ retain: {} })
    cleanups.unshift(() => registry.close())
    const define = (scope: string) =>
      defineReducingJetStreamSession(
        setup.runtime,
        'values',
        { transport: { ...setup.transport, scope }, codec: json },
        { scope: 'values', initial: (): readonly number[] => [], reduce: (state, { value }) => [...state, value] }
      )
    const first = registry.acquire(define('values'))
    await first.ready
    await first.release()

    const second = registry.acquire(define('other-view'))
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({ data: [1, 2] })
    expect(setup.broker.opens).toEqual([undefined, undefined])
  })

  it('rebuilds once when the broker now serves another stream than the kept cursor', async () => {
    const setup = await fixture('brokered-retained-stream')
    await setup.publish(1, 2)
    const registry = createSessionRegistry({ retain: {} })
    cleanups.unshift(() => registry.close())
    const definition = defineReducingJetStreamSession(
      setup.runtime,
      'values',
      { transport: setup.transport, codec: json },
      { scope: 'values', initial: (): readonly number[] => [], reduce: (state, { value }) => [...state, value] }
    )
    const first = registry.acquire(definition)
    await first.ready
    await first.release()

    // The broker now serves another stream, which has messages after the kept sequence.
    const other = `${setup.stream}_OTHER`
    const otherSubject = `${setup.subject}.other`
    await setup.manager.streams.add({ name: other, subjects: [otherSubject], storage: StorageType.Memory })
    cleanups.push(() => setup.manager.streams.delete(other).then(() => undefined))
    for (const value of [7, 8, 9, 10]) await setup.client.publish(otherSubject, JSON.stringify(value))
    setup.broker.stream = other

    const second = registry.acquire(definition)
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({ phase: 'live', data: [7, 8, 9, 10] })
    expect(setup.broker.opens).toEqual([undefined, 2, undefined])
  })

  it('publishes replay progress over the last published data only when asked', async () => {
    const setup = await fixture('brokered-progress')
    await setup.publish(...Array.from({ length: 40 }, (_, index) => index + 1))
    const snapshots: JetStreamStateSnapshot<readonly number[]>[] = []
    const lease = createReducingJetStreamSessionSource(
      setup.runtime,
      { transport: setup.transport, codec: json, batchPolicy: { maxItems: 8 }, replayProgressMs: 0 },
      {
        scope: 'values',
        initial: (): readonly number[] => [],
        reduce: (state, { value }) => [...state, value],
      }
    )(async (snapshot) => {
      snapshots.push(snapshot)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await lease.caughtUp

    const [first, ...rest] = snapshots
    const progress = rest.filter(({ phase }) => phase === 'replaying')
    expect(progress.length).toBeGreaterThan(1)
    for (const snapshot of progress) {
      // The state being built never shows; only the counts move.
      expect(snapshot.data).toBe(first!.data)
      expect(snapshot.replay.delivered + snapshot.replay.remaining!).toBe(40)
    }
    const delivered = progress.map(({ replay }) => replay.delivered)
    expect(delivered).toEqual([...delivered].sort((a, b) => a - b))
    expect(snapshots.at(-1)).toMatchObject({ phase: 'live', replay: { delivered: 40, remaining: 0 } })
    expect(snapshots.at(-1)!.data).toHaveLength(40)
  })

  it('starts after a cursor and reports replay until it catches up', async () => {
    const setup = await fixture('brokered-resume')
    await setup.publish(1, 2, 3, 4, 5)
    const { lease, received, values } = deliveries(setup, {}, { after: 2 })

    const catchUp = await lease.caughtUp
    expect(catchUp).toMatchObject({ delivered: 3, cursor: { sequence: 5 } })
    expect(lease.inspect()).toMatchObject({ phase: 'live', initialPending: 3, remaining: 0 })
    await setup.publish(6)
    await expect.poll(values).toEqual([3, 4, 5, 6])

    expect(received.map(({ cursor, replay }) => [cursor.sequence, replay])).toEqual([
      [3, 'initial'],
      [4, 'initial'],
      [5, 'initial'],
      [6, 'live'],
    ])
    expect(setup.broker.opens).toEqual([2])
  })

  it('answers flow control through a burst larger than the flow control window', async () => {
    // Heartbeats slower than the test, so a stalled heartbeat cannot stand in for a reply.
    const setup = await fixture('brokered-flow-control', 60_000)
    const flowControl: string[] = []
    const watcher = setup.admin.subscribe('$JS.FC.>', {
      callback: (_error, message) => {
        flowControl.push(message.subject)
      },
    })
    cleanups.unshift(async () => watcher.unsubscribe())
    const payload = JSON.stringify('x'.repeat(64 * 1024))
    const count = 400
    await Promise.all(
      Array.from({ length: count }, () => setup.client.publish(setup.subject, payload))
    )

    const { lease, received } = deliveries(setup)
    await lease.caughtUp

    expect(received.map(({ cursor }) => cursor.sequence)).toEqual(
      Array.from({ length: count }, (_, index) => index + 1)
    )
    expect(flowControl.length).toBeGreaterThan(0)
    expect(setup.broker.opens).toEqual([undefined])
  })

  it('keeps the server paced while the reader is busy, through stalled heartbeats', async () => {
    const setup = await fixture('brokered-stalled')
    const flowControl: string[] = []
    const watcher = setup.admin.subscribe('$JS.FC.>', {
      callback: (_error, message) => {
        flowControl.push(message.subject)
      },
    })
    cleanups.unshift(async () => watcher.unsubscribe())
    const payload = JSON.stringify('x'.repeat(64 * 1024))
    await Promise.all(Array.from({ length: 400 }, () => setup.client.publish(setup.subject, payload)))

    // The reader holds the first delivery. The server stalls on its first flow control request
    // and names it in heartbeats; the reply waits until the reader reaches it, so the server
    // never pushes past what the reader has read.
    let release!: () => void
    const held = new Promise<void>((resolve) => (release = resolve))
    const source = createBrokeredJetStreamSessionSource(setup.runtime, {
      transport: setup.transport,
      codec: natsCodecs.json<unknown>(),
      recovery: { delayMs: 0 },
    })
    let delivered = 0
    const lease = source(async () => {
      delivered += 1
      if (delivered === 1) await held
    }, 'start')
    cleanups.unshift(() => lease.close().catch(() => undefined))

    await sleep(HEARTBEAT_MS * 4)
    expect(delivered).toBe(1)
    expect(flowControl).toEqual([])
    expect(lease.inspect().phase).toBe('replaying')
    release()
    await lease.caughtUp
    expect(delivered).toBe(400)
    expect(flowControl.length).toBeGreaterThan(0)
    expect(setup.broker.opens).toEqual([undefined])
  })

  it('names the real stream in the catch-up cursor when it starts with nothing pending', async () => {
    const setup = await fixture('brokered-empty-resume')
    await setup.publish(1, 2)
    const unnamed = deliveries(setup, {}, { after: 2 })
    // Nothing tells the client the stream yet, so there is no cursor rather than a made-up one.
    expect(await unnamed.lease.caughtUp).toEqual({ delivered: 0 })

    setup.broker.named = true
    const named = deliveries(setup, {}, { after: 2 })
    expect(await named.lease.caughtUp).toEqual({
      delivered: 0,
      cursor: { stream: setup.stream, sequence: 2 },
    })
  })

  it('reopens after the cursor when heartbeats stop', async () => {
    const setup = await fixture('brokered-heartbeat')
    await setup.publish(1, 2)
    // The first consumer heartbeats far slower than the client expects.
    setup.broker.heartbeats.push(30_000)
    const { lease, values } = deliveries(setup)
    await lease.caughtUp

    await expect.poll(() => setup.broker.opens, { timeout: 5_000 }).toEqual([undefined, 2])
    expect(setup.retrying()).toEqual([
      expect.objectContaining({ name: 'BrokeredJetStreamError', code: 'heartbeats-missed' }),
    ])
    await expect.poll(() => lease.inspect().phase).toBe('live')
    await setup.publish(3)
    await expect.poll(values).toEqual([1, 2, 3])
    expect(setup.broker.closes).toHaveLength(1)
  })

  it('reopens after the cursor when another consumer takes over the deliver subject', async () => {
    const setup = await fixture('brokered-gap')
    setup.broker.deliverSubject = createInbox()
    await setup.publish(1, 2)
    const { lease, values } = deliveries(setup)
    await lease.caughtUp
    await setup.publish(3, 4, 5)
    await expect.poll(values).toEqual([1, 2, 3, 4, 5])

    // Replace the consumer behind the client's back, starting after a gap.
    const deliverSubject = setup.broker.deliverSubject
    await setup.manager.consumers.delete(setup.stream, setup.broker.consumers.get(deliverSubject)!)
    await setup.publish(6, 7)
    const replacement = await setup.manager.consumers.add(setup.stream, {
      deliver_subject: deliverSubject,
      ack_policy: AckPolicy.None,
      flow_control: true,
      idle_heartbeat: HEARTBEAT_MS * 1_000_000,
      deliver_policy: DeliverPolicy.StartSequence,
      opt_start_seq: 7,
    })
    // The broker owns the replacement, so closing the attempt deletes it.
    setup.broker.consumers.set(deliverSubject, replacement.name)

    await expect.poll(values).toEqual([1, 2, 3, 4, 5, 6, 7])
    expect(setup.broker.opens).toEqual([undefined, 5])
    expect(setup.retrying()).toEqual([
      expect.objectContaining({ name: 'BrokeredJetStreamError', code: 'delivery-gap' }),
    ])
  })

  it('reopens when an idle consumer replaces it on the deliver subject', async () => {
    const setup = await fixture('brokered-idle-replacement')
    setup.broker.deliverSubject = createInbox()
    await setup.publish(1, 2)
    const { lease, values } = deliveries(setup)
    await lease.caughtUp
    await expect.poll(values).toEqual([1, 2])

    // The replacement has delivered nothing, so only its heartbeat reveals it.
    const deliverSubject = setup.broker.deliverSubject
    await setup.manager.consumers.delete(setup.stream, setup.broker.consumers.get(deliverSubject)!)
    const replacement = await setup.manager.consumers.add(setup.stream, {
      deliver_subject: deliverSubject,
      ack_policy: AckPolicy.None,
      flow_control: true,
      idle_heartbeat: HEARTBEAT_MS * 1_000_000,
      deliver_policy: DeliverPolicy.New,
    })
    setup.broker.consumers.set(deliverSubject, replacement.name)

    await expect.poll(() => setup.broker.opens, { timeout: 5_000 }).toEqual([undefined, 2])
    expect(setup.retrying()).toEqual([
      expect.objectContaining({ name: 'BrokeredJetStreamError', code: 'delivery-gap' }),
    ])
    await setup.publish(3)
    await expect.poll(values).toEqual([1, 2, 3])
  })

  it('ignores deliveries from a consumer it already left', async () => {
    const setup = await fixture('brokered-stale')
    // One per-user deliver subject, and a close the broker never applies, so the first consumer
    // keeps pushing to the subject the second one uses.
    setup.broker.deliverSubject = createInbox()
    setup.broker.keepClosed = true
    setup.broker.heartbeats.push(30_000)
    await setup.publish(1, 2)
    const { lease, values } = deliveries(setup)
    await lease.caughtUp
    await expect.poll(() => setup.broker.opens, { timeout: 5_000 }).toEqual([undefined, 2])
    await expect.poll(() => setup.streamConsumers()).toHaveLength(2)
    await expect.poll(() => setup.hasSubscriber(setup.broker.deliverSubject!)).toBe(true)

    await setup.publish(3, 4)
    await expect.poll(values).toEqual([1, 2, 3, 4])
    await sleep(HEARTBEAT_MS)
    expect(values()).toEqual([1, 2, 3, 4])
    expect(setup.broker.opens).toEqual([undefined, 2])
  })

  it('surfaces a rejected open and retries it per the recovery options', async () => {
    const setup = await fixture('brokered-open-rejected')
    await setup.publish(1)
    setup.broker.rejections = 1
    const { lease, values } = deliveries(setup, { recovery: { delayMs: 500, maxAttempts: 2 } })

    // The retry waits out its delay, so the failed attempt stays visible.
    await expect.poll(() => lease.inspect().phase).toBe('reconnecting')
    const error = lease.inspect().error
    expect(error).toBeInstanceOf(BrokeredJetStreamError)
    expect(error).toMatchObject({ code: 'open-failed', cause: { message: 'broker unavailable' } })
    expect(lease.inspect().restarts).toBe(1)
    await expect.poll(values).toEqual([1])
    expect(setup.broker.opens).toEqual([undefined, undefined])

    setup.broker.rejections = 2
    const exhausted = deliveries(setup, { recovery: { delayMs: 0, maxAttempts: 2 } })
    await expect(exhausted.lease.closed).rejects.toMatchObject({ code: 'open-failed' })
    expect(setup.broker.opens).toHaveLength(4)
  })

  it('drops the message at the cursor when the broker opens at the cursor itself', async () => {
    const setup = await fixture('brokered-open-at-cursor')
    await setup.publish(1, 2, 3, 4)
    setup.broker.openAtCursor = true
    const { lease, received } = deliveries(setup, {}, { after: 2 })

    await lease.caughtUp
    expect(received.map(({ cursor }) => cursor.sequence)).toEqual([3, 4])
  })

  it('reads a broker that reuses one consumer name on fresh deliver subjects', async () => {
    const setup = await fixture('brokered-reused-name')
    setup.broker.consumerName = `vs_${crypto.randomUUID().slice(0, 8)}`
    await setup.publish(1, 2)
    const { lease, values } = deliveries(setup)
    await lease.caughtUp
    await setup.side({ reopen: true })
    await expect.poll(() => setup.broker.opens).toEqual([undefined, 2])
    await expect.poll(() => lease.inspect().phase).toBe('live')

    await setup.publish(3)
    await expect.poll(values).toEqual([1, 2, 3])
  })

  it('reports deliveries it drops from a closed consumer on a reused deliver subject', async () => {
    const setup = await fixture('brokered-reused-subject')
    setup.broker.consumerName = `vs_${crypto.randomUUID().slice(0, 8)}`
    setup.broker.deliverSubject = createInbox()
    await setup.publish(1)
    const { lease } = deliveries(setup)
    await lease.caughtUp
    await setup.side({ reopen: true })
    await expect.poll(() => setup.broker.opens).toEqual([undefined, 1])

    // Without `consumer` in the reply, the same name on the same subject reads as the old consumer.
    await setup.publish(2)
    await expect
      .poll(() =>
        setup.events.filter(
          (event) => event.type === 'diagnostic' && event.code === 'brokered-retired-delivery'
        )
      )
      .toHaveLength(1)
  })

  it('skips payloads the codec rejects when asked, with a diagnostic', async () => {
    const setup = await fixture('brokered-decode-skip')
    await setup.publish(1)
    await setup.client.publish(setup.subject, 'not json')
    await setup.publish(3)
    const { lease, values } = deliveries(setup, { decodeFailurePolicy: 'skip' })
    await lease.caughtUp

    expect(values()).toEqual([1, 3])
    expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 0 })
    expect(setup.events).toContainEqual(
      expect.objectContaining({ code: 'decode-skipped', details: { subject: setup.subject, sequence: 2 } })
    )
  })

  it('ends the lease without a retry when the broker refuses for good', async () => {
    const setup = await fixture('brokered-refused')
    await setup.publish(1)
    setup.broker.refuse = 'forbidden'
    // Unlimited attempts: only the refusal itself can stop the retries.
    const { lease, values } = deliveries(setup, { recovery: { delayMs: 0 } })

    await expect(lease.closed).rejects.toBeInstanceOf(BrokeredJetStreamRefusedError)
    await expect(lease.closed).rejects.toMatchObject({ reason: 'forbidden' })
    expect(lease.inspect().restarts).toBe(0)
    expect(setup.broker.opens).toEqual([undefined])
    expect(values()).toEqual([])
  })

  it('reopens after the cursor when the connection reconnects', async () => {
    const setup = await fixture('brokered-reconnect')
    await setup.publish(1, 2)
    const { lease, values } = deliveries(setup)
    await lease.caughtUp

    await setup.runtime.reconnect()
    await expect.poll(() => setup.broker.opens).toEqual([undefined, 2])
    await setup.publish(3)
    await expect.poll(values).toEqual([1, 2, 3])
    expect(setup.retrying()).toEqual([expect.objectContaining({ code: 'reconnected' })])
  })

  it('releases the subscription and consumer on abort and on runtime close', async () => {
    const setup = await fixture('brokered-release')
    await setup.publish(1)
    const abort = new AbortController()
    const aborted = deliveries(setup, { signal: abort.signal })
    await aborted.lease.caughtUp
    const [first] = setup.broker.consumers.keys()
    expect(await setup.hasSubscriber(first!)).toBe(true)

    abort.abort()
    await aborted.lease.closed
    expect(setup.broker.closes).toEqual([first])
    await expect.poll(() => setup.hasSubscriber(first!)).toBe(false)
    expect(await setup.streamConsumers()).toEqual([])
    expect(setup.runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
    })

    // The runtime refuses new requests once it is closing, so the broker cannot hear this
    // close; the subscription must still go.
    const closing = deliveries(setup)
    await closing.lease.caughtUp
    const second = [...setup.broker.consumers.keys()][1]!
    await setup.runtime.close()
    await closing.lease.closed
    await expect.poll(() => setup.hasSubscriber(second)).toBe(false)
    expect(setup.runtime.inspect()).toMatchObject({ activeResources: 0, usedJetStreamConsumers: 0 })
  })

  it('stops with a decode error and does not reopen', async () => {
    const setup = await fixture('brokered-decode')
    await setup.publish(1)
    await setup.client.publish(setup.subject, 'not json')
    const { lease, values } = deliveries(setup)

    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamDecodeError)
    await expect(lease.closed).rejects.toMatchObject({ cursor: { sequence: 2 } })
    expect(values()).toEqual([1])
    expect(lease.inspect().restarts).toBe(0)
    expect(setup.broker.opens).toEqual([undefined])
    expect(setup.broker.closes).toHaveLength(1)
  })

  describe('side subjects and broker handles', () => {
    /** Logs stream sequences and side values in the order the session folds them. */
    const logReducer: JetStreamStateReducer<unknown, readonly (number | string)[], string> = {
      scope: 'log',
      initial: () => [],
      reduce: (log, { cursor }) => [...log, cursor.sequence],
      reduceSide: (log, side) => [...log, side],
    }

    it('folds side values in arrival order with deliveries, during replay and live', async () => {
      // Heartbeats slower than the test, so a stalled server is not mistaken for a dead one.
      const setup = await fixture('brokered-side-order', 60_000)
      const payload = JSON.stringify('x'.repeat(64 * 1024))
      const count = 400
      await Promise.all(
        Array.from({ length: count }, () => setup.client.publish(setup.subject, payload))
      )
      // Sent before the broker replies; it arrives only because the client listened first.
      setup.broker.beforeReply.push({ side: 'before-reply' })
      let release!: () => void
      const held = new Promise<void>((resolve) => (release = resolve))
      let first = true
      const snapshots: JetStreamStateSnapshot<readonly (number | string)[]>[] = []
      const lease = createReducingJetStreamSessionSource(
        setup.runtime,
        // One delivery per batch, so a held reducer stops the reader and the server stalls on
        // flow control well before the last replayed delivery.
        { transport: setup.transport, codec: natsCodecs.json<unknown>(), batchPolicy: { maxItems: 1 } },
        {
          ...logReducer,
          reduce: async (log, delivery) => {
            if (first) {
              first = false
              await held
            }
            return logReducer.reduce(log, delivery)
          },
        }
      )(async (snapshot) => {
        snapshots.push(snapshot)
      })
      cleanups.unshift(() => lease.close().catch(() => undefined))

      await expect.poll(() => first).toBe(false)
      await setup.side({ side: 'during-replay' })
      await sleep(200)
      release()
      await lease.caughtUp

      const replayed = snapshots.at(-1)!
      expect(snapshots.map(({ phase }) => phase)).toEqual(['replaying', 'live'])
      expect(replayed.cursor).toMatchObject({ sequence: count })
      expect(replayed.data[0]).toBe('before-reply')
      const middle = replayed.data.indexOf('during-replay')
      expect(middle).toBeGreaterThan(1)
      expect(middle).toBeLessThan(count)
      expect(replayed.data.filter((entry) => typeof entry === 'number')).toEqual(
        Array.from({ length: count }, (_, index) => index + 1)
      )

      await setup.side({ side: 'live' })
      await expect.poll(() => snapshots.at(-1)?.data.at(-1)).toBe('live')
      await setup.client.publish(setup.subject, payload)
      await expect.poll(() => snapshots.at(-1)?.data.slice(-2)).toEqual(['live', count + 1])
      // Side values never move the cursor.
      expect(snapshots.at(-1)?.cursor).toMatchObject({ sequence: count + 1 })
      expect(setup.broker.opens).toEqual([undefined])
    })

    it('hands side values to a delivery-level source in order with deliveries', async () => {
      const setup = await fixture('brokered-side-source')
      await setup.publish(1, 2)
      setup.broker.beforeReply.push({ side: 'a' })
      const order: Array<number | string> = []
      const lease = createBrokeredJetStreamSessionSource(setup.runtime, {
        transport: setup.transport,
        codec: json,
        side: (value) => {
          order.push(value)
        },
      })(async ({ value }) => {
        order.push(value)
      }, 'start')
      cleanups.unshift(() => lease.close().catch(() => undefined))
      await lease.caughtUp
      await setup.side({ side: 'b' })
      await expect.poll(() => order.at(-1)).toBe('b')
      await setup.publish(3)
      await expect.poll(() => order.length).toBe(5)
      expect(order).toEqual(['a', 1, 2, 'b', 3])
    })

    it('reopens on request, resuming the broker session by its handle', async () => {
      const setup = await fixture('brokered-side-reopen')
      setup.broker.sessions = true
      await setup.publish(1, 2)
      const { lease, values } = deliveries(setup)
      await lease.caughtUp
      const [firstSide] = setup.broker.sideSubjects
      expect(await setup.hasSubscriber(firstSide!)).toBe(true)

      await setup.side({ reopen: true })
      await expect.poll(() => setup.broker.opens).toEqual([undefined, 2])
      expect(setup.retrying()).toEqual([
        expect.objectContaining({ name: 'BrokeredJetStreamError', code: 'reopen-requested' }),
      ])
      expect(setup.broker.handles).toEqual([undefined, 'session-1'])
      // The side subscription belongs to its attempt.
      expect(await setup.hasSubscriber(firstSide!)).toBe(false)
      await expect.poll(() => setup.hasSubscriber(setup.broker.sideSubjects[1]!)).toBe(true)
      await setup.publish(3)
      await expect.poll(values).toEqual([1, 2, 3])

      await lease.close()
      expect(setup.broker.closeRequests).toEqual([
        { reason: 'reopen', handle: 'session-1' },
        { reason: 'close', handle: 'session-1' },
      ])
      expect(await setup.hasSubscriber(setup.broker.sideSubjects[1]!)).toBe(false)
      expect(() => setup.listened[1]!(createInbox(), () => undefined)).toThrow(TypeError)
    })

    it('ends a delivery-level lease when the broker refuses or loses the cursor', async () => {
      const setup = await fixture('brokered-side-end')
      await setup.publish(1)
      const refused = deliveries(setup)
      await refused.lease.caughtUp
      await setup.side({ refuse: 'revoked' })
      await expect(refused.lease.closed).rejects.toMatchObject({
        name: 'BrokeredJetStreamRefusedError',
        reason: 'revoked',
      })
      expect(refused.lease.inspect().restarts).toBe(0)

      const lost = deliveries(setup)
      await lost.lease.caughtUp
      await setup.side({ restart: true })
      await expect(lost.lease.closed).rejects.toMatchObject({
        name: 'JetStreamResumeError',
        code: 'retention-gap',
      })
      expect(lost.lease.inspect().restarts).toBe(0)
      expect(setup.broker.opens).toEqual([undefined, undefined])
      expect(setup.broker.closeRequests.map(({ reason }) => reason)).toEqual(['close', 'close'])
    })

    it('rebuilds a live reducing session from the start when the broker loses the cursor', async () => {
      const setup = await fixture('brokered-side-restart')
      await setup.publish(1, 2)
      const snapshots: JetStreamStateSnapshot<readonly (number | string)[]>[] = []
      const lease = createReducingJetStreamSessionSource(
        setup.runtime,
        { transport: setup.transport, codec: json },
        logReducer
      )(async (snapshot) => {
        snapshots.push(snapshot)
      })
      cleanups.unshift(() => lease.close().catch(() => undefined))
      await lease.caughtUp
      await setup.side({ side: 'kept-until-restart' })
      await expect.poll(() => snapshots.at(-1)?.data).toEqual([1, 2, 'kept-until-restart'])

      await setup.publish(3)
      await expect.poll(() => snapshots.at(-1)?.data).toEqual([1, 2, 'kept-until-restart', 3])
      await setup.side({ restart: true })
      await expect.poll(() => setup.broker.opens).toEqual([undefined, undefined])
      await expect.poll(() => snapshots.at(-1)?.data).toEqual([1, 2, 3])
      // The last live state stayed on screen as reconnecting while the rebuild caught up.
      const rebuilding = snapshots.findIndex(({ phase }) => phase === 'reconnecting')
      expect(snapshots[rebuilding]?.data).toEqual([1, 2, 'kept-until-restart', 3])
      expect(snapshots.slice(rebuilding + 1).map(({ phase }) => phase)).not.toContain('replaying')
      expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 1 })
      expect(setup.broker.closeRequests.map(({ reason }) => reason)).toEqual(['reopen'])
    })

    it('rebuilds a live reducing session when a reopen finds its cursor gone', async () => {
      const setup = await fixture('brokered-live-gap')
      await setup.publish(1, 2)
      const snapshots: JetStreamStateSnapshot<readonly (number | string)[]>[] = []
      const lease = createReducingJetStreamSessionSource(
        setup.runtime,
        { transport: setup.transport, codec: json, recovery: { delayMs: 0 } },
        logReducer
      )(async (snapshot) => {
        snapshots.push(snapshot)
      })
      cleanups.unshift(() => lease.close().catch(() => undefined))
      await lease.caughtUp
      await setup.side({ side: 'gone-after-rebuild' })
      await expect.poll(() => snapshots.at(-1)?.data).toEqual([1, 2, 'gone-after-rebuild'])

      // The broker session expired, and retention passed the cursor before the reopen.
      setup.broker.gaps = 1
      await setup.side({ reopen: true })
      await expect.poll(() => setup.broker.opens).toEqual([undefined, 2, undefined])
      await expect.poll(() => snapshots.at(-1)?.data).toEqual([1, 2])
      // One restart for the reopen, one for the rebuild.
      expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 2 })
    })

    it('applies what the broker sent before replying before it reports caught up', async () => {
      const setup = await fixture('brokered-side-empty')
      // Nothing to replay: the attempt is caught up the moment it opens.
      setup.broker.beforeReply.push({ side: 'before-reply' })
      const snapshots: JetStreamStateSnapshot<readonly (number | string)[]>[] = []
      const lease = createReducingJetStreamSessionSource(
        setup.runtime,
        { transport: setup.transport, codec: json },
        logReducer
      )(async (snapshot) => {
        snapshots.push(snapshot)
      })
      cleanups.unshift(() => lease.close().catch(() => undefined))
      await lease.caughtUp
      expect(snapshots.find(({ phase }) => phase === 'live')?.data).toEqual(['before-reply'])

      setup.broker.beforeReply.push({ refuse: 'forbidden' })
      await setup.publish(1)
      const refused = deliveries(setup)
      await expect(refused.lease.ready).rejects.toBeInstanceOf(BrokeredJetStreamRefusedError)
      expect(refused.values()).toEqual([])
    })

    it('waits for an async side handler before the next delivery', async () => {
      const setup = await fixture('brokered-side-async')
      await setup.publish(1, 2)
      setup.broker.beforeReply.push({ side: 'a' })
      const order: Array<number | string> = []
      const lease = createBrokeredJetStreamSessionSource(setup.runtime, {
        transport: setup.transport,
        codec: json,
        side: async (value) => {
          await sleep(50)
          order.push(value)
        },
      })(async ({ value }) => {
        order.push(value)
      }, 'start')
      cleanups.unshift(() => lease.close().catch(() => undefined))
      await lease.caughtUp
      await expect.poll(() => order.length).toBe(3)
      expect(order).toEqual(['a', 1, 2])
    })

    it('follows recovery when the broker keeps losing the cursor before the rebuild catches up', async () => {
      const setup = await fixture('brokered-side-restart-loop')
      await setup.publish(1)
      setup.broker.beforeEveryReply.push({ restart: true })
      const lease = createReducingJetStreamSessionSource(
        setup.runtime,
        { transport: setup.transport, codec: json, recovery: { delayMs: 0, maxAttempts: 2 } },
        logReducer
      )(async () => undefined)
      cleanups.unshift(() => lease.close().catch(() => undefined))

      // The first restart rebuilds at once; the next ones use the two attempts, then stop.
      await expect(lease.closed).rejects.toMatchObject({
        cause: { name: 'JetStreamResumeError', code: 'retention-gap' },
      })
      expect(setup.broker.opens).toEqual([undefined, undefined, undefined])
    })

    it('ends the lease for good when a side message cannot be read', async () => {
      const setup = await fixture('brokered-side-unreadable')
      await setup.publish(1)
      const unreadable = deliveries(setup)
      await unreadable.lease.caughtUp
      setup.admin.publish(setup.broker.sideSubjects.at(-1)!, 'not json')
      await expect(unreadable.lease.closed).rejects.toThrow('reader')
      expect(unreadable.lease.inspect().restarts).toBe(0)

      // A side value with nothing to fold it into is a configuration error.
      setup.broker.beforeReply.push({ side: 'unexpected' })
      const unfolded = createReducingJetStreamSessionSource(
        setup.runtime,
        { transport: setup.transport, codec: json, recovery: { delayMs: 0 } },
        { scope: 'values', initial: (): readonly number[] => [], reduce: (log, { value }) => [...log, value] }
      )(async () => undefined)
      cleanups.unshift(() => unfolded.close().catch(() => undefined))
      await expect(unfolded.closed).rejects.toBeInstanceOf(TypeError)
      expect(unfolded.inspect().restarts).toBe(0)
    })

    it('skips a side message it cannot read when asked, with a diagnostic', async () => {
      const setup = await fixture('brokered-side-skip')
      await setup.publish(1)
      const seen: Array<number | string> = []
      const { lease } = deliveries(setup, {
        decodeFailurePolicy: 'skip',
        side: (value) => void seen.push(value),
      })
      await lease.caughtUp
      setup.admin.publish(setup.broker.sideSubjects.at(-1)!, 'not json')
      await setup.side({ side: 'after' })
      await expect.poll(() => seen).toEqual(['after'])
      expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 0 })
      expect(setup.events).toContainEqual(expect.objectContaining({ code: 'decode-skipped' }))
    })

    it('paces a side subject that is a push consumer itself', async () => {
      // Heartbeats slower than the test, so only flow control replies keep the backfill moving.
      const setup = await fixture('brokered-side-push', 60_000)
      const backfillStream = `BACKFILL_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
      const backfillSubject = uniqueSubject('brokered-backfill')
      await setup.manager.streams.add({
        name: backfillStream,
        subjects: [backfillSubject],
        storage: StorageType.Memory,
      })
      cleanups.push(() => setup.manager.streams.delete(backfillStream).then(() => undefined))
      const payload = 'x'.repeat(64 * 1024)
      const count = 200
      await Promise.all(
        Array.from({ length: count }, () => setup.client.publish(backfillSubject, payload))
      )
      const transport: BrokeredJetStreamTransport<string> = {
        ...setup.transport,
        open: async (request) => {
          // The broker serves backfill as a second push consumer with flow control.
          const deliverSubject = createInbox()
          request.listen(deliverSubject, ({ data }) => ({ side: String(data.length) }), {
            kind: 'push-consumer',
          })
          await setup.manager.consumers.add(backfillStream, {
            deliver_subject: deliverSubject,
            ack_policy: AckPolicy.None,
            flow_control: true,
            idle_heartbeat: 60_000 * 1_000_000,
            deliver_policy: DeliverPolicy.All,
          })
          return setup.transport.open(request)
        },
      }
      const sides: string[] = []
      const lease = createBrokeredJetStreamSessionSource(setup.runtime, {
        transport,
        codec: json,
        side: (value) => void sides.push(value),
      })(async () => undefined, 'start')
      cleanups.unshift(() => lease.close().catch(() => undefined))

      await expect.poll(() => sides.length, { timeout: 10_000 }).toBe(count)
      expect(new Set(sides)).toEqual(new Set([String(payload.length)]))
    })

    it('closes the broker session when the lease ends after a reopen that never opened', async () => {
      const setup = await fixture('brokered-side-failed-reopen')
      setup.broker.sessions = true
      await setup.publish(1)
      const { lease } = deliveries(setup)
      await lease.caughtUp
      setup.broker.rejections = 1_000
      await setup.side({ reopen: true })
      await expect.poll(() => setup.broker.opens.length).toBeGreaterThan(2)

      await lease.close()
      expect(setup.broker.closeRequests).toEqual([
        { reason: 'reopen', handle: 'session-1' },
        { reason: 'close', handle: 'session-1' },
      ])
    })

    it('closes a kept session with suspend and resumes it by its handle', async () => {
      const setup = await fixture('brokered-side-suspend')
      setup.broker.sessions = true
      await setup.publish(1, 2)
      const registry = createSessionRegistry({ retain: {} })
      cleanups.unshift(() => registry.close())
      const definition = defineReducingJetStreamSession(
        setup.runtime,
        'log',
        { transport: setup.transport, codec: json },
        logReducer
      )
      const first = registry.acquire(definition)
      await first.ready
      await first.release()
      expect(setup.broker.closeRequests).toEqual([{ reason: 'suspend', handle: 'session-1' }])
      expect(await setup.hasSubscriber(setup.broker.sideSubjects[0]!)).toBe(false)

      await setup.publish(3)
      const second = registry.acquire(definition)
      await second.ready
      expect(second.getSnapshot().value).toMatchObject({ phase: 'live', data: [1, 2, 3] })
      expect(setup.broker.opens).toEqual([undefined, 2])
      expect(setup.broker.handles).toEqual([undefined, 'session-1'])
    })
  })
})
