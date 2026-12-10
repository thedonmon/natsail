import {
  AckPolicy,
  DeliverPolicy,
  jetstream,
  jetstreamManager,
  JetStreamApiCodes,
  JetStreamApiError,
  StorageType,
} from '@nats-io/jetstream'
import type { NatsConnection } from '@nats-io/nats-core'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'
import {
  createJetStreamProcessorController,
  JetStreamProcessorConfigurationError,
  processJetStream,
  type JetStreamProcessorAdminOptions,
} from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

type AdminPatch = Partial<Omit<JetStreamProcessorAdminOptions, 'stream' | 'consumer'>>

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

describe('durable JetStream processor reset', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  async function fixture(prefix: string) {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `RESET_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumer = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject(prefix)
    await manager.streams.add({
      name: stream,
      subjects: [subject],
      storage: StorageType.Memory,
    })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream).catch(() => false)
      await adminConnection.drain()
    })
    const pullStopped = watchPullStops(runtimeConnection)
    const controller = (mode: 'bind' | 'ensure' | 'owned', patch: AdminPatch = {}) =>
      createJetStreamProcessorController(runtime, {
        stream,
        consumer: { mode, name: consumer },
        filter: subject,
        start: 'all',
        ...patch,
      })
    return {
      client,
      consumer,
      controller,
      manager,
      pullStopped,
      runtime,
      runtimeConnection,
      stream,
      subject,
    }
  }

  /**
   * A processor pulls through one subscription per consume() call. Pausing it for a reset
   * closes that subscription, so the returned function resolves once a pause has begun.
   */
  function watchPullStops(connection: NatsConnection): () => Promise<void> {
    const subscribe = connection.subscribe
    let stopped = deferred<void>()
    connection.subscribe = function (subject, options) {
      const subscription = subscribe.call(connection, subject, options)
      const unsubscribe = subscription.unsubscribe
      subscription.unsubscribe = function (max) {
        stopped.resolve()
        return unsubscribe.call(subscription, max)
      }
      return subscription
    }
    closeAfterTest.push(async () => {
      connection.subscribe = subscribe
    })
    return () => {
      stopped = deferred<void>()
      return stopped.promise
    }
  }

  function beforeRequest(
    connection: NatsConnection,
    prefix: string,
    before: () => Promise<void>,
    times = 1
  ): () => number {
    const request = connection.request
    let fired = 0
    const restore = () => {
      connection.request = request
    }
    connection.request = async function (requested, ...rest) {
      if (requested.startsWith(prefix) && fired < times) {
        fired += 1
        if (fired === times) restore()
        await before()
      }
      return request.call(connection, requested, ...rest)
    }
    closeAfterTest.push(async () => restore())
    return () => fired
  }

  it('replays backward and skips forward on a live processor without loss or duplication', async () => {
    const { client, consumer, controller, manager, pullStopped, runtime, stream, subject } =
      await fixture('reset-live-replay-skip')
    for (let seq = 1; seq <= 6; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: Array<{ seq: number; value: string }> = []
    const enteredSeven = deferred<void>()
    const releaseSeven = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      async ({ cursor, value }) => {
        received.push({ seq: cursor.sequence, value })
        if (cursor.sequence === 7) {
          enteredSeven.resolve()
          await releaseSeven.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await expect.poll(() => received.map((item) => item.seq)).toEqual([1, 2, 3, 4, 5, 6])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(6)

    // Backward reset: replay from sequence 4 onward (after: 3).
    received.length = 0
    const ctrl = controller('owned')
    const backward = await ctrl.reset({ after: 3 })
    expect(backward).toMatchObject({
      status: 'reset',
      after: 3,
      resetSequence: 4,
      inspection: {
        state: {
          acknowledged: { stream: 3 },
          delivered: { consumer: 0, stream: 3 },
        },
      },
    })
    await expect.poll(() => received.map((item) => item.seq)).toEqual([4, 5, 6])

    // Forward reset on a live processor: block in handler 7 while 8..11 are published, then skip 8 and 9.
    await client.publish(subject, 'm7')
    await enteredSeven.promise
    for (let seq = 8; seq <= 11; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }
    received.length = 0
    const paused = pullStopped()
    const forwardPromise = ctrl.reset({ after: 9 })
    await paused
    releaseSeven.resolve()
    const forward = await forwardPromise
    expect(forward).toMatchObject({ status: 'reset', after: 9, resetSequence: 10 })
    await expect.poll(() => received.map((item) => item.seq)).toEqual([10, 11])
    expect(lease.inspect().acknowledged.stream).toBe(11)

    await lease.close()
  })

  it('waits for an in-flight handler and confirmed ack before resetting', async () => {
    const { client, consumer, controller, manager, pullStopped, runtime, stream, subject } =
      await fixture('reset-inflight')
    for (let seq = 1; seq <= 5; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const enteredSecond = deferred<void>()
    const releaseSecond = deferred<void>()
    const received: number[] = []
    let blockedOnce = false
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        maxBufferedMessages: 4,
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        received.push(cursor.sequence)
        if (cursor.sequence === 2 && !blockedOnce) {
          blockedOnce = true
          enteredSecond.resolve()
          await releaseSecond.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await enteredSecond.promise

    let resetSettled = false
    const paused = pullStopped()
    const resetPromise = controller('owned')
      .reset({ after: 2 })
      .then((result) => {
        resetSettled = true
        return result
      })

    // The processor has stopped pulling, but the reset still waits for sequence 2.
    await paused
    expect(resetSettled).toBe(false)
    expect(received).toEqual([1, 2])

    releaseSecond.resolve()
    const result = await resetPromise
    expect(result).toMatchObject({ status: 'reset', after: 2, resetSequence: 3 })

    // Messages 3..5 (even if prefetched into the pull buffer) were not handled before reset and now deliver once.
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(5)
    await lease.close()
  })

  it('rejects reset cleanly when an in-flight handler fails while pausing', async () => {
    const { client, consumer, controller, pullStopped, runtime, stream, subject } = await fixture(
      'reset-inflight-error'
    )
    await client.publish(subject, 'boom')

    const entered = deferred<void>()
    const failNow = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      async () => {
        entered.resolve()
        await failNow.promise
        throw new Error('handler blew up')
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await entered.promise

    const paused = pullStopped()
    const resetPromise = controller('owned').reset({ after: 0 })
    await paused
    failNow.resolve()

    await expect(resetPromise).rejects.toThrow('handler blew up')
    await expect(lease.closed).rejects.toThrow('handler blew up')
  })

  it('rejects reset on bind, ensure, and foreign consumers with ownership-required', async () => {
    const { client, consumer, controller, manager, stream, subject } = await fixture(
      'reset-ownership'
    )
    await client.publish(subject, 'one')

    // Missing consumer for bind and ensure fails with ownership-required immediately.
    await expect(controller('bind').reset({ after: 0 })).rejects.toMatchObject({
      code: 'ownership-required',
    })
    await expect(controller('ensure').reset({ after: 0 })).rejects.toMatchObject({
      code: 'ownership-required',
    })

    // Missing consumer for owned surfaces ConsumerNotFoundError.
    const missingReset = controller('owned').reset({ after: 0 })
    await expect(missingReset).rejects.toBeInstanceOf(JetStreamApiError)
    await expect(missingReset).rejects.toMatchObject({
      name: 'ConsumerNotFoundError',
      code: JetStreamApiCodes.ConsumerNotFound,
    })

    // Foreign consumer (created without NATSail ownership metadata) rejected even in owned mode.
    await manager.consumers.add(stream, {
      durable_name: consumer,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.All,
      filter_subject: subject,
      metadata: { 'natsail.io/processor-owner': 'someone-else' },
    })
    await expect(controller('owned').reset({ after: 0 })).rejects.toMatchObject({
      code: 'ownership-required',
    })

    // Ensure-created consumer also rejected.
    await manager.consumers.delete(stream, consumer)
    await expect(controller('ensure').reconcile()).resolves.toMatchObject({ status: 'created' })
    await expect(controller('ensure').reset({ after: 0 })).rejects.toMatchObject({
      code: 'ownership-required',
    })
    await expect(controller('owned').reset({ after: 0 })).rejects.toMatchObject({
      code: 'ownership-required',
    })
  })

  it('rejects invalid after values, DeliverPolicy.New, and resets below configured or consumer start', async () => {
    const { client, consumer, controller, manager, runtimeConnection, stream, subject } =
      await fixture('reset-validation')
    for (let seq = 1; seq <= 5; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const ownedAll = controller('owned')

    // nats.js rejects consumer reset below server 2.14 with an untyped error.
    const serverInfo = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(runtimeConnection), 'info')!
    Object.defineProperty(runtimeConnection, 'info', {
      configurable: true,
      get: () => ({ ...serverInfo.get!.call(runtimeConnection), version: '2.12.4' }),
    })
    await expect(ownedAll.reset({ after: 0 })).rejects.toMatchObject({
      code: 'unsupported-server',
    })
    delete (runtimeConnection as { info?: unknown }).info
    await expect(ownedAll.reset({ after: -1 })).rejects.toBeInstanceOf(RangeError)
    await expect(ownedAll.reset({ after: 1.5 })).rejects.toBeInstanceOf(RangeError)
    await expect(ownedAll.reset({ after: Number.MAX_SAFE_INTEGER })).rejects.toBeInstanceOf(
      RangeError
    )

    // Configured start: { after: 3 } forbids resetting below 3.
    await expect(
      controller('owned', { start: { after: 3 } }).reset({ after: 2 })
    ).rejects.toMatchObject({
      code: 'reconciliation-rejected',
    })

    // DeliverPolicy.New cannot be reset by NATS.
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    await expect(controller('owned', { start: 'new' }).reset({ after: 5 })).rejects.toMatchObject({
      code: 'reconciliation-rejected',
    })

    // Recreated start: 'new' consumer has StartSequence at opt_start_seq = 4 (after: 3); cannot reset below 3.
    await manager.consumers.delete(stream, consumer)
    await expect(ownedAll.reconcile()).resolves.toMatchObject({ status: 'created' })
    const pull = await client.consumers.get(stream, consumer)
    for (let seq = 1; seq <= 3; seq += 1) {
      await (await pull.next({ expires: 1_000 }))!.ackAck()
    }
    const recreated = controller('owned', { start: 'new' })
    await expect(recreated.reconcile()).resolves.toMatchObject({
      status: 'recreated',
      deliveryBoundary: 4,
    })
    await expect(recreated.reset({ after: 2 })).rejects.toMatchObject({
      code: 'reconciliation-rejected',
    })
    await expect(recreated.reset({ after: 4 })).resolves.toMatchObject({
      status: 'reset',
      after: 4,
      resetSequence: 5,
    })
  })

  it('rejects reset past stream last_seq before pausing a live processor, and allows after below purged first_seq', async () => {
    const { client, consumer, controller, manager, runtime, stream, subject } = await fixture(
      'reset-tail-and-purge'
    )
    for (let seq = 1; seq <= 5; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const enteredFirst = deferred<void>()
    const releaseFirst = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        received.push(cursor.sequence)
        if (cursor.sequence === 1) {
          enteredFirst.resolve()
          await releaseFirst.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await enteredFirst.promise

    // Sequences 2..5 are prefetched while 1 is in flight. The rejected reset must not stop
    // the pull, which would leave them pending on the server until the ack wait expires.
    const ctrl = controller('owned')
    await expect(ctrl.reset({ after: 6 })).rejects.toBeInstanceOf(RangeError)
    releaseFirst.resolve()
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(5)
    await client.publish(subject, 'm6')
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6])
    expect(lease.inspect().phase).toBe('live')

    // Purge sequences 1..3 so first_seq becomes 4, then reset to after: 1 (< first_seq).
    await manager.streams.purge(stream, { keep: 3 })
    const streamInfo = await manager.streams.info(stream)
    expect(streamInfo.state.first_seq).toBe(4)

    received.length = 0
    await expect(ctrl.reset({ after: 1 })).resolves.toMatchObject({
      status: 'reset',
      after: 1,
      resetSequence: 2,
    })
    await expect.poll(() => received).toEqual([4, 5, 6])
    await lease.close()
  })

  it('serializes concurrent resets across controllers and converges cleanly with a live processor', async () => {
    const { client, consumer, controller, manager, runtime, runtimeConnection, stream, subject } =
      await fixture('reset-concurrent')
    for (let seq = 1; seq <= 8; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      ({ cursor }) => {
        received.push(cursor.sequence)
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6, 7, 8])

    // Each reset reads the consumer to validate, then resets it. Overlapping resets would
    // interleave those requests.
    const requests: string[] = []
    const request = runtimeConnection.request
    runtimeConnection.request = function (requested, payload, ...rest) {
      if (requested === `$JS.API.CONSUMER.INFO.${stream}.${consumer}`) requests.push('validate')
      if (requested === `$JS.API.CONSUMER.RESET.${stream}.${consumer}`) {
        const body = new TextDecoder().decode(payload as Uint8Array)
        requests.push(`reset ${(JSON.parse(body) as { seq: number }).seq}`)
      }
      return request.call(runtimeConnection, requested, payload, ...rest)
    }
    closeAfterTest.push(async () => {
      runtimeConnection.request = request
    })

    const ctrlA = controller('owned')
    const ctrlB = controller('owned')
    const results = await Promise.all([
      ctrlA.reset({ after: 1 }),
      ctrlB.reset({ after: 6 }),
      ctrlA.reset({ after: 4 }),
    ])

    expect(results.map((result) => result.after)).toEqual([1, 6, 4])
    expect(requests).toEqual(['validate', 'reset 2', 'validate', 'reset 7', 'validate', 'reset 5'])
    // Last reset (after: 4) wins; no interleaved deliveries from 2..4 survive past the final reset.
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(8)
    expect(received.slice(-4)).toEqual([5, 6, 7, 8])
    await lease.close()
  })

  it('keeps reconcile() unchanged after forward and backward resets and respects reset boundary on later drift/recovery', async () => {
    const { client, consumer, controller, manager, runtime, stream, subject } = await fixture(
      'reset-reconcile'
    )
    for (let seq = 1; seq <= 6; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      ({ cursor }) => {
        received.push(cursor.sequence)
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6])

    const ctrl = controller('owned')
    await ctrl.reset({ after: 2 })
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6, 3, 4, 5, 6])

    const createdBefore = (await manager.consumers.info(stream, consumer)).created
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect((await manager.consumers.info(stream, consumer)).created).toBe(createdBefore)

    // Backward reset while consumer is paused, then reconcile() -> unchanged; then immutable drift recreates at after + 1.
    await ctrl.pause(new Date(Date.now() + 60_000))
    await ctrl.reset({ after: 3 })
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect((await manager.consumers.info(stream, consumer)).created).toBe(createdBefore)

    await expect(
      controller('owned', { memoryStorage: true }).reconcile()
    ).resolves.toMatchObject({
      status: 'recreated',
      deliveryBoundary: 4,
    })

    // Also verify recovering processor preserves a backward reset boundary if deleted before re-acking.
    received.length = 0
    await lease.close()

    // Reopen a recovering processor on a new stream consumer with start: { after: 1 } and verify unchanged + recovery.
    const consumer2 = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const received2: number[] = []
    const lease2 = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer2 },
        filter: subject,
        start: { after: 1 },
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      ({ cursor }) => {
        received2.push(cursor.sequence)
      }
    )
    closeAfterTest.push(() => lease2.close().catch(() => undefined))

    await lease2.ready
    await expect.poll(() => received2).toEqual([2, 3, 4, 5, 6])

    const ctrl2 = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: consumer2 },
      filter: subject,
      start: { after: 1 },
    })
    await ctrl2.reset({ after: 3 })
    await expect(ctrl2.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    await expect(
      createJetStreamProcessorController(runtime, {
        stream,
        consumer: { mode: 'owned', name: consumer2 },
        filter: subject,
        start: { after: 1 },
      }).reconcile()
    ).resolves.toMatchObject({ status: 'unchanged' })

    // Pause, reset backward to after: 2, wait for replay to catch up, then delete consumer to force recovery.
    received2.length = 0
    await ctrl2.reset({ after: 2 })
    await expect.poll(() => received2).toEqual([3, 4, 5, 6])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer2)).num_waiting)
      .toBeGreaterThan(0)
    await manager.consumers.delete(stream, consumer2)
    await expect.poll(() => lease2.inspect().restarts, { timeout: 10_000 }).toBeGreaterThan(0)
    await expect.poll(() => lease2.inspect().phase, { timeout: 10_000 }).toBe('live')
    await client.publish(subject, 'm7')
    await expect.poll(() => received2).toEqual([3, 4, 5, 6, 7])
    await lease2.close()

    // Previously recreated start: 'new' consumer (with processor-resume-after marker) stays unchanged on reconcile() after reset.
    const consumer3 = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const seedCtrl = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: consumer3 },
      filter: subject,
      start: 'all',
    })
    await seedCtrl.reconcile()
    const pull3 = await client.consumers.get(stream, consumer3)
    for (let seq = 1; seq <= 3; seq += 1) {
      await (await pull3.next({ expires: 1_000 }))!.ackAck()
    }
    const adoptedCtrl = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: consumer3 },
      filter: subject,
      start: 'new',
    })
    await expect(adoptedCtrl.reconcile()).resolves.toMatchObject({
      status: 'recreated',
      deliveryBoundary: 4,
    })
    await expect(adoptedCtrl.reset({ after: 5 })).resolves.toMatchObject({
      status: 'reset',
      after: 5,
      resetSequence: 6,
    })
    await expect(adoptedCtrl.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    await expect(
      createJetStreamProcessorController(runtime, {
        stream,
        consumer: { mode: 'owned', name: consumer3 },
        filter: subject,
        start: 'new',
      }).reconcile()
    ).resolves.toMatchObject({ status: 'unchanged' })
  }, 20_000)

  it('does not retain a stale recovery boundary on a public controller after reset()', async () => {
    const { client, consumer, controller, manager, runtime, stream, subject } = await fixture(
      'reset-public-controller-no-stale-boundary'
    )
    for (let seq = 1; seq <= 6; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const ctrl = controller('owned', { memoryStorage: false })
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'created' })

    const ackRange = async (from: number, to: number) => {
      const pull = await client.consumers.get(stream, consumer)
      for (let expected = from; expected <= to; expected += 1) {
        const msg = await pull.next({ expires: 1_000 })
        expect(msg?.seq).toBe(expected)
        await msg!.ackAck()
      }
    }

    await ackRange(1, 6)
    await expect(ctrl.reset({ after: 2 })).resolves.toMatchObject({
      status: 'reset',
      after: 2,
      resetSequence: 3,
    })
    await ackRange(3, 6)
    expect((await manager.consumers.info(stream, consumer)).ack_floor.stream_seq).toBe(6)

    // External delete after public reset() must recreate at configured start ('all'), not stale after: 2.
    await manager.consumers.delete(stream, consumer)
    const afterExternalDelete = await ctrl.reconcile()
    expect(afterExternalDelete).toMatchObject({
      status: 'created',
      after: { deliverPolicy: DeliverPolicy.All },
    })
    expect(afterExternalDelete.deliveryBoundary).toBeUndefined()
    expect(afterExternalDelete.after?.startSequence).toBeUndefined()

    // Explicit delete() after public reset() also recreates at configured start ('all').
    await ctrl.reset({ after: 2 })
    await expect(ctrl.delete()).resolves.toEqual({ status: 'deleted' })
    const afterExplicitDelete = await ctrl.reconcile()
    expect(afterExplicitDelete).toMatchObject({
      status: 'created',
      after: { deliverPolicy: DeliverPolicy.All },
    })
    expect(afterExplicitDelete.deliveryBoundary).toBeUndefined()
    expect(afterExplicitDelete.after?.startSequence).toBeUndefined()

    // Recreate externally with a resume-after marker past 2: the public controller must adopt { after: 4 }.
    await ackRange(1, 6)
    await expect(ctrl.reset({ after: 2 })).resolves.toMatchObject({
      status: 'reset',
      after: 2,
      resetSequence: 3,
    })
    await ackRange(3, 6)
    await manager.consumers.delete(stream, consumer)
    await manager.consumers.add(stream, {
      durable_name: consumer,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.StartSequence,
      opt_start_seq: 5,
      filter_subject: subject,
      mem_storage: false,
      metadata: {
        'natsail.io/processor-owner': 'natsail',
        'natsail.io/processor-resume-after': '4',
      },
    })
    const createdAdopted = (await manager.consumers.info(stream, consumer)).created
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect((await manager.consumers.info(stream, consumer)).created).toBe(createdAdopted)

    // Immutable drift after resetting and advancing past the reset boundary must recreate at ack_floor (6 -> 7), not stale after (4 -> 5).
    await expect(ctrl.reset({ after: 4 })).resolves.toMatchObject({
      status: 'reset',
      after: 4,
      resetSequence: 5,
    })
    await ackRange(5, 6)
    await manager.consumers.delete(stream, consumer)
    await manager.consumers.add(stream, {
      durable_name: consumer,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.All,
      filter_subject: subject,
      mem_storage: true,
      metadata: {
        'natsail.io/processor-owner': 'natsail',
      },
    })
    await ackRange(1, 6)
    await expect(ctrl.reconcile()).resolves.toMatchObject({
      status: 'recreated',
      immutableDrift: ['memoryStorage'],
      deliveryBoundary: 7,
    })

    // Public reset() still updates a live processor's recovery boundary and its internal recovery controller.
    await ctrl.delete()
    const liveConsumer = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const received: number[] = []
    let blockThree = false
    const enteredThree = deferred<void>()
    const releaseThree = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: liveConsumer },
        filter: subject,
        start: 'all',
        maxBufferedMessages: 1,
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        if (cursor.sequence === 3 && blockThree) {
          blockThree = false
          enteredThree.resolve()
          await releaseThree.promise
        }
        received.push(cursor.sequence)
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6])
    await expect
      .poll(async () => (await manager.consumers.info(stream, liveConsumer)).ack_floor.stream_seq)
      .toBe(6)

    received.length = 0
    blockThree = true
    const liveCtrl = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: liveConsumer },
      filter: subject,
      start: 'all',
    })
    await liveCtrl.reset({ after: 2 })
    await enteredThree.promise
    await manager.consumers.delete(stream, liveConsumer)
    releaseThree.resolve()

    await expect.poll(() => lease.inspect().restarts, { timeout: 10_000 }).toBeGreaterThan(0)
    await expect.poll(() => lease.inspect().phase, { timeout: 10_000 }).toBe('live')
    const recoveredInfo = await manager.consumers.info(stream, liveConsumer)
    expect(recoveredInfo.config.deliver_policy).toBe(DeliverPolicy.StartSequence)
    expect(recoveredInfo.config.opt_start_seq).toBe(3)
    expect(recoveredInfo.config.metadata?.['natsail.io/processor-resume-after']).toBe('2')
    await expect.poll(() => received).toEqual([3, 3, 4, 5, 6])
    await lease.close()
  }, 20_000)

  it('rejects cleanly on caller signal abort, lease.close(), and runtime.close() without hanging', async () => {
    const {
      client,
      consumer,
      controller,
      manager,
      pullStopped,
      runtime,
      runtimeConnection,
      stream,
      subject,
    } = await fixture('reset-abort-close')
    await client.publish(subject, 'm1')
    await client.publish(subject, 'm2')

    const ctrl = controller('owned')
    const preAborted = new AbortController()
    preAborted.abort(new Error('pre-aborted'))
    await expect(ctrl.reset({ after: 0, signal: preAborted.signal })).rejects.toThrow('pre-aborted')

    // Signal aborted while waiting for an in-flight handler to pause: reset rejects immediately and processor continues.
    // Confirmed acks land before the processor parks, so the resync after the abort does not redeliver m1.
    const entered = deferred<void>()
    const release = deferred<void>()
    const received: number[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        maxBufferedMessages: 1,
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        received.push(cursor.sequence)
        if (cursor.sequence === 1) {
          entered.resolve()
          await release.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    await entered.promise

    const abortDuringPause = new AbortController()
    const paused = pullStopped()
    const abortedReset = ctrl.reset({ after: 0, signal: abortDuringPause.signal })
    await paused
    abortDuringPause.abort(new Error('aborted during pause'))
    await expect(abortedReset).rejects.toThrow('aborted during pause')

    // Releasing the handler lets the processor finish m1 and continue to m2 cleanly without resetting.
    release.resolve()
    await expect.poll(() => received).toEqual([1, 2])
    await lease.close()

    // lease.close() during pause rejects reset cleanly and deletes the owned consumer.
    const consumer2 = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const enteredClose = deferred<void>()
    const releaseClose = deferred<void>()
    const lease2 = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer2 },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        if (cursor.sequence === 1) {
          enteredClose.resolve()
          await releaseClose.promise
        }
      }
    )
    closeAfterTest.push(() => lease2.close().catch(() => undefined))
    await lease2.ready
    await enteredClose.promise

    const ctrl2 = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: consumer2 },
      filter: subject,
      start: 'all',
    })
    const closing = pullStopped()
    const resetDuringClose = ctrl2.reset({ after: 0 })
    await closing
    const closePromise = lease2.close()
    releaseClose.resolve()
    await expect(resetDuringClose).rejects.toThrow()
    await closePromise
    await expect(manager.consumers.info(stream, consumer2)).rejects.toThrow()

    // runtime.close() interrupting an active reset RPC rejects cleanly and leaves no leaked consumer.
    const consumer4 = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const ctrl4 = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: consumer4 },
      filter: subject,
      start: 'all',
    })
    await ctrl4.reconcile()
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.RESET.${stream}.${consumer4}`,
      () => runtime.close()
    )
    await expect(ctrl4.reset({ after: 0 })).rejects.toThrow()
    expect(fired()).toBe(1)
    expect(runtimeConnection.isClosed()).toBe(true)
    await expect(ctrl4.reset({ after: 0 })).rejects.toThrow()
  })

  it('redelivers prefetched messages when a reset is aborted after the processor paused', async () => {
    const { client, consumer, controller, manager, pullStopped, runtime, stream, subject } =
      await fixture('reset-abort-prefetched')
    for (let seq = 1; seq <= 10; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const entered = deferred<void>()
    const release = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        received.push(cursor.sequence)
        if (cursor.sequence === 1) {
          entered.resolve()
          await release.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    await entered.promise

    // Pausing drops 2..10 from the client buffer while the server still holds them as pending.
    const abort = new AbortController()
    const paused = pullStopped()
    const reset = controller('owned').reset({ after: 0, signal: abort.signal })
    await paused
    abort.abort(new Error('operator cancelled'))
    await expect(reset).rejects.toThrow('operator cancelled')
    release.resolve()

    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(10)
  })

  it('keeps the recovery boundary below stranded messages when a reset and its resync both fail', async () => {
    const {
      client,
      consumer,
      controller,
      manager,
      pullStopped,
      runtime,
      runtimeConnection,
      stream,
      subject,
    } = await fixture('reset-resync-failure')
    for (let seq = 1; seq <= 10; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const entered = deferred<void>()
    const release = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        received.push(cursor.sequence)
        if (cursor.sequence === 1) {
          entered.resolve()
          await release.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    await entered.promise

    const resets = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.RESET.${stream}.${consumer}`,
      async () => {
        throw new Error('network down')
      },
      2
    )
    const paused = pullStopped()
    const reset = controller('owned').reset({ after: 0 })
    await paused
    release.resolve()
    await expect(reset).rejects.toThrow('network down')

    // 2..10 stay pending on the server. Handling 11 must not move the recovery boundary past them.
    await client.publish(subject, 'm11')
    await expect.poll(() => received).toEqual([1, 11])
    await manager.consumers.delete(stream, consumer)
    await expect.poll(() => lease.inspect().restarts, { timeout: 5_000 }).toBeGreaterThan(0)
    await expect
      .poll(() => received, { timeout: 5_000 })
      .toEqual([1, 11, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])
    const recreated = await manager.consumers.info(stream, consumer)
    expect(recreated.config.opt_start_seq).toBe(2)
    expect(resets()).toBe(2)
  })

  it('does not deadlock when a processor starts while one reset runs and another waits', async () => {
    const { client, consumer, controller, pullStopped, runtime, stream, subject } =
      await fixture('reset-queued-startup')
    for (let seq = 1; seq <= 3; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const entered = deferred<void>()
    const release = deferred<void>()
    const options = {
      stream,
      consumer: { mode: 'owned' as const, name: consumer },
      filter: subject,
      start: 'all' as const,
      codec: natsCodecs.text,
    }
    const first = processJetStream(runtime, options, async ({ cursor }) => {
      received.push(cursor.sequence)
      if (cursor.sequence === 1) {
        entered.resolve()
        await release.promise
      }
    })
    closeAfterTest.push(() => first.close().catch(() => undefined))
    await first.ready
    await entered.promise

    const paused = pullStopped()
    const running = controller('owned').reset({ after: 0 })
    await paused
    const queued = controller('owned').reset({ after: 0 })
    const second = processJetStream(runtime, options, ({ cursor }) => {
      received.push(cursor.sequence)
    })
    closeAfterTest.push(() => second.close().catch(() => undefined))
    release.resolve()

    await expect(running).resolves.toMatchObject({ status: 'reset', resetSequence: 1 })
    await expect(queued).resolves.toMatchObject({ status: 'reset', resetSequence: 1 })
    await second.ready
    await client.publish(subject, 'm4')
    await expect.poll(() => received.includes(4)).toBe(true)
  })

  it('leaves the consumer untouched when a reset is aborted and the paused processor fails instead of stopping', async () => {
    const { client, consumer, controller, manager, pullStopped, runtime, runtimeConnection, stream, subject } =
      await fixture('reset-abort-no-live')
    await client.publish(subject, 'boom')
    const ctrl = controller('owned')
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'created' })

    // A bound processor leaves the consumer in place when it fails.
    const entered = deferred<void>()
    const failNow = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'bind', name: consumer },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      async () => {
        entered.resolve()
        await failNow.promise
        throw new Error('handler blew up')
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    await entered.promise
    const before = await manager.consumers.info(stream, consumer)
    const resets = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.RESET.${stream}.${consumer}`,
      async () => {},
      10
    )

    const abort = new AbortController()
    const paused = pullStopped()
    const reset = ctrl.reset({ after: 0, signal: abort.signal })
    await paused
    abort.abort(new Error('operator cancelled'))
    await expect(reset).rejects.toThrow('operator cancelled')
    failNow.resolve()
    await expect(lease.closed).rejects.toThrow('handler blew up')

    // The controller's next operation runs after the abandoned reset has finished.
    await ctrl.refresh()
    expect(resets()).toBe(0)
    const after = await manager.consumers.info(stream, consumer)
    expect(after.delivered.stream_seq).toBe(before.delivered.stream_seq)
    expect(after.ack_floor.stream_seq).toBe(before.ack_floor.stream_seq)
  })

  it('finishes a failed reset before the same controller deletes and recreates the consumer', async () => {
    const { client, consumer, controller, manager, pullStopped, runtime, runtimeConnection, stream, subject } =
      await fixture('reset-failure-then-replace')
    for (let seq = 1; seq <= 3; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const ctrl = controller('owned')
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'created' })

    // A bound processor never deletes the consumer, so the replacement outlives its failure.
    const entered = deferred<void>()
    const release = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'bind', name: consumer },
        filter: subject,
        start: 'all',
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        if (cursor.sequence === 1) {
          entered.resolve()
          await release.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    await entered.promise
    const original = await manager.consumers.info(stream, consumer)

    // The first reset fails. Its resync, which restores the paused processor's prefetched
    // messages, is held until the replacement consumer exists or, if the controller waits
    // for the resync as it should, until a moment has passed.
    const resetPrefix = `$JS.API.CONSUMER.RESET.${stream}.${consumer}`
    const createPrefix = `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`
    const resync = deferred<void>()
    const fallback = setTimeout(() => resync.resolve(), 500)
    closeAfterTest.push(async () => clearTimeout(fallback))
    const resyncedConsumers: string[] = []
    let resets = 0
    const request = runtimeConnection.request
    closeAfterTest.push(async () => {
      runtimeConnection.request = request
    })
    runtimeConnection.request = async function (requested, ...rest) {
      if (requested.startsWith(createPrefix)) resync.resolve()
      if (!requested.startsWith(resetPrefix)) return request.call(runtimeConnection, requested, ...rest)
      resets += 1
      if (resets === 1) throw new Error('network down')
      await resync.promise
      const reply = await request.call(runtimeConnection, requested, ...rest)
      resyncedConsumers.push(reply.json<{ created: string }>().created)
      return reply
    }

    const paused = pullStopped()
    const failed = ctrl.reset({ after: 0 })
    const replaced = ctrl.delete().then(() => ctrl.reconcile())
    await paused
    release.resolve()

    await expect(failed).rejects.toThrow('network down')
    await expect(replaced).resolves.toMatchObject({ status: 'created' })
    const replacement = await manager.consumers.info(stream, consumer)
    expect(replacement.created).not.toBe(original.created)
    expect(resyncedConsumers).toEqual([original.created])
  })

  it('finishes an aborted reset before operations queued behind it delete and recreate the consumer', async () => {
    const {
      client,
      consumer,
      controller,
      manager,
      pullStopped,
      runtime,
      runtimeConnection,
      stream,
      subject,
    } = await fixture('reset-abort-then-replace')
    for (let seq = 1; seq <= 3; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const ctrl = controller('owned')
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'created' })

    // A bound processor never deletes the consumer, so the replacement outlives its failure.
    const entered = deferred<void>()
    const release = deferred<void>()
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'bind', name: consumer },
        filter: subject,
        start: 'all',
        acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
        codec: natsCodecs.text,
      },
      async ({ cursor }) => {
        if (cursor.sequence === 1) {
          entered.resolve()
          await release.promise
        }
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    await entered.promise
    const original = await manager.consumers.info(stream, consumer)

    // The paused processor finishes its handler, and so starts the abandoned reset's resync,
    // once the replacement consumer exists or, if the queued operations wait as they should,
    // once a moment has passed.
    const fallback = setTimeout(() => release.resolve(), 500)
    closeAfterTest.push(async () => clearTimeout(fallback))
    const resetPrefix = `$JS.API.CONSUMER.RESET.${stream}.${consumer}`
    const createPrefix = `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`
    const resyncedConsumers: string[] = []
    const request = runtimeConnection.request
    closeAfterTest.push(async () => {
      runtimeConnection.request = request
    })
    runtimeConnection.request = async function (requested, ...rest) {
      if (requested.startsWith(createPrefix)) release.resolve()
      const reply = await request.call(runtimeConnection, requested, ...rest)
      if (requested.startsWith(resetPrefix)) {
        resyncedConsumers.push(reply.json<{ created: string }>().created)
      }
      return reply
    }

    const abort = new AbortController()
    const paused = pullStopped()
    const reset = ctrl.reset({ after: 0, signal: abort.signal })
    const replaced = ctrl.delete().then(() => ctrl.reconcile())
    await paused
    abort.abort(new Error('operator cancelled'))
    await expect(reset).rejects.toThrow('operator cancelled')

    await expect(replaced).resolves.toMatchObject({ status: 'created' })
    expect(resyncedConsumers).toEqual([original.created])
  })

  it('does not hold the recovery boundary of a processor that had not started pulling when a reset failed', async () => {
    const { client, consumer, controller, manager, runtime, runtimeConnection, stream, subject } =
      await fixture('reset-failure-unstarted')
    const ctrl = controller('owned')
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'created' })

    const resets = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.RESET.${stream}.${consumer}`,
      async () => {
        throw new Error('network down')
      },
      2
    )
    // The processor starts while the reset validates, so it waits for its startup turn
    // until the reset has failed.
    const received: number[] = []
    let lease: ReturnType<typeof processJetStream> | undefined
    beforeRequest(runtimeConnection, `$JS.API.CONSUMER.INFO.${stream}.${consumer}`, async () => {
      lease = processJetStream(
        runtime,
        {
          stream,
          consumer: { mode: 'owned', name: consumer },
          filter: subject,
          start: 'all',
          acknowledgement: { mode: 'confirmed', timeoutMs: 2_000 },
          recovery: { maxAttempts: 5, delayMs: 10 },
          codec: natsCodecs.text,
        },
        ({ cursor }) => {
          received.push(cursor.sequence)
        }
      )
      const started = lease
      closeAfterTest.push(() => started.close().catch(() => undefined))
    })
    await expect(ctrl.reset({ after: 0 })).rejects.toThrow('network down')
    expect(resets()).toBe(1)
    await lease!.ready

    for (let seq = 1; seq <= 3; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }
    await expect.poll(() => received).toEqual([1, 2, 3])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(3)

    // A replacement consumer resumes after what this processor acknowledged.
    await manager.consumers.delete(stream, consumer)
    await expect.poll(() => lease!.inspect().restarts, { timeout: 5_000 }).toBeGreaterThan(0)
    await client.publish(subject, 'm4')
    await expect.poll(() => received, { timeout: 5_000 }).toEqual([1, 2, 3, 4])
    const recreated = await manager.consumers.info(stream, consumer)
    expect(recreated.config.opt_start_seq).toBe(4)
  })

  it('binds a fresh manager after an acquisition on a new connection is aborted', async () => {
    const { consumer, stream, subject } = await fixture('reset-manager-reconnect')
    const connections: NatsConnection[] = []
    const runtime = createNatsRuntime({
      connect: async () => {
        const connection = await connectToTestNats()
        connections.push(connection)
        return connection
      },
    })
    closeAfterTest.push(() => runtime.close())
    const ctrl = createJetStreamProcessorController(runtime, {
      stream,
      consumer: { mode: 'owned', name: consumer },
      filter: subject,
      start: 'all',
    })
    await expect(ctrl.reconcile()).resolves.toMatchObject({ status: 'created' })

    await connections[0]!.close()
    const replacement = await runtime.connection()
    expect(connections).toHaveLength(2)
    const abort = new AbortController()
    beforeRequest(replacement, '$JS.API.INFO', async () => {
      abort.abort(new Error('cancelled while binding'))
    })
    await expect(ctrl.reset({ after: 0, signal: abort.signal })).rejects.toThrow(
      'cancelled while binding'
    )

    await expect(ctrl.reset({ after: 0 })).resolves.toMatchObject({
      status: 'reset',
      resetSequence: 1,
    })
  })

  it('applies resets made during recovery backoff to the next attempt', async () => {
    const { client, consumer, controller, manager, runtime, runtimeConnection, stream, subject } =
      await fixture('reset-during-backoff')
    for (let seq = 1; seq <= 6; seq += 1) {
      await client.publish(subject, `m${seq}`)
    }

    const received: number[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        recovery: { maxAttempts: 5, delayMs: 1_000 },
        codec: natsCodecs.text,
      },
      ({ cursor }) => {
        received.push(cursor.sequence)
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    await expect.poll(() => received).toEqual([1, 2, 3, 4, 5, 6])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(6)

    // While the processor waits to retry, an operator restores the consumer, resets it, and
    // it disappears again. The next attempt recreates it from the reset, not from its own floor.
    // The reset holds the consumer's turn from before the restore until after the second
    // delete, so a retry that fires meanwhile waits for it instead of racing the operator.
    const operator = createNatsRuntime({ connect: connectToTestNats })
    closeAfterTest.push(() => operator.close())
    const resetDuringBackoff = async (after: number, whileDown = async () => {}) => {
      await manager.consumers.delete(stream, consumer)
      await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('reconnecting')
      received.length = 0
      const request = runtimeConnection.request
      runtimeConnection.request = async function (requested, ...rest) {
        const reply = await request.call(runtimeConnection, requested, ...rest)
        if (requested.startsWith(`$JS.API.CONSUMER.RESET.${stream}.${consumer}`)) {
          runtimeConnection.request = request
          await manager.consumers.delete(stream, consumer)
        }
        return reply
      }
      closeAfterTest.push(async () => {
        runtimeConnection.request = request
      })
      beforeRequest(runtimeConnection, `$JS.API.CONSUMER.INFO.${stream}.${consumer}`, async () => {
        await whileDown()
        const restore = createJetStreamProcessorController(operator, {
          stream,
          consumer: { mode: 'owned', name: consumer },
          filter: subject,
          start: 'all',
        })
        await expect(restore.reconcile()).resolves.toMatchObject({ status: 'created' })
      })
      await controller('owned').reset({ after })
    }

    // Backward: replay 3..6.
    await resetDuringBackoff(2)
    await expect.poll(() => received, { timeout: 5_000 }).toEqual([3, 4, 5, 6])

    // Forward: skip 7 and 8 of the messages published while the processor was down.
    await resetDuringBackoff(8, async () => {
      for (let seq = 7; seq <= 10; seq += 1) {
        await client.publish(subject, `m${seq}`)
      }
    })
    await expect.poll(() => received, { timeout: 5_000 }).toEqual([9, 10])
  })
})
