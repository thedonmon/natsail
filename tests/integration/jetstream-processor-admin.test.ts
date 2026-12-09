import {
  AckPolicy,
  DeliverPolicy,
  jetstream,
  jetstreamManager,
  ReplayPolicy,
  StorageType,
  type ConsumerConfig,
} from '@nats-io/jetstream'
import type { NatsConnection } from '@nats-io/nats-core'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'
import {
  createJetStreamProcessorController,
  processJetStream,
  JetStreamProcessorConfigurationError,
  type JetStreamProcessorAdminOptions,
  type JetStreamProcessorEditableField,
  type JetStreamProcessorImmutableField,
} from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

type AdminPatch = Partial<Omit<JetStreamProcessorAdminOptions, 'stream' | 'consumer'>>

describe('durable JetStream processor administration', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  async function fixture(prefix: string) {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `ADMIN_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumer = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject(prefix)
    const other = `${subject}.other`
    await manager.streams.add({
      name: stream,
      subjects: [subject, other],
      storage: StorageType.Memory,
    })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream).catch(() => false)
      await adminConnection.drain()
    })
    const controller = (mode: 'bind' | 'ensure' | 'owned', patch: AdminPatch = {}) =>
      createJetStreamProcessorController(runtime, {
        stream,
        consumer: { mode, name: consumer },
        filter: subject,
        start: 'all',
        ...patch,
      })
    return { client, consumer, controller, manager, other, runtime, runtimeConnection, stream, subject }
  }

  /** Runs `before` ahead of the first JetStream API request whose subject contains `fragment`. */
  function beforeRequest(connection: NatsConnection, fragment: string, before: () => Promise<void>) {
    const request = connection.request.bind(connection)
    let fired = false
    connection.request = async (subject, ...rest) => {
      if (!fired && subject.includes(fragment)) {
        fired = true
        await before()
      }
      return request(subject, ...rest)
    }
  }

  it('creates a configured durable consumer, then reports it unchanged', async () => {
    const { consumer, controller: create } = await fixture('admin-create')
    const controller = create('ensure', {
      ackWaitMs: 250,
      backoffMs: [250, 500],
      maxDeliver: 3,
      maxAckPending: 16,
      metadata: { purpose: 'integration-test' },
      ackSamplePercent: 10,
      replicas: 1,
      memoryStorage: true,
    })

    await expect(controller.reconcile()).resolves.toMatchObject({ status: 'created' })
    await expect(controller.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect(controller.inspect()).toMatchObject({
      active: {
        durableName: consumer,
        backoffMs: [250, 500],
        metadata: { purpose: 'integration-test' },
        ackSamplePercent: 10,
        replicas: 1,
        memoryStorage: true,
      },
      state: { pendingAcknowledgements: 0, paused: false },
      lastReconciliation: { status: 'unchanged' },
    })
  })

  it.each<[JetStreamProcessorEditableField, AdminPatch, AdminPatch]>([
    ['filters', {}, { filter: 'both' }],
    ['ackWaitMs', { ackWaitMs: 1_000 }, { ackWaitMs: 2_000 }],
    ['backoffMs', { backoffMs: [1_000, 2_000], maxDeliver: 5 }, { backoffMs: [1_000, 3_000], maxDeliver: 5 }],
    ['maxDeliver', { maxDeliver: 3 }, { maxDeliver: 4 }],
    ['maxAckPending', { maxAckPending: 10 }, { maxAckPending: 20 }],
    ['metadata', { metadata: { revision: 'one' } }, { metadata: { revision: 'two' } }],
    ['ackSamplePercent', { ackSamplePercent: 10 }, { ackSamplePercent: 20 }],
    ['replicas', {}, { replicas: 1 }],
  ])('updates %s drift in place without moving the acknowledgement floor', async (field, initial, changed) => {
    const { client, controller, manager, other, stream, consumer, subject } = await fixture(
      `admin-editable-${field}`
    )
    await expect(controller('ensure', initial).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    const published = await client.publish(subject, 'processed')
    const delivery = await (await client.consumers.get(stream, consumer)).next({ expires: 1_000 })
    expect(delivery?.seq).toBe(published.seq)
    await delivery!.ackAck()
    const before = await manager.consumers.info(stream, consumer)
    expect(before.ack_floor.stream_seq).toBe(published.seq)

    const patch = changed.filter === 'both' ? { ...changed, filter: [other, subject] } : changed
    const updater = controller('ensure', patch)
    await expect(updater.reconcile()).resolves.toMatchObject({
      status: 'updated',
      editableDrift: [field],
      immutableDrift: [],
    })
    const after = await manager.consumers.info(stream, consumer)
    expect(after.created).toBe(before.created)
    expect(after.ack_floor).toEqual(before.ack_floor)
    expect(updater.inspect().active?.[field]).toEqual(updater.inspect().desired[field])
    await expect(updater.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
  })

  it('switches between one filter and several without leaving the other field set', async () => {
    const { controller, consumer, manager, other, stream, subject } = await fixture('admin-filters')
    const reconcile = (filter: string | string[]) => controller('ensure', { filter }).reconcile()

    await expect(reconcile(subject)).resolves.toMatchObject({ status: 'created' })
    await expect(reconcile([subject, other])).resolves.toMatchObject({ status: 'updated' })
    const several = (await manager.consumers.info(stream, consumer)).config
    expect(several.filter_subjects).toEqual([subject, other])
    expect(several.filter_subject ?? '').toBe('')

    await expect(reconcile(subject)).resolves.toMatchObject({ status: 'updated' })
    const one = (await manager.consumers.info(stream, consumer)).config
    expect(one.filter_subject).toBe(subject)
    expect(one.filter_subjects ?? []).toEqual([])
  })

  it.each<
    [
      JetStreamProcessorImmutableField,
      Partial<ConsumerConfig>,
      AdminPatch,
      readonly JetStreamProcessorEditableField[],
    ]
  >([
    ['deliveryKind', { deliver_subject: 'admin.push.target' }, {}, []],
    ['ackPolicy', { ack_policy: AckPolicy.All }, {}, []],
    ['deliverPolicy', { max_ack_pending: 10 }, { start: 'new', maxAckPending: 20 }, ['maxAckPending']],
    [
      'startSequence',
      { deliver_policy: DeliverPolicy.StartSequence, opt_start_seq: 5 },
      { start: { after: 1 } },
      [],
    ],
    ['replayPolicy', { replay_policy: ReplayPolicy.Original }, { replayPolicy: ReplayPolicy.Instant }, []],
    ['memoryStorage', { mem_storage: true }, { memoryStorage: false }, []],
  ])(
    'rejects %s drift in ensure mode without mutating the consumer',
    async (field, existing, patch, editableDrift) => {
      const { consumer, controller, manager, stream, subject } = await fixture(
        `admin-immutable-${field}`
      )
      await manager.consumers.add(stream, {
        durable_name: consumer,
        ack_policy: AckPolicy.Explicit,
        deliver_policy: DeliverPolicy.All,
        replay_policy: ReplayPolicy.Instant,
        filter_subject: subject,
        ...existing,
      })
      const before = await manager.consumers.info(stream, consumer)

      await expect(controller('ensure', patch).reconcile()).resolves.toMatchObject({
        status: 'rejected',
        reason: 'drift',
        policy: 'update-editable',
        editableDrift,
        immutableDrift: [field],
      })
      const after = await manager.consumers.info(stream, consumer)
      expect(after.created).toBe(before.created)
      expect(after.config).toEqual(before.config)
    }
  )

  it('recreates only an owned consumer from its safe ack floor and retains unacked work', async () => {
    const { client, consumer, controller, manager, stream, subject } = await fixture('admin-recreate')
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    const first = await client.publish(subject, 'acknowledged')
    const second = await client.publish(subject, 'unacknowledged')
    const original = await client.consumers.get(stream, consumer)
    const firstDelivery = await original.next({ expires: 1_000 })
    expect(firstDelivery?.info.streamSequence).toBe(first.seq)
    firstDelivery?.ack()
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
      .toBe(first.seq)

    const recreator = controller('owned', { start: 'new' })
    await expect(recreator.reconcile()).resolves.toMatchObject({
      status: 'recreated',
      deliveryBoundary: second.seq,
    })
    await expect(recreator.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    const recreated = await client.consumers.get(stream, consumer)
    const retained = await recreated.next({ expires: 1_000 })
    expect(retained?.info.streamSequence).toBe(second.seq)
    await retained!.ackAck()

    // A fresh controller adopts the recreated start, not the newer acknowledgement floor.
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'unchanged',
    })
  })

  it.each([
    ['all', 'all', 'new', 0],
    ['new before any delivery', 'new', 'all', 3],
    ['after N', { after: 2 }, 'all', 2],
  ] as const)(
    'recreates an unacknowledged %s consumer from its start boundary',
    async (_name, start, changedStart, boundary) => {
      const { client, consumer, controller, manager, stream, subject } = await fixture(
        'admin-boundary'
      )
      for (const value of ['one', 'two', 'three']) await client.publish(subject, value)
      await expect(controller('owned', { start }).reconcile()).resolves.toMatchObject({
        status: 'created',
      })

      await expect(controller('owned', { start: changedStart }).reconcile()).resolves.toMatchObject({
        status: 'recreated',
        immutableDrift: expect.arrayContaining(['deliverPolicy']),
        deliveryBoundary: boundary + 1,
      })
      expect((await manager.consumers.info(stream, consumer)).config).toMatchObject({
        deliver_policy: DeliverPolicy.StartSequence,
        opt_start_seq: boundary + 1,
      })
    }
  )

  it('recovers a deleted owned consumer after the acknowledgement floor it started on', async () => {
    const { client, consumer, controller, manager, runtime, stream, subject } = await fixture(
      'admin-processor-floor'
    )
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    const pull = await client.consumers.get(stream, consumer)
    for (const value of ['one', 'two']) {
      await client.publish(subject, value)
      await (await pull.next({ expires: 1_000 }))!.ackAck()
    }
    const received: string[] = []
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
      ({ value }) => {
        received.push(value)
      }
    )
    await lease.ready
    // Delete while a pull is waiting so the server reports the deletion to the processor.
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumer)).num_waiting)
      .toBeGreaterThan(0)

    await manager.consumers.delete(stream, consumer)
    await client.publish(subject, 'three')
    await expect.poll(() => lease.inspect().restarts, { timeout: 10_000 }).toBeGreaterThan(0)
    await expect.poll(() => received, { timeout: 10_000 }).toEqual(['three'])
    await lease.close()
  }, 20_000)

  it('refuses to recreate a delivered start:new consumer that has no acknowledgement boundary', async () => {
    const { client, consumer, controller, manager, stream, subject } = await fixture(
      'admin-unsafe-boundary'
    )
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    await client.publish(subject, 'delivered but unacknowledged')
    const delivery = await (await client.consumers.get(stream, consumer)).next({ expires: 1_000 })
    expect(delivery).not.toBeNull()
    const before = await manager.consumers.info(stream, consumer)

    await expect(controller('owned').reconcile()).rejects.toMatchObject({
      code: 'reconciliation-rejected',
    })
    const after = await manager.consumers.info(stream, consumer)
    expect(after.created).toBe(before.created)
    expect(after.num_ack_pending).toBe(1)
  })

  it('keeps a bound consumer inspect-only', async () => {
    const { consumer, controller, manager, stream } = await fixture('admin-bind')
    const missing = controller('bind')
    await expect(missing.reconcile()).resolves.toMatchObject({
      status: 'rejected',
      reason: 'missing',
      immutableDrift: ['durableName'],
    })
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()

    await controller('ensure').reconcile()
    const before = await manager.consumers.info(stream, consumer)
    const bind = controller('bind', { maxAckPending: 7 })
    await expect(bind.reconcile()).resolves.toMatchObject({
      status: 'rejected',
      reason: 'drift',
      policy: 'error',
      editableDrift: ['maxAckPending'],
    })
    await expect(bind.pause(new Date(Date.now() + 60_000))).rejects.toMatchObject({
      code: 'ownership-required',
    })
    await expect(bind.resume()).rejects.toMatchObject({ code: 'ownership-required' })
    await expect(bind.delete()).rejects.toMatchObject({ code: 'ownership-required' })
    const after = await manager.consumers.info(stream, consumer)
    expect(after.config).toEqual(before.config)
    expect(after.paused ?? false).toBe(false)
  })

  it('pauses, resumes, refreshes cached state, and enforces delete ownership', async () => {
    const { consumer, controller, manager, stream } = await fixture('admin-operations')
    const ensure = controller('ensure')
    await ensure.reconcile()
    await expect(ensure.pause(new Date(Date.now() + 60_000))).resolves.toMatchObject({
      status: 'paused',
      inspection: { state: { paused: true } },
    })
    await expect(ensure.resume()).resolves.toMatchObject({
      status: 'resumed',
      inspection: { state: { paused: false } },
    })
    await expect(ensure.delete()).rejects.toBeInstanceOf(JetStreamProcessorConfigurationError)
    await expect(manager.consumers.info(stream, consumer)).resolves.toBeDefined()

    const claimedOwned = controller('owned', { start: 'new' })
    await expect(claimedOwned.reconcile()).resolves.toMatchObject({
      status: 'rejected',
      reason: 'ownership',
    })
    await expect(claimedOwned.delete()).rejects.toMatchObject({ code: 'ownership-required' })
    const unmarked = await manager.consumers.info(stream, consumer)
    expect(unmarked.config.deliver_policy).toBe(DeliverPolicy.All)

    await manager.consumers.delete(stream, consumer)
    const owned = controller('owned')
    await owned.reconcile()
    await expect(owned.delete()).resolves.toEqual({ status: 'deleted' })
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
  })

  it('keeps working after the runtime replaces its connection', async () => {
    const adminConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `ADMIN_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumer = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('admin-reconnect')
    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const connections: NatsConnection[] = []
    const runtime = createNatsRuntime({
      connect: async () => {
        const connection = await connectToTestNats()
        connections.push(connection)
        return connection
      },
    })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream).catch(() => false)
      await adminConnection.drain()
    })
    const options = { stream, consumer: { mode: 'ensure', name: consumer }, filter: subject, start: 'all' } as const
    const controller = createJetStreamProcessorController(runtime, options)
    await expect(controller.reconcile()).resolves.toMatchObject({ status: 'created' })

    await connections[0]!.close()

    await expect(controller.refresh()).resolves.toMatchObject({ active: { durableName: consumer } })
    const updater = createJetStreamProcessorController(runtime, { ...options, maxAckPending: 9 })
    await expect(controller.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    await expect(updater.reconcile()).resolves.toMatchObject({ status: 'updated' })
    expect((await manager.consumers.info(stream, consumer)).config.max_ack_pending).toBe(9)
    expect(connections).toHaveLength(2)
  })

  it('fails an update whose consumer was deleted after inspection and does not resurrect it', async () => {
    const { consumer, controller, manager, runtimeConnection, stream } = await fixture(
      'admin-deleted'
    )
    await controller('ensure').reconcile()
    const updater = controller('ensure', { maxAckPending: 11 })
    await updater.refresh()
    beforeRequest(runtimeConnection, '.CONSUMER.CREATE.', async () => {
      await manager.consumers.delete(stream, consumer)
    })

    await expect(updater.reconcile()).rejects.toThrow()
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
    await expect(updater.refresh()).rejects.toThrow()
    expect(updater.inspect().active).toBeUndefined()
    expect(updater.inspect().state).toBeUndefined()

    await expect(updater.reconcile()).resolves.toMatchObject({
      status: 'created',
      after: { maxAckPending: 11 },
    })
  })

  it('serializes concurrent reconciliations of one controller', async () => {
    const { consumer, controller, manager, stream } = await fixture('admin-concurrent')
    const ensure = controller('ensure', { maxAckPending: 12 })

    const results = await Promise.all([ensure.reconcile(), ensure.reconcile(), ensure.reconcile()])
    expect(results.map((result) => result.status)).toEqual(['created', 'unchanged', 'unchanged'])
    expect((await manager.consumers.info(stream, consumer)).config.max_ack_pending).toBe(12)
  })

  it('rejects a reconciliation interrupted by runtime close without creating the consumer', async () => {
    const { consumer, controller, manager, runtime, runtimeConnection, stream } = await fixture(
      'admin-closed'
    )
    const owned = controller('owned')
    beforeRequest(runtimeConnection, '.CONSUMER.CREATE.', () => runtime.close())

    await expect(owned.reconcile()).rejects.toThrow()
    expect(runtimeConnection.isClosed()).toBe(true)
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
    expect(owned.inspect().active).toBeUndefined()
    await expect(owned.reconcile()).rejects.toThrow()
  })
})
