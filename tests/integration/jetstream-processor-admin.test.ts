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
  JetStreamProcessorReconciliationError,
  type JetStreamProcessorAdminOptions,
  type JetStreamProcessorEditableField,
  type JetStreamProcessorImmutableField,
} from '@natsail/jetstream'

import { createJetStreamProcessorControllerForRecovery } from '../../packages/jetstream/src/processor-admin.js'
import { connectToTestNats, uniqueSubject } from './helpers.js'

type AdminPatch = Partial<Omit<JetStreamProcessorAdminOptions, 'stream' | 'consumer'>>

const ownerMetadata = { 'natsail.io/processor-owner': 'natsail' }
const resumeAfterMetadataKey = 'natsail.io/processor-resume-after'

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

  /**
   * Runs `before` ahead of the next `times` JetStream API requests whose subject starts with
   * `prefix`, such as `$JS.API.CONSUMER.CREATE.<stream>.<consumer>`, then restores the connection.
   */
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

  /** A runtime that opens a new server connection whenever the previous one closed. */
  function reconnectingRuntime() {
    const connections: NatsConnection[] = []
    const runtime = createNatsRuntime({
      connect: async () => {
        const connection = await connectToTestNats()
        connections.push(connection)
        return connection
      },
    })
    closeAfterTest.push(() => runtime.close())
    return { connections, runtime }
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

  it.each([undefined, 0])(
    'refuses to recreate a delivered start:new consumer that has no acknowledgement boundary (resumeAfter %s)',
    async (resumeAfter) => {
    const { client, consumer, controller, manager, runtime, stream, subject } = await fixture(
      'admin-unsafe-boundary'
    )
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    await client.publish(subject, 'delivered but unacknowledged')
    const delivery = await (await client.consumers.get(stream, consumer)).next({ expires: 1_000 })
    expect(delivery).not.toBeNull()
    const before = await manager.consumers.info(stream, consumer)

    const options: JetStreamProcessorAdminOptions = {
      stream,
      consumer: { mode: 'owned', name: consumer },
      filter: subject,
      start: 'all',
    }
    const recreator =
      resumeAfter === undefined
        ? controller('owned')
        : createJetStreamProcessorControllerForRecovery(runtime, options, resumeAfter)
    await expect(recreator.reconcile()).rejects.toMatchObject({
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

    expect(bind.inspect().active).toBeDefined()
    await manager.consumers.delete(stream, consumer)
    await expect(bind.reconcile()).resolves.toMatchObject({ status: 'rejected', reason: 'missing' })
    expect(bind.inspect().active).toBeUndefined()
    expect(bind.inspect().state).toBeUndefined()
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
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
      async () => {
        await manager.consumers.delete(stream, consumer)
      }
    )

    await expect(updater.reconcile()).rejects.toThrow()
    expect(fired()).toBe(1)
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
    await expect(updater.refresh()).rejects.toThrow()
    expect(updater.inspect().active).toBeUndefined()
    expect(updater.inspect().state).toBeUndefined()

    await expect(updater.reconcile()).resolves.toMatchObject({
      status: 'created',
      after: { maxAckPending: 11 },
    })
  })

  it.each(['controller delete', 'external delete'] as const)(
    'creates a consumer missing after %s from the configured start, not an adopted boundary',
    async (deletion) => {
      const { client, consumer, controller, manager, stream, subject } = await fixture(
        'admin-adopted-delete'
      )
      await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
      const pull = async () => (await client.consumers.get(stream, consumer)).next({ expires: 1_000 })
      await client.publish(subject, 'one')
      await (await pull())!.ackAck()
      const owned = controller('owned', { start: 'new' })
      await expect(owned.reconcile()).resolves.toMatchObject({ status: 'recreated' })
      await client.publish(subject, 'two')
      await (await pull())!.ackAck()

      if (deletion === 'controller delete') {
        await expect(owned.delete()).resolves.toEqual({ status: 'deleted' })
        expect(owned.inspect().desired).toMatchObject({ deliverPolicy: DeliverPolicy.New })
        expect(owned.inspect().desired).not.toHaveProperty('startSequence')
      } else {
        await manager.consumers.delete(stream, consumer)
      }
      await expect(owned.reconcile()).resolves.toMatchObject({ status: 'created' })
      expect((await manager.consumers.info(stream, consumer)).config).toMatchObject({
        deliver_policy: DeliverPolicy.New,
      })
      expect(owned.inspect().desired).not.toHaveProperty('startSequence')
      await expect(owned.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
      const three = await client.publish(subject, 'three')
      expect((await pull())?.seq).toBe(three.seq)
    }
  )

  it.each([
    ['error', false],
    ['update-editable', false],
    ['recreate-owned', false],
    ['error', true],
    ['update-editable', true],
    ['recreate-owned', true],
  ] as const)(
    'reconnects to a consumer recovered from a boundary without drift (driftPolicy %s, acknowledged %s)',
    async (driftPolicy, acknowledged) => {
      const { client, consumer, manager, stream, subject } = await fixture('admin-recovered')
      const { connections, runtime } = reconnectingRuntime()
      const received: string[] = []
      const lease = processJetStream(
        runtime,
        {
          stream,
          consumer: { mode: 'owned', name: consumer },
          filter: subject,
          start: 'all',
          driftPolicy,
          recovery: { maxAttempts: 10, delayMs: 10 },
          codec: natsCodecs.text,
        },
        ({ value }) => {
          received.push(value)
        }
      )
      closeAfterTest.push(() => lease.close().catch(() => undefined))
      await lease.ready
      const expected: string[] = []
      if (acknowledged) {
        const last = await client.publish(subject, 'one')
        expected.push('one')
        await expect.poll(() => received).toEqual(expected)
        await expect
          .poll(async () => (await manager.consumers.info(stream, consumer)).ack_floor.stream_seq)
          .toBe(last.seq)
      }
      const waiting = () =>
        expect
          .poll(async () => (await manager.consumers.info(stream, consumer)).num_waiting, {
            timeout: 10_000,
          })
          .toBeGreaterThan(0)

      await waiting()
      await manager.consumers.delete(stream, consumer)
      await expect.poll(() => lease.inspect().restarts, { timeout: 10_000 }).toBe(1)
      await expect.poll(() => lease.inspect().phase, { timeout: 10_000 }).toBe('live')
      const recovered = await manager.consumers.info(stream, consumer)
      expect(recovered.config.deliver_policy).toBe(
        acknowledged ? DeliverPolicy.StartSequence : DeliverPolicy.All
      )

      await waiting()
      await connections.at(-1)!.close()
      await expect.poll(() => lease.inspect().restarts, { timeout: 10_000 }).toBe(2)
      await expect.poll(() => lease.inspect().phase, { timeout: 10_000 }).toBe('live')
      expect((await manager.consumers.info(stream, consumer)).created).toBe(recovered.created)

      await client.publish(subject, 'two')
      expected.push('two')
      await expect.poll(() => received, { timeout: 10_000 }).toEqual(expected)
      expect(lease.inspect().phase).toBe('live')
    },
    30_000
  )

  it('snapshots administration options and isolates inspection results', async () => {
    const { consumer, manager, runtime, stream, subject, other } = await fixture('admin-snapshot')
    const filter = [subject]
    const metadata: Record<string, string> = { revision: 'one' }
    const options: JetStreamProcessorAdminOptions = {
      stream,
      consumer: { mode: 'ensure', name: consumer },
      filter,
      start: 'all',
      metadata,
    }
    const controller = createJetStreamProcessorController(runtime, options)
    const created = await controller.reconcile()
    expect(created).toMatchObject({ status: 'created' })
    ;(created.after!.filters as string[]).push(other)
    ;(created.editableDrift as string[]).push('maxAckPending')
    expect(controller.inspect().lastReconciliation).toMatchObject({
      editableDrift: [],
      after: { filters: [subject] },
    })
    const before = await manager.consumers.info(stream, consumer)

    options.maxAckPending = 50
    options.start = 'new'
    filter.push(other)
    metadata.revision = 'two'
    const inspection = controller.inspect()
    ;(inspection.desired.filters as string[]).push(other)
    ;(inspection.active!.metadata as Record<string, string>).revision = 'three'

    await expect(controller.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect(controller.inspect().desired).toMatchObject({
      filters: [subject],
      metadata: { revision: 'one' },
      deliverPolicy: DeliverPolicy.All,
    })
    expect(controller.inspect().desired).not.toHaveProperty('maxAckPending')
    expect((await manager.consumers.info(stream, consumer)).config).toEqual(before.config)
  })

  it('reports a memoryStorage: false consumer as unchanged after creating it', async () => {
    const { controller } = await fixture('admin-file-storage')
    const ensure = controller('ensure', { memoryStorage: false })
    await expect(ensure.reconcile()).resolves.toMatchObject({ status: 'created' })
    await expect(ensure.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect(ensure.inspect().active).toMatchObject({ memoryStorage: false })
  })

  it('refuses to recreate an owned consumer whose delivery policy has no safe boundary', async () => {
    const { client, consumer, controller, manager, stream, subject } = await fixture(
      'admin-last-policy'
    )
    await client.publish(subject, 'retained')
    await manager.consumers.add(stream, {
      durable_name: consumer,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.Last,
      filter_subject: subject,
      metadata: { 'natsail.io/processor-owner': 'natsail' },
    })
    const before = await manager.consumers.info(stream, consumer)

    const error = await controller('owned').reconcile().then(
      () => undefined,
      (failure: unknown) => failure
    )
    expect(error).toBeInstanceOf(JetStreamProcessorConfigurationError)
    expect(error).toMatchObject({ code: 'reconciliation-rejected' })
    expect((error as Error).message).not.toContain('start:new')
    const after = await manager.consumers.info(stream, consumer)
    expect(after.created).toBe(before.created)
    expect(after.config.deliver_policy).toBe(DeliverPolicy.Last)
  })

  it('clears cached state when an owned replacement and its rollback both fail', async () => {
    const { client, consumer, controller, manager, runtimeConnection, stream, subject } =
      await fixture('admin-double-failure')
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    const pending = await client.publish(subject, 'pending')
    const recreator = controller('owned', { start: 'new' })
    await recreator.refresh()
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
      async () => {
        throw new Error('injected consumer create failure')
      },
      2
    )

    await expect(recreator.reconcile()).rejects.toBeInstanceOf(AggregateError)
    expect(fired()).toBe(2)
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
    expect(recreator.inspect().active).toBeUndefined()
    expect(recreator.inspect().state).toBeUndefined()

    // The next reconciliation rebuilds from the deleted consumer's boundary, not a new tail.
    await expect(recreator.reconcile()).resolves.toMatchObject({
      status: 'created',
      deliveryBoundary: 1,
    })
    const delivery = await (await client.consumers.get(stream, consumer)).next({ expires: 1_000 })
    expect(delivery?.seq).toBe(pending.seq)
  })

  it.each<
    [
      string,
      JetStreamProcessorAdminOptions['start'],
      number | undefined,
      number,
      string | undefined,
      'unchanged' | 'rejected',
    ]
  >([
    ['a recovering start:new processor past its resume boundary', 'new', 10, 500, '499', 'rejected'],
    ['a fresh start:new controller on an unmarked consumer', 'new', undefined, 1, undefined, 'rejected'],
    ['a recovering start after 100 below its configured start', { after: 100 }, 105, 1, '0', 'rejected'],
    ['a recovering start:all processor on an operator replacement', 'all', 50, 10, undefined, 'rejected'],
    ['a marker that disagrees with the start sequence', 'all', 50, 41, '30', 'rejected'],
    ['a recovering start:all processor on its recovered consumer', 'all', 50, 41, '40', 'unchanged'],
    ['a fresh start:new controller on its recovered consumer', 'new', undefined, 6, '5', 'unchanged'],
  ])(
    'adopts an owned start sequence only with NATSail provenance: %s',
    async (_name, start, resumeAfter, startSequence, marker, status) => {
      const { consumer, manager, runtime, stream, subject } = await fixture('admin-provenance')
      await manager.consumers.add(stream, {
        durable_name: consumer,
        ack_policy: AckPolicy.Explicit,
        deliver_policy: DeliverPolicy.StartSequence,
        opt_start_seq: startSequence,
        filter_subject: subject,
        metadata: {
          ...ownerMetadata,
          ...(marker === undefined ? {} : { [resumeAfterMetadataKey]: marker }),
        },
      })
      const before = await manager.consumers.info(stream, consumer)
      const options: JetStreamProcessorAdminOptions = {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start,
        driftPolicy: 'error',
      }
      const controller =
        resumeAfter === undefined
          ? createJetStreamProcessorController(runtime, options)
          : createJetStreamProcessorControllerForRecovery(runtime, options, resumeAfter)

      const result = await controller.reconcile()
      if (status === 'unchanged') {
        expect(result).toMatchObject({ status: 'unchanged' })
      } else {
        expect(result).toMatchObject({
          status: 'rejected',
          reason: 'drift',
          immutableDrift: expect.arrayContaining(['startSequence']),
        })
      }
      const after = await manager.consumers.info(stream, consumer)
      expect(after.created).toBe(before.created)
      expect(after.config).toEqual(before.config)
    }
  )

  it.each(['a live reconciliation', 'delete()'] as const)(
    'forgets a failed replacement boundary after %s',
    async (forget) => {
    const { client, consumer, controller, manager, runtimeConnection, stream, subject } =
      await fixture('admin-stale-replacement')
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    await client.publish(subject, 'pending')
    const recreator = controller('owned', { start: 'new' })
    await recreator.refresh()
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
      async () => {
        throw new Error('injected consumer create failure')
      },
      2
    )
    await expect(recreator.reconcile()).rejects.toBeInstanceOf(AggregateError)
    expect(fired()).toBe(2)

    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    if (forget === 'delete()') {
      await expect(recreator.delete()).resolves.toEqual({ status: 'deleted' })
    } else {
      await expect(recreator.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
      await manager.consumers.delete(stream, consumer)
    }
    await expect(recreator.reconcile()).resolves.toMatchObject({ status: 'created' })
    expect((await manager.consumers.info(stream, consumer)).config.deliver_policy).toBe(
      DeliverPolicy.New
    )
  })

  it('does not keep an adopted start from a reconciliation that was rejected', async () => {
    const { client, consumer, controller, manager, other, stream, subject } = await fixture(
      'admin-rejected-adoption'
    )
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    await client.publish(subject, 'one')
    await (await (await client.consumers.get(stream, consumer)).next({ expires: 1_000 }))!.ackAck()
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'recreated',
    })
    await manager.consumers.update(stream, consumer, { filter_subject: other })

    const strict = controller('owned', { start: 'new', driftPolicy: 'error' })
    await expect(strict.reconcile()).resolves.toMatchObject({
      status: 'rejected',
      editableDrift: ['filters'],
      immutableDrift: [],
    })
    expect(strict.inspect().desired).toMatchObject({ deliverPolicy: DeliverPolicy.New })
    expect(strict.inspect().desired).not.toHaveProperty('startSequence')
    await manager.consumers.delete(stream, consumer)
    await manager.consumers.add(stream, {
      durable_name: consumer,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.New,
      replay_policy: ReplayPolicy.Instant,
      filter_subject: subject,
      metadata: ownerMetadata,
    })
    await expect(strict.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
  })

  it.each([
    ['all', 'memoryStorage'],
    ['all', 'replayPolicy'],
    ['new', 'memoryStorage'],
    ['new', 'replayPolicy'],
    ['after N', 'memoryStorage'],
    ['after N', 'replayPolicy'],
  ] as const)(
    'recreates an unacknowledged start:%s consumer for %s drift that a fresh controller accepts',
    async (startName, field) => {
      const { client, consumer, controller, manager, stream, subject } = await fixture(
        'admin-recreate-start'
      )
      const start = startName === 'after N' ? { after: 2 } : startName
      for (const value of ['one', 'two', 'three']) await client.publish(subject, value)
      const [initial, changed]: [AdminPatch, AdminPatch] =
        field === 'memoryStorage'
          ? [{ memoryStorage: true }, { memoryStorage: false }]
          : [{ replayPolicy: ReplayPolicy.Original }, { replayPolicy: ReplayPolicy.Instant }]
      await expect(controller('owned', { start, ...initial }).reconcile()).resolves.toMatchObject({
        status: 'created',
      })

      await expect(controller('owned', { start, ...changed }).reconcile()).resolves.toMatchObject({
        status: 'recreated',
        immutableDrift: [field],
      })
      const recreated = await manager.consumers.info(stream, consumer)
      if (startName === 'all') expect(recreated.config.deliver_policy).toBe(DeliverPolicy.All)
      await expect(controller('owned', { start, ...changed }).reconcile()).resolves.toMatchObject({
        status: 'unchanged',
      })
      expect((await manager.consumers.info(stream, consumer)).created).toBe(recreated.created)
    }
  )

  /** Replaces the owned consumer with an unmarked one that starts at `startSequence`. */
  async function moveOwnedConsumer(
    fx: Awaited<ReturnType<typeof fixture>>,
    startSequence: number
  ) {
    await fx.manager.consumers.delete(fx.stream, fx.consumer)
    await fx.manager.consumers.add(fx.stream, {
      durable_name: fx.consumer,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.StartSequence,
      opt_start_seq: startSequence,
      replay_policy: ReplayPolicy.Instant,
      filter_subject: fx.subject,
      metadata: ownerMetadata,
    })
  }

  function recovering(
    fx: Awaited<ReturnType<typeof fixture>>,
    resumeAfter: number,
    patch: AdminPatch = {}
  ) {
    return createJetStreamProcessorControllerForRecovery(
      fx.runtime,
      {
        stream: fx.stream,
        consumer: { mode: 'owned', name: fx.consumer },
        filter: fx.subject,
        start: 'all',
        ...patch,
      },
      resumeAfter
    )
  }

  it('recreates a moved consumer no later than the processor recovery boundary', async () => {
    const fx = await fixture('admin-cap-boundary')
    const { client, consumer, controller, manager, stream, subject } = fx
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    for (let value = 1; value <= 20; value += 1) await client.publish(subject, String(value))
    const original = await client.consumers.get(stream, consumer)
    for (let value = 1; value <= 10; value += 1) {
      await (await original.next({ expires: 1_000 }))!.ackAck()
    }
    await moveOwnedConsumer(fx, 15)

    const recreator = recovering(fx, 10)
    await expect(recreator.reconcile()).resolves.toMatchObject({
      status: 'recreated',
      deliveryBoundary: 11,
    })
    expect((await manager.consumers.info(stream, consumer)).config.opt_start_seq).toBe(11)
    const recreated = await client.consumers.get(stream, consumer)
    const received: number[] = []
    for (let index = 0; index < 4; index += 1) {
      const message = await recreated.next({ expires: 1_000 })
      received.push(message!.seq)
      await message!.ackAck()
    }
    expect(received).toEqual([11, 12, 13, 14])
    await expect(recovering(fx, 10).reconcile()).resolves.toMatchObject({ status: 'unchanged' })
  })

  it('recreates a moved consumer from the start when the recovery boundary is 0', async () => {
    const fx = await fixture('admin-zero-boundary')
    await expect(fx.controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    for (let value = 1; value <= 6; value += 1) await fx.client.publish(fx.subject, String(value))
    await moveOwnedConsumer(fx, 5)

    await expect(recovering(fx, 0).reconcile()).resolves.toMatchObject({
      status: 'recreated',
      deliveryBoundary: 1,
    })
    const recreated = await fx.manager.consumers.info(fx.stream, fx.consumer)
    expect(recreated.config.deliver_policy).toBe(DeliverPolicy.All)
    await expect(recovering(fx, 0).reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect((await fx.manager.consumers.info(fx.stream, fx.consumer)).created).toBe(recreated.created)
  })

  it.each([
    ['an unacknowledged consumer', 0],
    ['a consumer acknowledged through 2', 2],
  ] as const)(
    'recreates %s below the configured start at the configured start without churn',
    async (_name, acknowledged) => {
      const fx = await fixture('admin-floor-boundary')
      const { client, consumer, controller, manager, stream, subject } = fx
      await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
      for (let value = 1; value <= 6; value += 1) await client.publish(subject, String(value))
      const original = await client.consumers.get(stream, consumer)
      for (let index = 0; index < acknowledged; index += 1) {
        await (await original.next({ expires: 1_000 }))!.ackAck()
      }

      await expect(controller('owned', { start: { after: 4 } }).reconcile()).resolves.toMatchObject({
        status: 'recreated',
        deliveryBoundary: 5,
      })
      const recreated = await manager.consumers.info(stream, consumer)
      expect(recreated.config.opt_start_seq).toBe(5)
      await expect(controller('owned', { start: { after: 4 } }).reconcile()).resolves.toMatchObject({
        status: 'unchanged',
      })
      expect((await manager.consumers.info(stream, consumer)).created).toBe(recreated.created)
    }
  )

  it.each(['missing', 'moved'] as const)(
    'lets the configured start win over a lower recovery boundary for a %s consumer',
    async (state) => {
      const fx = await fixture('admin-config-wins')
      if (state === 'moved') {
        await expect(fx.controller('owned', { start: { after: 10 } }).reconcile()).resolves.toMatchObject({
          status: 'created',
        })
        await moveOwnedConsumer(fx, 20)
      }

      await expect(recovering(fx, 5, { start: { after: 10 } }).reconcile()).resolves.toMatchObject({
        status: state === 'missing' ? 'created' : 'recreated',
      })
      const recreated = await fx.manager.consumers.info(fx.stream, fx.consumer)
      expect(recreated.config.opt_start_seq).toBe(11)
      await expect(recovering(fx, 5, { start: { after: 10 } }).reconcile()).resolves.toMatchObject({
        status: 'unchanged',
      })
      expect((await fx.manager.consumers.info(fx.stream, fx.consumer)).created).toBe(recreated.created)
    }
  )

  it('converges when two recovering controllers with different boundaries reconcile together', async () => {
    const fx = await fixture('admin-concurrent-boundaries')
    await expect(fx.controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    for (let value = 1; value <= 20; value += 1) await fx.client.publish(fx.subject, String(value))
    await moveOwnedConsumer(fx, 15)
    const lower = recovering(fx, 5)
    const higher = recovering(fx, 10)

    await Promise.allSettled([lower.reconcile(), higher.reconcile()])
    await lower.reconcile()
    await higher.reconcile()
    const settled = await fx.manager.consumers.info(fx.stream, fx.consumer)
    expect(settled.config.opt_start_seq).toBe(6)
    await expect(lower.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    await expect(higher.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect((await fx.manager.consumers.info(fx.stream, fx.consumer)).created).toBe(settled.created)
  })

  it.each([
    ['new', 'new', 0],
    ['all at boundary 0', 'all', 0],
    ['all with acknowledgements', 'all', 2],
  ] as const)(
    'rolls a failed replacement back to a consumer the original %s config accepts',
    async (_name, start, acknowledged) => {
      const fx = await fixture('admin-rollback-accepted')
      const { client, consumer, controller, manager, runtimeConnection, stream, subject } = fx
      for (let value = 1; value <= 3; value += 1) await client.publish(subject, String(value))
      await expect(controller('owned', { start }).reconcile()).resolves.toMatchObject({
        status: 'created',
      })
      const original = await client.consumers.get(stream, consumer)
      for (let index = 0; index < acknowledged; index += 1) {
        await (await original.next({ expires: 1_000 }))!.ackAck()
      }
      const fired = beforeRequest(
        runtimeConnection,
        `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
        async () => {
          throw new Error('injected replacement failure')
        }
      )

      await expect(
        controller('owned', { start, memoryStorage: true }).reconcile()
      ).rejects.toThrow('injected replacement failure')
      expect(fired()).toBe(1)
      const restored = await manager.consumers.info(stream, consumer)
      if (start === 'all' && acknowledged === 0) {
        expect(restored.config.deliver_policy).toBe(DeliverPolicy.All)
      }
      await expect(
        controller('owned', { start, driftPolicy: 'error' }).reconcile()
      ).resolves.toMatchObject({ status: 'unchanged' })
    }
  )

  it('rolls back to the original consumer without applying the new configured start', async () => {
    const { client, consumer, controller, manager, runtimeConnection, stream, subject } =
      await fixture('admin-rollback-original-start')
    for (let value = 1; value <= 20; value += 1) await client.publish(subject, String(value))
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    const original = await client.consumers.get(stream, consumer)
    for (let index = 0; index < 3; index += 1) {
      await (await original.next({ expires: 1_000 }))!.ackAck()
    }
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
      async () => {
        throw new Error('injected replacement failure')
      }
    )

    await expect(
      controller('owned', { start: { after: 10 }, memoryStorage: true }).reconcile()
    ).rejects.toThrow('injected replacement failure')
    expect(fired()).toBe(1)
    expect((await manager.consumers.info(stream, consumer)).config.opt_start_seq).toBe(4)
    await expect(controller('owned', { driftPolicy: 'error' }).reconcile()).resolves.toMatchObject({
      status: 'unchanged',
    })
    const restored = await client.consumers.get(stream, consumer)
    const received: number[] = []
    for (let index = 0; index < 7; index += 1) {
      const message = await restored.next({ expires: 1_000 })
      received.push(message!.seq)
      await message!.ackAck()
    }
    expect(received).toEqual([4, 5, 6, 7, 8, 9, 10])
  })

  it('keeps a failed replacement boundary for the next recovery attempt', async () => {
    const { client, consumer, controller, runtime, runtimeConnection, stream, subject } =
      await fixture('admin-retry-boundary')
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    const original = await client.consumers.get(stream, consumer)
    for (let value = 1; value <= 3; value += 1) {
      await client.publish(subject, String(value))
      await (await original.next({ expires: 1_000 }))!.ackAck()
    }
    let failures = 0
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
      async () => {
        failures += 1
        if (failures === 2) {
          for (const value of ['4', '5']) await client.publish(subject, value)
        }
        throw new Error('injected consumer create failure')
      },
      2
    )
    const received: string[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'new',
        memoryStorage: true,
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      ({ value }) => {
        received.push(value)
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    expect(fired()).toBe(2)
    expect(lease.inspect().restarts).toBeGreaterThanOrEqual(1)
    await client.publish(subject, '6')
    await expect.poll(() => received, { timeout: 5_000 }).toEqual(['4', '5', '6'])
  }, 20_000)

  it('keeps the replacement boundary when the delete removes the consumer but fails', async () => {
    const { client, consumer, controller, runtime, runtimeConnection, stream, subject } =
      await fixture('admin-ambiguous-delete')
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    const original = await client.consumers.get(stream, consumer)
    for (let value = 1; value <= 3; value += 1) {
      await client.publish(subject, String(value))
      await (await original.next({ expires: 1_000 }))!.ackAck()
    }
    const request = runtimeConnection.request
    let deletes = 0
    runtimeConnection.request = async function (requested, ...rest) {
      const reply = await request.call(runtimeConnection, requested, ...rest)
      if (requested.startsWith(`$JS.API.CONSUMER.DELETE.${stream}.${consumer}`) && deletes++ === 0) {
        runtimeConnection.request = request
        for (const value of ['4', '5']) await client.publish(subject, value)
        throw new Error('injected delete reply loss')
      }
      return reply
    }
    closeAfterTest.push(async () => {
      runtimeConnection.request = request
    })
    const received: string[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'new',
        memoryStorage: true,
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      ({ value }) => {
        received.push(value)
      }
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await lease.ready
    expect(deletes).toBe(1)
    expect(lease.inspect().restarts).toBeGreaterThanOrEqual(1)
    await client.publish(subject, '6')
    await expect.poll(() => received, { timeout: 5_000 }).toEqual(['4', '5', '6'])
  }, 20_000)

  it('keeps the replacement boundary while a foreign consumer holds the name', async () => {
    const { client, consumer, controller, manager, runtimeConnection, stream, subject } =
      await fixture('admin-foreign-boundary')
    await expect(controller('owned', { start: 'new' }).reconcile()).resolves.toMatchObject({
      status: 'created',
    })
    const original = await client.consumers.get(stream, consumer)
    for (let value = 1; value <= 3; value += 1) {
      await client.publish(subject, String(value))
      await (await original.next({ expires: 1_000 }))!.ackAck()
    }
    const request = runtimeConnection.request
    runtimeConnection.request = async function (requested, ...rest) {
      const reply = await request.call(runtimeConnection, requested, ...rest)
      if (requested.startsWith(`$JS.API.CONSUMER.DELETE.${stream}.${consumer}`)) {
        runtimeConnection.request = request
        throw new Error('injected delete reply loss')
      }
      return reply
    }
    closeAfterTest.push(async () => {
      runtimeConnection.request = request
    })
    const owned = controller('owned', { start: 'new', memoryStorage: true })
    await expect(owned.reconcile()).rejects.toThrow('injected delete reply loss')

    await manager.consumers.add(stream, {
      durable_name: consumer,
      ack_policy: AckPolicy.Explicit,
      filter_subject: subject,
    })
    await expect(owned.reconcile()).resolves.toMatchObject({ status: 'rejected', reason: 'ownership' })
    await manager.consumers.delete(stream, consumer)
    for (const value of ['4', '5']) await client.publish(subject, value)

    await expect(owned.reconcile()).resolves.toMatchObject({ status: 'created' })
    const recreated = await manager.consumers.info(stream, consumer)
    expect(recreated.config.deliver_policy).toBe(DeliverPolicy.StartSequence)
    expect(recreated.config.opt_start_seq).toBe(4)
  })

  it('keeps an owned replacement another controller created when the owned processor closes', async () => {
    const { consumer, controller, manager, runtime, stream, subject } =
      await fixture('admin-owned-replacement')
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        recovery: { delayMs: 60_000 },
        codec: natsCodecs.text,
      },
      () => undefined
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready
    const original = await manager.consumers.info(stream, consumer)

    // Another controller replaces the consumer while the processor waits to recover.
    const other = controller('owned')
    await expect(other.delete()).resolves.toEqual({ status: 'deleted' })
    await expect.poll(() => lease.inspect().phase, { timeout: 10_000 }).toBe('reconnecting')
    await expect(other.reconcile()).resolves.toMatchObject({ status: 'created' })
    const replacement = await manager.consumers.info(stream, consumer)
    expect(replacement.created).not.toBe(original.created)

    await lease.close()

    await expect(manager.consumers.info(stream, consumer)).resolves.toMatchObject({
      created: replacement.created,
    })
  }, 20_000)

  it('keeps an owned consumer the processor rejected for drift and never opened', async () => {
    const { consumer, controller, manager, runtime, stream, subject } =
      await fixture('admin-owned-drift')
    await expect(controller('owned').reconcile()).resolves.toMatchObject({ status: 'created' })
    const existing = await manager.consumers.info(stream, consumer)

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'new',
        driftPolicy: 'error',
        recovery: { maxAttempts: 1 },
        codec: natsCodecs.text,
      },
      () => undefined
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))

    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamProcessorReconciliationError)
    await expect(manager.consumers.info(stream, consumer)).resolves.toMatchObject({
      created: existing.created,
    })
  }, 20_000)

  it('closes cleanly when another controller already deleted the owned consumer', async () => {
    const { consumer, controller, manager, runtime, stream, subject } =
      await fixture('admin-owned-gone')
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumer },
        filter: subject,
        start: 'all',
        recovery: { delayMs: 60_000 },
        codec: natsCodecs.text,
      },
      () => undefined
    )
    closeAfterTest.push(() => lease.close().catch(() => undefined))
    await lease.ready

    await expect(controller('owned').delete()).resolves.toEqual({ status: 'deleted' })
    await expect.poll(() => lease.inspect().phase, { timeout: 10_000 }).toBe('reconnecting')

    await expect(lease.close()).resolves.toBeUndefined()
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
  }, 20_000)

  it.each([
    ['a start sequence above a zero recovery boundary', { after: 4 }, 'all', 0],
    ['an after-10 start above a recovery boundary of 5', { after: 10 }, { after: 10 }, 5],
  ] as const)(
    'rolls back without rewinding before the original consumer start: %s',
    async (_name, originalStart, start, resumeAfter) => {
      const fx = await fixture('admin-rollback-start')
      const { consumer, controller, manager, runtimeConnection, stream } = fx
      for (let value = 1; value <= 12; value += 1) await fx.client.publish(fx.subject, String(value))
      await expect(controller('owned', { start: originalStart }).reconcile()).resolves.toMatchObject({
        status: 'created',
      })
      const before = await manager.consumers.info(stream, consumer)
      const fired = beforeRequest(
        runtimeConnection,
        `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
        async () => {
          throw new Error('injected replacement failure')
        }
      )

      await expect(
        recovering(fx, resumeAfter, { start, memoryStorage: true }).reconcile()
      ).rejects.toThrow('injected replacement failure')
      expect(fired()).toBe(1)
      const restored = await manager.consumers.info(stream, consumer)
      expect(restored.config.opt_start_seq).toBe(before.config.opt_start_seq)
      expect(restored.config.metadata).toEqual(before.config.metadata)
      await expect(
        controller('owned', { start: originalStart, driftPolicy: 'error' }).reconcile()
      ).resolves.toMatchObject({ status: 'unchanged' })
    }
  )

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
    const fired = beforeRequest(
      runtimeConnection,
      `$JS.API.CONSUMER.CREATE.${stream}.${consumer}`,
      () => runtime.close()
    )

    await expect(owned.reconcile()).rejects.toThrow()
    expect(fired()).toBe(1)
    expect(runtimeConnection.isClosed()).toBe(true)
    await expect(manager.consumers.info(stream, consumer)).rejects.toThrow()
    expect(owned.inspect().active).toBeUndefined()
    await expect(owned.reconcile()).rejects.toThrow()
  })
})
