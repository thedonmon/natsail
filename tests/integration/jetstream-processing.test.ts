import {
  AckPolicy,
  jetstream,
  jetstreamManager,
  ReplayPolicy,
  StorageType,
} from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs, type NatsailTelemetryEvent } from '@natsail/core'
import {
  JetStreamProcessorConfigurationError,
  processJetStream,
  type JetStreamProcessorInspection,
} from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

describe('managed explicit-ack JetStream processing', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  it('acknowledges only after application processing succeeds and preserves the durable consumer', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing')

    await manager.streams.add({
      name: stream,
      subjects: [subject],
      storage: StorageType.Memory,
    })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    await client.publish(subject, 'work')
    let finishProcessing!: () => void
    const processing = new Promise<void>((resolve) => {
      finishProcessing = resolve
    })
    closeAfterTest.push(async () => finishProcessing())
    const received: string[] = []

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'ensure', name: consumerName },
        filter: subject,
        start: 'all',
        ackWaitMs: 5_000,
        maxDeliver: 3,
        codec: natsCodecs.text,
      },
      async (delivery) => {
        expect(delivery.subject).toBe(subject)
        received.push(delivery.value)
        await processing
      }
    )

    await lease.ready
    await expect.poll(() => received).toEqual(['work'])
    const before = await manager.consumers.info(stream, consumerName)
    expect(before.config.ack_policy).toBe(AckPolicy.Explicit)
    expect(before.ack_floor.stream_seq).toBe(0)

    finishProcessing()
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumerName)).ack_floor.stream_seq)
      .toBe(1)

    await lease.close()
    await expect(manager.consumers.info(stream, consumerName)).resolves.toBeDefined()
  })

  it('reuses an existing named consumer when ensure is called with the same contract', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing-ensure')

    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    const options = {
      stream,
      consumer: { mode: 'ensure' as const, name: consumerName },
      filter: subject,
      start: 'all' as const,
      ackWaitMs: 5_000,
      maxDeliver: 3,
      decode: (message: { data: Uint8Array }) => message.data,
    }
    const first = processJetStream(runtime, options, async () => undefined)
    await first.ready
    const created = await manager.consumers.info(stream, consumerName)
    await first.close()

    const second = processJetStream(runtime, options, async () => undefined)
    await second.ready
    const reused = await manager.consumers.info(stream, consumerName)

    expect(reused.created).toBe(created.created)
    expect(reused.config).toMatchObject(created.config)
    await second.close()
  })

  it('reports a typed contract error when ensure finds an incompatible named consumer', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const expectedSubject = uniqueSubject('processing-ensure-expected')
    const actualSubject = uniqueSubject('processing-ensure-actual')

    await manager.streams.add({
      name: stream,
      subjects: [expectedSubject, actualSubject],
      storage: StorageType.Memory,
    })
    await manager.consumers.add(stream, {
      durable_name: consumerName,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: 'all',
      filter_subject: actualSubject,
    })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'ensure', name: consumerName },
        filter: expectedSubject,
        start: 'all',
        driftPolicy: 'error',
        codec: natsCodecs.bytes,
      },
      async () => undefined
    )

    await expect(lease.ready).rejects.toMatchObject({
      code: 'reconciliation-rejected',
      result: { status: 'rejected', reason: 'drift', editableDrift: ['filters'] },
    })
    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamProcessorConfigurationError)
  })

  it('rejects binding an explicit-ack consumer whose filter does not match', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const expectedSubject = uniqueSubject('processing-expected')
    const actualSubject = uniqueSubject('processing-actual')

    await manager.streams.add({
      name: stream,
      subjects: [expectedSubject, actualSubject],
      storage: StorageType.Memory,
    })
    await manager.consumers.add(stream, {
      durable_name: consumerName,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: 'all',
      filter_subject: actualSubject,
    })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'bind', name: consumerName },
        filter: expectedSubject,
        start: 'all',
        codec: natsCodecs.bytes,
      },
      async () => undefined
    )

    await expect(lease.ready).rejects.toMatchObject({
      code: 'reconciliation-rejected',
      result: { status: 'rejected', reason: 'drift', editableDrift: ['filters'] },
    })
    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamProcessorConfigurationError)
  })

  it('rejects binding a consumer that does not use explicit acknowledgements', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing-config')

    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    await manager.consumers.add(stream, {
      durable_name: consumerName,
      ack_policy: AckPolicy.None,
      deliver_policy: 'all',
      filter_subject: subject,
    })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'bind', name: consumerName },
        filter: subject,
        start: 'all',
        codec: natsCodecs.bytes,
      },
      async () => undefined
    )

    await expect(lease.ready).rejects.toBeInstanceOf(JetStreamProcessorConfigurationError)
    await expect(lease.closed).rejects.toMatchObject({
      code: 'reconciliation-rejected',
      result: { status: 'rejected', reason: 'drift', immutableDrift: ['ackPolicy'] },
    })
  })

  it('deletes an owned consumer when its local lease closes', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing-owned')

    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumerName },
        filter: subject,
        start: 'new',
        codec: natsCodecs.bytes,
      },
      async () => undefined
    )

    await lease.ready
    await expect(manager.consumers.info(stream, consumerName)).resolves.toBeDefined()
    await lease.close()
    await expect(manager.consumers.info(stream, consumerName)).rejects.toThrow()
  })

  it('recreates a deleted owned consumer and deletes it when the runtime closes', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing-recovery')

    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const telemetry: NatsailTelemetryEvent[] = []
    const runtime = createNatsRuntime({
      connect: async () => runtimeConnection,
      telemetry: { record: (event) => telemetry.push(event) },
    })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })
    const received: string[] = []
    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'owned', name: consumerName },
        filter: subject,
        start: 'new',
        recovery: { maxAttempts: 5, delayMs: 10 },
        codec: natsCodecs.text,
      },
      ({ value }) => {
        received.push(value)
      }
    )
    const seen: JetStreamProcessorInspection[] = []
    lease.subscribe(() => seen.push(lease.inspect()))

    await lease.ready
    const first = await client.publish(subject, 'one')
    await expect.poll(() => received).toEqual(['one'])
    await expect
      .poll(async () => (await manager.consumers.info(stream, consumerName)).ack_floor.stream_seq)
      .toBe(first.seq)

    await manager.consumers.delete(stream, consumerName)
    await client.publish(subject, 'two')
    await expect.poll(() => lease.inspect().restarts, { timeout: 10_000 }).toBeGreaterThan(0)
    await expect.poll(() => lease.inspect().phase, { timeout: 10_000 }).toBe('live')
    await expect(manager.consumers.info(stream, consumerName)).resolves.toBeDefined()
    await expect.poll(() => received, { timeout: 10_000 }).toEqual(['one', 'two'])
    // Listeners see each attempt's acknowledgements, never a failing attempt's state.
    expect(seen.map((inspection) => inspection.acknowledged.stream)).toContain(first.seq)
    expect(seen.map((inspection) => inspection.phase)).toContain('reconnecting')
    expect(
      seen.filter(
        (inspection) =>
          ['closed', 'error'].includes(inspection.phase) ||
          (inspection.error !== undefined && inspection.phase !== 'reconnecting')
      )
    ).toEqual([])
    expect(
      telemetry.filter(
        (event) => event.type === 'counter' && event.name === 'natsail.jetstream.recoveries'
      )
    ).toHaveLength(lease.inspect().restarts)

    await runtime.close()
    await expect(lease.closed).resolves.toBeUndefined()
    await expect(manager.consumers.info(stream, consumerName)).rejects.toThrow()
  }, 20_000)

  describe('handler retry outcomes', () => {
    async function retryFixture(prefix: string) {
      const adminConnection = await connectToTestNats()
      const runtimeConnection = await connectToTestNats()
      const manager = await jetstreamManager(adminConnection)
      const client = jetstream(adminConnection)
      const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
      const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
      const subject = uniqueSubject(prefix)
      await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
      const telemetry: NatsailTelemetryEvent[] = []
      const runtime = createNatsRuntime({
        connect: async () => runtimeConnection,
        telemetry: { record: (event) => telemetry.push(event) },
      })
      closeAfterTest.push(async () => {
        await runtime.close()
        await manager.streams.delete(stream)
        await adminConnection.drain()
      })
      const acknowledgements = (operation: string) =>
        telemetry.filter(
          (event) =>
            event.type === 'counter' &&
            event.name === 'natsail.jetstream.acknowledgements' &&
            event.attributes?.['operation'] === operation &&
            event.attributes?.['outcome'] === 'success'
        ).length
      return { manager, client, runtime, stream, consumerName, subject, acknowledgements }
    }

    it('settles a retried delivery that is acknowledged on redelivery', async () => {
      const setup = await retryFixture('processing-retry')
      const attempts: number[] = []
      const lease = processJetStream(
        setup.runtime,
        {
          stream: setup.stream,
          consumer: { mode: 'ensure', name: setup.consumerName },
          filter: setup.subject,
          start: 'all',
          maxDeliver: 3,
          codec: natsCodecs.text,
        },
        ({ deliveryAttempt }) => {
          attempts.push(deliveryAttempt)
          return deliveryAttempt === 1 ? { action: 'retry', delayMs: 0 } : undefined
        }
      )
      await lease.ready
      const published = await setup.client.publish(setup.subject, 'job')

      await expect
        .poll(
          async () =>
            (await setup.manager.consumers.info(setup.stream, setup.consumerName)).ack_floor
              .stream_seq
        )
        .toBe(published.seq)
      expect(attempts).toEqual([1, 2])
      expect(lease.inspect()).toMatchObject({
        phase: 'live',
        pendingAcknowledgements: 0,
        acknowledged: { stream: published.seq },
        redeliveries: 1,
      })
      expect(setup.acknowledgements('nak')).toBe(1)
      expect(setup.acknowledgements('ack')).toBe(1)
    })

    it('keeps its state consistent when a delivery is retried past maxDeliver', async () => {
      const setup = await retryFixture('processing-retry-exhausted')
      const attempts: Array<{ value: string; attempt: number }> = []
      const lease = processJetStream(
        setup.runtime,
        {
          stream: setup.stream,
          consumer: { mode: 'ensure', name: setup.consumerName },
          filter: setup.subject,
          start: 'all',
          maxDeliver: 2,
          codec: natsCodecs.text,
        },
        ({ value, deliveryAttempt }) => {
          attempts.push({ value, attempt: deliveryAttempt })
          return value === 'poison' ? { action: 'retry', delayMs: 0 } : undefined
        }
      )
      await lease.ready
      await setup.client.publish(setup.subject, 'poison')
      await expect.poll(() => attempts.length).toBe(2)
      const healthy = await setup.client.publish(setup.subject, 'healthy')

      await expect.poll(() => lease.inspect().acknowledged.stream).toBe(healthy.seq)
      expect(attempts).toEqual([
        { value: 'poison', attempt: 1 },
        { value: 'poison', attempt: 2 },
        { value: 'healthy', attempt: 1 },
      ])
      expect(lease.inspect()).toMatchObject({
        phase: 'live',
        pendingAcknowledgements: 0,
        redeliveries: 1,
      })
      expect(setup.acknowledgements('nak')).toBe(2)
      expect(setup.acknowledgements('ack')).toBe(1)
    })
  })

  it('applies the supported durable-consumer delivery and redelivery configuration', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing-options')

    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })

    const lease = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'ensure', name: consumerName },
        filter: subject,
        start: 'new',
        replayPolicy: ReplayPolicy.Original,
        ackWaitMs: 1_234,
        maxDeliver: 7,
        maxAckPending: 8,
        codec: natsCodecs.bytes,
      },
      async () => undefined
    )

    await lease.ready
    const info = await manager.consumers.info(stream, consumerName)
    expect(info.config).toMatchObject({
      replay_policy: ReplayPolicy.Original,
      ack_wait: 1_234_000_000,
      max_deliver: 7,
      max_ack_pending: 8,
    })
    await lease.close()
  })

  it('leaves a failed delivery unacknowledged so a bound processor receives the redelivery', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `PROCESS_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const consumerName = `processor_${crypto.randomUUID().replaceAll('-', '_')}`
    const subject = uniqueSubject('processing-redelivery')

    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })
    await client.publish(subject, 'retry-me')

    const first = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'ensure', name: consumerName },
        filter: subject,
        start: 'all',
        ackWaitMs: 100,
        codec: natsCodecs.text,
      },
      async () => {
        throw new Error('processing failed')
      }
    )
    await first.ready
    await expect(first.closed).rejects.toThrow('processing failed')
    expect((await manager.consumers.info(stream, consumerName)).ack_floor.stream_seq).toBe(0)

    const redeliveries: Array<{ attempt: number; redelivered: boolean; value: string }> = []
    const second = processJetStream(
      runtime,
      {
        stream,
        consumer: { mode: 'bind', name: consumerName },
        filter: subject,
        start: 'all',
        codec: natsCodecs.text,
      },
      async (delivery) => {
        redeliveries.push({
          attempt: delivery.deliveryAttempt,
          redelivered: delivery.redelivered,
          value: delivery.value,
        })
      }
    )
    await second.ready
    await expect
      .poll(() => redeliveries)
      .toEqual([{ attempt: 2, redelivered: true, value: 'retry-me' }])
    await second.close()
  })
})
