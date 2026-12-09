import {
  AckPolicy,
  DeliverPolicy,
  ReplayPolicy,
  type ConsumerConfig,
  type ConsumerInfo,
  type Consumer,
  type ConsumerMessages,
  type JsMsg,
} from '@nats-io/jetstream'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import type { CheckpointStore } from '@natsail/checkpoints'
import { createNatsRuntime, natsCodecs, type NatsailTelemetryEvent } from '@natsail/core'
import { consumeJetStream, processJetStream } from '@natsail/jetstream'

import { fakeConnectionRuntime } from './fixtures/fakes'

const mocks = vi.hoisted(() => ({
  addConsumer: vi.fn(),
  infoConsumer: vi.fn(),
  updateConsumer: vi.fn(),
  getConsumer: vi.fn(),
  streamInfo: vi.fn(),
}))

vi.mock('@nats-io/jetstream', async (importOriginal) => {
  const original = await importOriginal<typeof import('@nats-io/jetstream')>()
  return {
    ...original,
    jetstream: () => ({ consumers: { get: mocks.getConsumer } }),
    jetstreamManager: () => ({
      consumers: {
        add: mocks.addConsumer,
        info: mocks.infoConsumer,
        update: mocks.updateConsumer,
      },
      streams: { info: mocks.streamInfo },
    }),
  }
})

const stream = 'PRIVATE_STREAM'
const filter = 'private.>'

function message(sequence: number, redelivered = false): JsMsg {
  return {
    ack: vi.fn(),
    data: natsCodecs.text.encode(`value-${sequence}`),
    info: {
      deliveryCount: redelivered ? 2 : 1,
      deliverySequence: sequence,
      pending: 0,
      stream,
      streamSequence: sequence,
    },
    redelivered,
    subject: 'private.subject',
  } as unknown as JsMsg
}

function processorInfo(config: Partial<ConsumerConfig>): ConsumerInfo {
  return {
    stream_name: stream,
    name: 'private-consumer',
    created: '2026-09-02T00:00:00.000Z',
    config: {
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.All,
      durable_name: 'private-consumer',
      filter_subject: filter,
      replay_policy: ReplayPolicy.Instant,
      ...config,
    },
    delivered: { consumer_seq: 0, stream_seq: 0, last_active: 0 },
    ack_floor: { consumer_seq: 0, stream_seq: 0, last_active: 0 },
    num_ack_pending: 0,
    num_pending: 0,
    num_redelivered: 0,
    num_waiting: 0,
    push_bound: false,
    pause_remaining: 0,
  }
}

function messages(deliveries: readonly JsMsg[]): ConsumerMessages {
  return {
    async *[Symbol.asyncIterator]() {
      yield* deliveries
    },
    close: vi.fn(async () => undefined),
    closed: vi.fn(async () => undefined),
    status: async function* () {},
  } as unknown as ConsumerMessages
}

function runtime(
  events: NatsailTelemetryEvent[],
  clock: { value: number }
): ReturnType<typeof createNatsRuntime> {
  return fakeConnectionRuntime({
    server: 'nats://private.example',
    telemetry: { record: (event) => events.push(event) },
    telemetryClock: { now: () => clock.value },
  })
}

describe('JetStream telemetry', () => {
  beforeEach(() => {
    let active: ConsumerInfo | undefined
    mocks.addConsumer.mockReset().mockImplementation(async (_stream, config) => {
      active = processorInfo(config)
      return active
    })
    mocks.infoConsumer.mockReset().mockImplementation(async () => {
      if (active === undefined) throw { code: 404 }
      return active
    })
    mocks.updateConsumer.mockReset()
    mocks.getConsumer.mockReset()
    mocks.streamInfo.mockReset().mockResolvedValue({
      created: '2026-09-02T00:00:00.000Z',
      state: { first_seq: 1 },
    })
  })

  it('measures replay, handlers, and checkpoint operations with an injected clock', async () => {
    const clock = { value: 0 }
    const events: NatsailTelemetryEvent[] = []
    const delivery = message(1)
    const source = messages([delivery])
    const consumer = {
      consume: vi.fn(async () => source),
      delete: vi.fn(async () => true),
      info: vi.fn(async () => {
        clock.value += 1
        return { num_pending: 1 }
      }),
    } as unknown as Consumer
    mocks.getConsumer.mockResolvedValue(consumer)
    const checkpoint: CheckpointStore = {
      clear: async () => undefined,
      load: async () => {
        clock.value += 2
        return undefined
      },
      save: async () => {
        clock.value += 3
      },
    }
    const nats = runtime(events, clock)

    const lease = consumeJetStream(
      nats,
      {
        stream,
        filter,
        start: 'all',
        resume: { key: 'private-checkpoint', store: checkpoint },
        codec: natsCodecs.text,
      },
      async () => {
        clock.value += 4
      }
    )

    await lease.closed
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.checkpoint.operation.duration',
        durationMs: 2,
        attributes: expect.objectContaining({ operation: 'load', outcome: 'success' }),
      })
    )
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.checkpoint.operation.duration',
        durationMs: 3,
        attributes: expect.objectContaining({ operation: 'save', outcome: 'success' }),
      })
    )
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.jetstream.handler.duration',
        durationMs: 4,
        attributes: expect.objectContaining({ operation: 'ordered-handler', outcome: 'success' }),
      })
    )
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.jetstream.replay.duration',
        durationMs: 10,
      })
    )
    expect(
      events
        .filter(
          (event) => event.type === 'gauge' && event.name === 'natsail.jetstream.replay.remaining'
        )
        .map((event) => (event.type === 'gauge' ? event.value : -1))
    ).toEqual([1, 0])
    expect(JSON.stringify(events)).not.toContain(stream)
    expect(JSON.stringify(events)).not.toContain(filter)
    expect(JSON.stringify(events)).not.toContain('private-checkpoint')
    expect(JSON.stringify(events)).not.toContain('private.subject')
    await nats.close()
  })

  it('never reads the telemetry clock on ordered or processor deliveries without a sink', async () => {
    const now = vi.fn(() => 0)
    const nats = fakeConnectionRuntime({ telemetryClock: { now } })
    const consumer = {
      consume: vi.fn(async () => messages([message(1), message(2, true)])),
      delete: vi.fn(async () => true),
      info: vi.fn(async () => ({
        num_pending: 1,
        config: {
          ack_policy: AckPolicy.Explicit,
          deliver_policy: DeliverPolicy.All,
          durable_name: 'private-consumer',
          filter_subject: filter,
          replay_policy: ReplayPolicy.Instant,
        },
      })),
    } as unknown as Consumer
    mocks.getConsumer.mockResolvedValue(consumer)
    const handled: string[] = []

    const ordered = consumeJetStream(
      nats,
      { stream, filter, start: 'all', codec: natsCodecs.text },
      ({ value }) => {
        handled.push(value)
      }
    )
    await ordered.closed
    const processor = processJetStream(
      nats,
      {
        stream,
        consumer: { mode: 'ensure', name: 'private-consumer' },
        filter,
        start: 'all',
        codec: natsCodecs.text,
      },
      ({ value }) => {
        handled.push(value)
      }
    )
    await processor.closed

    expect(handled).toEqual(['value-1', 'value-2', 'value-1', 'value-2'])
    expect(now).not.toHaveBeenCalled()
    await nats.close()
  })

  it.each([
    ['fewer than 100', 40, undefined, [40, 0]],
    ['exactly 100', 100, undefined, [100, 0]],
    ['a failure at delivery 150 of 250', 250, 150, [250, 150, 101]],
  ])(
    'samples replay.remaining for %s replayed deliveries and reports the last value',
    async (_label, pending, failAt, expected) => {
      const events: NatsailTelemetryEvent[] = []
      const consumer = {
        consume: vi.fn(async () =>
          messages(Array.from({ length: pending }, (_, index) => message(index + 1)))
        ),
        delete: vi.fn(async () => true),
        info: vi.fn(async () => ({ num_pending: pending })),
      } as unknown as Consumer
      mocks.getConsumer.mockResolvedValue(consumer)
      const nats = runtime(events, { value: 0 })
      let handled = 0

      const lease = consumeJetStream(
        nats,
        { stream, filter, start: 'all', codec: natsCodecs.text },
        () => {
          handled += 1
          if (handled === failAt) throw new Error('handler failed')
        }
      )

      if (failAt === undefined) await expect(lease.closed).resolves.toBeUndefined()
      else await expect(lease.closed).rejects.toThrow('handler failed')
      expect(
        events.flatMap((event) =>
          event.type === 'gauge' && event.name === 'natsail.jetstream.replay.remaining'
            ? [event.value]
            : []
        )
      ).toEqual(expected)
      await nats.close()
    }
  )

  it('measures processor redelivery, handler completion, and acknowledgement', async () => {
    const clock = { value: 20 }
    const events: NatsailTelemetryEvent[] = []
    const delivery = message(9, true)
    const source = messages([delivery])
    const consumer = {
      consume: vi.fn(async () => source),
      delete: vi.fn(async () => true),
      info: vi.fn(async () => ({
        config: {
          ack_policy: AckPolicy.Explicit,
          deliver_policy: DeliverPolicy.All,
          durable_name: 'private-consumer',
          filter_subject: filter,
          replay_policy: ReplayPolicy.Instant,
        },
      })),
    } as unknown as Consumer
    mocks.getConsumer.mockResolvedValue(consumer)
    const nats = runtime(events, clock)

    const lease = processJetStream(
      nats,
      {
        stream,
        consumer: { mode: 'ensure', name: 'private-consumer' },
        filter,
        start: 'all',
        codec: natsCodecs.text,
      },
      async () => {
        clock.value += 6
      }
    )

    await lease.closed
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'counter',
        name: 'natsail.jetstream.deliveries',
        attributes: expect.objectContaining({ redelivered: true }),
      })
    )
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.jetstream.handler.duration',
        durationMs: 6,
        attributes: expect.objectContaining({
          operation: 'processor-handler',
          outcome: 'success',
          redelivered: true,
        }),
      })
    )
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'counter',
        name: 'natsail.jetstream.acknowledgements',
        attributes: expect.objectContaining({ outcome: 'success', redelivered: true }),
      })
    )
    expect(delivery.ack).toHaveBeenCalledOnce()
    expect(JSON.stringify(events)).not.toContain('private-consumer')
    await nats.close()
  })

  it('reports checkpoint and replay failures without exposing the checkpoint key', async () => {
    const clock = { value: 30 }
    const events: NatsailTelemetryEvent[] = []
    const failure = new Error('checkpoint unavailable')
    const checkpoint: CheckpointStore = {
      clear: async () => undefined,
      load: async () => {
        clock.value += 4
        throw failure
      },
      save: async () => undefined,
    }
    const nats = runtime(events, clock)
    const lease = consumeJetStream(
      nats,
      {
        stream,
        filter,
        start: 'all',
        resume: { key: 'private-failing-key', store: checkpoint },
        codec: natsCodecs.text,
      },
      async () => undefined
    )
    void lease.ready.catch(() => undefined)
    void lease.caughtUp.catch(() => undefined)

    await expect(lease.closed).rejects.toBe(failure)
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.checkpoint.operation.duration',
        durationMs: 4,
        attributes: expect.objectContaining({ operation: 'load', outcome: 'failure' }),
      })
    )
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.jetstream.replay.duration',
        durationMs: 4,
        attributes: expect.objectContaining({ outcome: 'failure' }),
      })
    )
    expect(JSON.stringify(events)).not.toContain('private-failing-key')
    await nats.close()
  })

  it('reports processor handler failure and leaves the delivery unacknowledged', async () => {
    const clock = { value: 50 }
    const events: NatsailTelemetryEvent[] = []
    const delivery = message(10, true)
    const source = messages([delivery])
    const consumer = {
      consume: vi.fn(async () => source),
      delete: vi.fn(async () => true),
      info: vi.fn(async () => ({
        config: {
          ack_policy: AckPolicy.Explicit,
          deliver_policy: DeliverPolicy.All,
          durable_name: 'private-consumer',
          filter_subject: filter,
          replay_policy: ReplayPolicy.Instant,
        },
      })),
    } as unknown as Consumer
    mocks.getConsumer.mockResolvedValue(consumer)
    const nats = runtime(events, clock)
    const failure = new Error('application failed')
    const lease = processJetStream(
      nats,
      {
        stream,
        consumer: { mode: 'ensure', name: 'private-consumer' },
        filter,
        start: 'all',
        codec: natsCodecs.text,
      },
      async () => {
        clock.value += 5
        throw failure
      }
    )

    await expect(lease.closed).rejects.toBe(failure)
    expect(lease.inspect()).toMatchObject({
      phase: 'error',
      handlerFailure: failure,
      pendingAcknowledgements: 1,
      delivered: { consumer: 10, stream: 10 },
      acknowledged: { consumer: 0, stream: 0 },
    })
    expect(events).toContainEqual(
      expect.objectContaining({
        type: 'duration',
        name: 'natsail.jetstream.handler.duration',
        durationMs: 5,
        attributes: expect.objectContaining({
          operation: 'processor-handler',
          outcome: 'failure',
          redelivered: true,
        }),
      })
    )
    expect(delivery.ack).not.toHaveBeenCalled()
    await nats.close()
  })
})
