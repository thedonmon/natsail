import {
  AckPolicy,
  DeliverPolicy,
  ReplayPolicy,
  type ConsumerConfig,
  type ConsumerInfo,
} from '@nats-io/jetstream'
import type { NatsConnection } from '@nats-io/nats-core'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import {
  createJetStreamProcessorController,
  type JetStreamProcessorAdminOptions,
} from '@natsail/jetstream'

import { fakeConnectionRuntime } from './fixtures/fakes'

const mocks = vi.hoisted(() => ({
  add: vi.fn(),
  delete: vi.fn(),
  info: vi.fn(),
  manager: vi.fn(),
  pause: vi.fn(),
  update: vi.fn(),
}))

vi.mock('@nats-io/jetstream', async (importOriginal) => {
  const original = await importOriginal<typeof import('@nats-io/jetstream')>()
  return {
    ...original,
    jetstreamManager: (connection: NatsConnection) => mocks.manager(connection),
  }
})

const baseOptions: JetStreamProcessorAdminOptions = {
  stream: 'EVENTS',
  consumer: { mode: 'ensure', name: 'processor' },
  filter: 'events.>',
  start: 'all',
}

function info(
  config: Partial<ConsumerConfig> = {},
  state: Partial<ConsumerInfo> = {}
): ConsumerInfo {
  return {
    stream_name: 'EVENTS',
    name: 'processor',
    created: '2026-09-02T00:00:00.000Z',
    config: {
      durable_name: 'processor',
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.All,
      replay_policy: ReplayPolicy.Instant,
      filter_subject: 'events.>',
      ...config,
    },
    delivered: { consumer_seq: 12, stream_seq: 20, last_active: 0 },
    ack_floor: { consumer_seq: 10, stream_seq: 18, last_active: 0 },
    num_ack_pending: 2,
    num_pending: 8,
    num_redelivered: 3,
    num_waiting: 0,
    push_bound: false,
    paused: false,
    pause_remaining: 0,
    ...state,
  }
}

describe('JetStream processor administration', () => {
  let active: ConsumerInfo | undefined

  beforeEach(() => {
    active = info()
    mocks.info.mockReset().mockImplementation(async () => {
      if (active === undefined) throw { code: 404 }
      return active
    })
    mocks.add.mockReset().mockImplementation(async (_stream, config) => {
      active = info(config)
      return active
    })
    mocks.update.mockReset().mockImplementation(async (_stream, _name, config) => {
      active = info({ ...active!.config, ...config })
      return active
    })
    mocks.delete.mockReset().mockImplementation(async () => {
      active = undefined
      return true
    })
    mocks.manager.mockReset().mockImplementation(() => ({ consumers: mocks }))
  })

  it.each([
    [{ backoffMs: [] }, 'backoffMs'],
    [{ backoffMs: [100, 50] }, 'ordered'],
    [{ backoffMs: [100], ackWaitMs: 50 }, 'first backoffMs'],
    [{ backoffMs: [100, 200], maxDeliver: 1 }, 'must not exceed maxDeliver'],
    [{ ackSamplePercent: 101 }, 'ackSamplePercent'],
    [{ replicas: 0 }, 'replicas'],
    [{ metadata: { _nats_internal: 'no' } }, 'metadata'],
    [{ metadata: { 'natsail.io/processor-owner': 'natsail' } }, 'metadata'],
    [{ metadata: { 'natsail.io/processor-resume-after': '1' } }, 'metadata'],
    [{ driftPolicy: 'recreate-owned' }, 'cannot use driftPolicy recreate-owned'],
    [{ start: 'latest' }, 'start must be all, new, or an after sequence'],
    [{ consumer: { mode: 'adopt', name: 'processor' } }, 'consumer.mode'],
    [{ start: { after: -1 } }, 'start.after'],
    [{ start: { after: Number.MAX_SAFE_INTEGER } }, 'room for the next sequence'],
  ] as const)('rejects invalid administration options synchronously %#', (patch, message) => {
    expect(() =>
      createJetStreamProcessorController(fakeConnectionRuntime(), {
        ...baseOptions,
        ...patch,
      } as JetStreamProcessorAdminOptions)
    ).toThrow(message)
  })

  it('rejects a past pause deadline without contacting the server', async () => {
    const controller = createJetStreamProcessorController(fakeConnectionRuntime(), baseOptions)
    await expect(controller.pause(new Date(0))).rejects.toThrow('pause date must be in the future')
    expect(mocks.pause).not.toHaveBeenCalled()
  })

  it('compares only explicitly requested optional fields and canonicalizes maps and filters', async () => {
    active = info({
      replay_policy: ReplayPolicy.Original,
      filter_subjects: ['events.b', 'events.a'],
      metadata: { z: 'last', _nats_level: 'server-owned', a: 'first' },
      ack_wait: 9_000_000_000,
    })
    delete active.config.filter_subject
    const controller = createJetStreamProcessorController(fakeConnectionRuntime(), {
      ...baseOptions,
      filter: ['events.a', 'events.b'],
      metadata: { a: 'first', z: 'last' },
    })

    await expect(controller.reconcile()).resolves.toMatchObject({ status: 'unchanged' })
    expect(mocks.update).not.toHaveBeenCalled()
  })

  it('serializes operations and remains usable after a rejected operation', async () => {
    let release!: () => void
    const blocked = new Promise<void>((resolve) => {
      release = resolve
    })
    mocks.info
      .mockImplementationOnce(async () => {
        await blocked
        throw new Error('first failed')
      })
      .mockImplementation(async () => active!)
    const controller = createJetStreamProcessorController(fakeConnectionRuntime(), baseOptions)
    const first = controller.refresh()
    const second = controller.refresh()

    await vi.waitFor(() => expect(mocks.info).toHaveBeenCalledOnce())
    release()
    await expect(first).rejects.toThrow('first failed')
    await expect(second).resolves.toBeDefined()
    expect(mocks.info).toHaveBeenCalledTimes(2)
  })

  it('caches rich authoritative inspection state', async () => {
    const controller = createJetStreamProcessorController(fakeConnectionRuntime(), baseOptions)
    const inspection = await controller.refresh()

    expect(inspection).toMatchObject({
      state: {
        pendingAcknowledgements: 2,
        pendingMessages: 8,
        delivered: { consumer: 12, stream: 20 },
        acknowledged: { consumer: 10, stream: 18 },
        redeliveries: 3,
        paused: false,
      },
    })
    expect(controller.inspect()).toEqual(inspection)
  })

  it('rolls a failed owned recreation back to the acknowledgement boundary', async () => {
    active = info(
      {
        deliver_policy: DeliverPolicy.New,
        metadata: { 'natsail.io/processor-owner': 'natsail' },
      },
      {
        ack_floor: {
          consumer_seq: 6,
          stream_seq: 18,
          last_active: 0,
        },
      }
    )
    const recreationError = new Error('replacement rejected')
    mocks.add
      .mockReset()
      .mockRejectedValueOnce(recreationError)
      .mockImplementationOnce(async (_stream, config) => {
        active = info(config)
        return active
      })
    const controller = createJetStreamProcessorController(fakeConnectionRuntime(), {
      ...baseOptions,
      consumer: { mode: 'owned', name: 'processor' },
      start: 'all',
    })

    await expect(controller.reconcile()).rejects.toBe(recreationError)
    expect(mocks.delete).toHaveBeenCalledOnce()
    expect(mocks.add).toHaveBeenCalledTimes(2)
    expect(mocks.add).toHaveBeenLastCalledWith(
      'EVENTS',
      expect.objectContaining({
        deliver_policy: DeliverPolicy.StartSequence,
        opt_start_seq: 19,
      })
    )
    expect(active?.config).toMatchObject({
      deliver_policy: DeliverPolicy.StartSequence,
      opt_start_seq: 19,
    })
    expect(controller.inspect()).toMatchObject({
      active: {
        deliverPolicy: DeliverPolicy.StartSequence,
        startSequence: 19,
      },
    })
  })
})
