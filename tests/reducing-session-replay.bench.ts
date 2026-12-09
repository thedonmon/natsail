import type { Consumer, ConsumerMessages, JsMsg } from '@nats-io/jetstream'
import { test, vi } from 'vitest'

import { natsCodecs } from '@natsail/core'
import { defineReducingJetStreamSession } from '@natsail/jetstream'
import { createSessionRegistry } from '@natsail/session'

import { fakeConnectionRuntime } from './fixtures/fakes'

const mocks = vi.hoisted(() => ({ getConsumer: vi.fn() }))

vi.mock('@nats-io/jetstream', async (importOriginal) => {
  const original = await importOriginal<typeof import('@nats-io/jetstream')>()
  return {
    ...original,
    jetstream: () => ({ consumers: { get: mocks.getConsumer } }),
    jetstreamManager: () => ({
      streams: { info: async () => ({ created: 'epoch', state: { first_seq: 1 } }) },
    }),
  }
})

const EVENTS = 5_000
const replayed = Array.from(
  { length: EVENTS },
  (_, index) =>
    ({
      data: natsCodecs.text.encode('1'),
      subject: 'events.one',
      info: { stream: 'EVENTS', streamSequence: index + 1, pending: EVENTS - index - 1 },
      redelivered: false,
    }) as JsMsg
)

/** Yields the backlog, then stays open like a live ordered consumer. */
function replayConsumer(pending: number): Consumer {
  let stop!: () => void
  const stopped = new Promise<void>((resolve) => (stop = resolve))
  const messages = {
    async *[Symbol.asyncIterator]() {
      yield* replayed
      await stopped
    },
    close: async () => stop(),
    closed: async () => undefined,
    status: async function* () {},
  } as unknown as ConsumerMessages
  return {
    consume: async () => messages,
    info: async () => ({ num_pending: pending }),
    delete: async () => true,
  } as unknown as Consumer
}

/** `live` delivers every event after catch-up, one published state per event. */
async function reduceAll(delivery: 'replay' | 'live', idleEventsReader: boolean): Promise<void> {
  mocks.getConsumer.mockImplementation(async () =>
    replayConsumer(delivery === 'replay' ? EVENTS : 0)
  )
  const runtime = fakeConnectionRuntime()
  const registry = createSessionRegistry()
  const idle = idleEventsReader ? registry.events[Symbol.asyncIterator]() : undefined
  const handle = registry.acquire(
    defineReducingJetStreamSession(
      runtime,
      'bench',
      {
        stream: 'EVENTS',
        filter: 'events.>',
        start: 'all',
        codec: natsCodecs.text,
        ...(delivery === 'live' ? { batchPolicy: { maxItems: 1 }, liveBatchMs: 0 } : {}),
      },
      { scope: 'count:v1', initial: () => 0, reduce: (count) => count + 1 }
    )
  )
  await new Promise<void>((resolve) => {
    const check = () => {
      const value = handle.getSnapshot().value
      if (value?.phase === 'live' && value.data === EVENTS) resolve()
    }
    handle.subscribe(check)
    check()
  })
  await handle.release()
  await registry.close()
  await idle?.return?.()
  await runtime.close()
}

test(`reduces ${EVENTS} events through a reducing session`, async ({ bench }) => {
  await bench.compare(
    bench('replay, no registry events reader', () => reduceAll('replay', false)),
    bench('replay, idle registry events reader', () => reduceAll('replay', true)),
    bench('live, no registry events reader', () => reduceAll('live', false)),
    bench('live, idle registry events reader', () => reduceAll('live', true))
  )
})
