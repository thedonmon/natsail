import type { Consumer, ConsumerMessages, ConsumerNotification, JsMsg } from '@nats-io/jetstream'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { natsCodecs } from '@natsail/core'
import { consumeJetStream, createJetStreamSessionSource } from '@natsail/jetstream'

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

function deferred<T = void>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((done, fail) => {
    resolve = done
    reject = fail
  })
  return { promise, resolve, reject }
}

function missing(name: 'ConsumerNotFoundError' | 'StreamNotFoundError') {
  return Object.assign(new Error('consumer not found'), { name })
}

/** One ordered consumer whose messages, status notifications, and server info the test drives. */
function controlledConsumer() {
  const queued: JsMsg[] = []
  const notifications: ConsumerNotification[] = []
  let wake = deferred()
  let closed = false
  const signal = () => {
    wake.resolve()
    wake = deferred()
  }
  const messages = {
    async *[Symbol.asyncIterator]() {
      while (!closed) {
        if (queued.length === 0) await wake.promise
        const message = queued.shift()
        if (message && !closed) yield message
      }
    },
    async *status() {
      while (!closed) {
        if (notifications.length === 0) await wake.promise
        const notification = notifications.shift()
        if (notification && !closed) yield notification
      }
    },
    close: vi.fn(async () => {
      closed = true
      signal()
    }),
    closed: async () => undefined,
  } as unknown as ConsumerMessages
  // Startup reads num_pending; each later uncached call confirms the consumer on the server.
  const serverInfo = vi.fn<() => Promise<unknown>>(async () => ({ name: 'ordered_1' }))
  const consumer = {
    consume: async () => messages,
    info: vi.fn(async (cached?: boolean) => {
      if (cached) return { name: 'ordered_1' }
      if (consumer.info.mock.calls.length === 1) return { name: 'ordered_1', num_pending: 0 }
      return serverInfo()
    }),
    delete: vi.fn(async () => true),
  }
  return {
    consumer: consumer as unknown as Consumer,
    serverInfo,
    messages,
    deliver(sequence: number) {
      queued.push({
        data: natsCodecs.text.encode(String(sequence)),
        subject: 'events.one',
        info: { stream: 'EVENTS', streamSequence: sequence, pending: 0 },
        redelivered: false,
      } as JsMsg)
      signal()
    },
    notify(notification: ConsumerNotification) {
      notifications.push(notification)
      signal()
    },
  }
}

const options = {
  stream: 'EVENTS',
  filter: 'events.>',
  start: 'all' as const,
  codec: natsCodecs.text,
}

async function turn(): Promise<void> {
  for (let index = 0; index < 64; index += 1) await Promise.resolve()
}

describe('JetStream consumer loss signals', () => {
  beforeEach(() => {
    mocks.getConsumer.mockReset()
  })

  function recoveringSession(first = controlledConsumer(), signal?: AbortSignal) {
    const second = controlledConsumer()
    mocks.getConsumer
      .mockResolvedValueOnce(first.consumer)
      .mockResolvedValueOnce(second.consumer)
    const runtime = fakeConnectionRuntime()
    const received: number[] = []
    const lease = createJetStreamSessionSource(runtime, {
      ...options,
      recovery: { delayMs: 0 },
      ...(signal === undefined ? {} : { signal }),
    })(async (delivery) => {
      received.push(delivery.cursor.sequence)
    })
    return { first, second, runtime, lease, received }
  }

  it('keeps the attempt when a 503 arrives while the consumer still exists', async () => {
    const { first, runtime, lease, received } = recoveringSession()
    await lease.ready
    first.deliver(1)

    first.notify({ type: 'no_responders', code: 503 })
    await vi.waitFor(() => expect(first.serverInfo).toHaveBeenCalledOnce())
    first.deliver(2)

    await vi.waitFor(() => expect(received).toEqual([1, 2]))
    expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 0 })
    expect(mocks.getConsumer).toHaveBeenCalledOnce()
    await lease.close()
    await runtime.close()
  })

  it.each([
    ['consumer_deleted', { type: 'consumer_deleted', code: 409, description: 'Consumer Deleted' }],
    ['no_responders', { type: 'no_responders', code: 503 }],
  ] as const)(
    'restarts once after the server confirms the consumer is gone on %s',
    async (_name, notification) => {
      const { first, second, runtime, lease, received } = recoveringSession()
      await lease.ready
      first.deliver(1)
      await vi.waitFor(() => expect(received).toEqual([1]))
      first.serverInfo.mockRejectedValue(missing('ConsumerNotFoundError'))

      first.notify(notification)

      await vi.waitFor(() => expect(lease.inspect().restarts).toBe(1))
      await vi.waitFor(() => expect(mocks.getConsumer).toHaveBeenCalledTimes(2))
      second.deliver(2)
      await vi.waitFor(() => expect(received).toEqual([1, 2]))
      await lease.close()
      await runtime.close()
    }
  )

  it('leaves recovery to the client when it starts recreating the consumer during confirmation', async () => {
    const { first, runtime, lease, received } = recoveringSession()
    await lease.ready
    const confirmation = deferred<unknown>()
    first.serverInfo.mockReturnValue(confirmation.promise)

    first.notify({ type: 'no_responders', code: 503 })
    await vi.waitFor(() => expect(first.serverInfo).toHaveBeenCalledOnce())
    first.notify({ type: 'reset', name: 'ordered_1' })
    await turn()
    confirmation.reject(missing('ConsumerNotFoundError'))
    await turn()
    first.deliver(1)

    await vi.waitFor(() => expect(received).toEqual([1]))
    expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 0 })
    expect(mocks.getConsumer).toHaveBeenCalledOnce()
    await lease.close()
    await runtime.close()
  })

  it.each(['close', 'abort'] as const)(
    'closes once without a restart when %s races a consumer deletion',
    async (end) => {
      const controller = new AbortController()
      const { first, runtime, lease } = recoveringSession(controlledConsumer(), controller.signal)
      await lease.ready
      const confirmation = deferred<unknown>()
      first.serverInfo.mockReturnValue(confirmation.promise)

      first.notify({ type: 'consumer_deleted', code: 409, description: 'Consumer Deleted' })
      await vi.waitFor(() => expect(first.serverInfo).toHaveBeenCalledOnce())
      const closing = end === 'close' ? lease.close() : (controller.abort(), lease.closed)
      confirmation.reject(missing('ConsumerNotFoundError'))

      await expect(closing).resolves.toBeUndefined()
      expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 0 })
      expect(lease.inspect().error).toBeUndefined()
      expect(mocks.getConsumer).toHaveBeenCalledOnce()
      await runtime.close()
    }
  )

  it('leaves a plain consumeJetStream lease on the client reset for both signals', async () => {
    const only = controlledConsumer()
    mocks.getConsumer.mockResolvedValueOnce(only.consumer)
    const runtime = fakeConnectionRuntime()
    const received: number[] = []
    const lease = consumeJetStream(runtime, options, async (delivery) => {
      received.push(delivery.cursor.sequence)
    })
    await lease.ready
    only.serverInfo.mockRejectedValue(missing('ConsumerNotFoundError'))

    only.notify({ type: 'consumer_deleted', code: 409, description: 'Consumer Deleted' })
    only.notify({ type: 'no_responders', code: 503 })
    await turn()
    only.deliver(1)

    await vi.waitFor(() => expect(received).toEqual([1]))
    expect(lease.inspect().phase).toBe('live')
    expect(only.serverInfo).not.toHaveBeenCalled()
    expect(only.messages.close).not.toHaveBeenCalled()
    await lease.close()
    await runtime.close()
  })
})
