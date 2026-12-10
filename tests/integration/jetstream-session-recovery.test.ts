import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import type { NatsConnection } from '@nats-io/nats-core'
import { afterEach, describe, expect, it } from 'vitest'

import { createMemoryCheckpointStore, type CheckpointStore } from '@natsail/checkpoints'
import { createNatsRuntime, natsCodecs, type NatsRuntimeEvent } from '@natsail/core'
import {
  createJetStreamSessionSource,
  defineReducingJetStreamSession,
  type JetStreamLeaseInspection,
  type JetStreamSessionRecoveryOptions,
} from '@natsail/jetstream'
import { createSessionRegistry } from '@natsail/session'

import { connectToTestNats, uniqueSubject } from './helpers.js'

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

function settlesWithin(closed: Promise<void>, ms: number): Promise<unknown> {
  return Promise.race([
    closed.then(
      () => 'closed',
      (error: unknown) => error
    ),
    sleep(ms).then(() => 'still waiting'),
  ])
}

describe('recovering JetStream session lifecycle', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  })

  async function fixture(prefix: string, options: { createStream?: boolean } = {}) {
    const admin = await connectToTestNats()
    const manager = await jetstreamManager(admin)
    const client = jetstream(admin)
    const stream = `RECOVER_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const subject = uniqueSubject(prefix)
    if (options.createStream !== false) {
      await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    }
    // Each runtime connection is a fresh client so a test can kill the active one.
    const connections: NatsConnection[] = []
    const runtime = createNatsRuntime({
      connect: async () => {
        const connection = await connectToTestNats()
        connections.push(connection)
        return connection
      },
    })
    const events: NatsRuntimeEvent[] = []
    void (async () => {
      for await (const event of runtime.events) events.push(event)
    })()
    const diagnostics = (code: string) =>
      events.filter((event) => event.type === 'diagnostic' && event.code === code)
    const consumerCreates: string[] = []
    const watcher = admin.subscribe(`$JS.API.CONSUMER.CREATE.${stream}.>`, {
      callback: (_error, message) => {
        consumerCreates.push(message.subject.split('.')[5]!)
      },
    })
    cleanups.push(async () => {
      watcher.unsubscribe()
      await runtime.close().catch(() => undefined)
      await Promise.allSettled(connections.map((connection) => connection.close()))
      await manager.streams.delete(stream).catch(() => undefined)
      await admin.drain()
    })
    const streamConsumers = async () => {
      const names: string[] = []
      for await (const info of manager.consumers.list(stream)) names.push(info.name)
      return names
    }
    const killActiveConnection = async () => {
      await connections.at(-1)!.close()
    }
    return {
      admin,
      client,
      diagnostics,
      runtime,
      stream,
      subject,
      consumerCreates,
      streamConsumers,
      killActiveConnection,
    }
  }

  function recoveringSession(
    setup: Awaited<ReturnType<typeof fixture>>,
    recovery: JetStreamSessionRecoveryOptions,
    extra: { signal?: AbortSignal; store?: CheckpointStore } = {}
  ) {
    const received: number[] = []
    const lease = createJetStreamSessionSource(setup.runtime, {
      stream: setup.stream,
      filter: setup.subject,
      start: 'all',
      codec: natsCodecs.text,
      recovery,
      ...(extra.signal === undefined ? {} : { signal: extra.signal }),
      ...(extra.store === undefined ? {} : { resume: { key: 'session', store: extra.store } }),
    })(async (delivery) => {
      received.push(delivery.cursor.sequence)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    return { lease, received }
  }

  it('closes cleanly and deletes its consumer when the caller aborts after ready', async () => {
    const setup = await fixture('abort-ready')
    await setup.client.publish(setup.subject, 'one')
    const controller = new AbortController()
    const { lease, received } = recoveringSession(
      setup,
      { delayMs: 10 },
      { signal: controller.signal }
    )

    await lease.ready
    await expect.poll(() => received).toEqual([1])
    expect(await setup.streamConsumers()).toHaveLength(1)

    controller.abort()

    await expect(lease.closed).resolves.toBeUndefined()
    expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 0 })
    expect(lease.inspect().error).toBeUndefined()
    expect(await setup.streamConsumers()).toEqual([])
    expect(setup.consumerCreates).toHaveLength(1)
  })

  it('stops a pending retry delay on abort without opening another consumer', async () => {
    const setup = await fixture('abort-delay')
    await setup.client.publish(setup.subject, 'one')
    const controller = new AbortController()
    const { lease, received } = recoveringSession(
      setup,
      { delayMs: 60_000 },
      { signal: controller.signal }
    )
    await lease.ready
    await expect.poll(() => received).toEqual([1])

    await setup.killActiveConnection()
    await expect.poll(() => lease.inspect().phase).toBe('reconnecting')
    expect(lease.inspect().restarts).toBe(1)

    controller.abort()

    expect(await settlesWithin(lease.closed, 2_000)).toBe('closed')
    expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 1 })
    expect(lease.inspect().error).toBeUndefined()
    await sleep(200)
    expect(setup.consumerCreates).toHaveLength(1)
  })

  it('stops a pending retry delay when the runtime closes and drops the failed attempt error', async () => {
    const setup = await fixture('runtime-close-delay')
    const memory = createMemoryCheckpointStore()
    let loads = 0
    const store: CheckpointStore = {
      async load(key) {
        loads += 1
        if (loads === 1) throw new Error('checkpoint store unavailable')
        return memory.load(key)
      },
      save: (key, checkpoint) => memory.save(key, checkpoint),
      clear: (key) => memory.clear(key),
    }
    const { lease } = recoveringSession(setup, { delayMs: 60_000 }, { store })
    await expect.poll(() => lease.inspect().phase).toBe('reconnecting')
    expect(lease.inspect().error).toMatchObject({ message: 'checkpoint store unavailable' })

    await setup.runtime.close()

    expect(await settlesWithin(lease.closed, 2_000)).toBe('closed')
    expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 1 })
    expect(lease.inspect().error).toBeUndefined()
    expect(loads).toBe(1)
    expect(setup.consumerCreates).toEqual([])
  })

  it.each(['close', 'abort'] as const)(
    'holds one runtime reservation across a retry delay and releases it once on %s',
    async (end) => {
      const setup = await fixture(`reservation-${end}`)
      await setup.client.publish(setup.subject, 'one')
      const controller = new AbortController()
      const { lease, received } = recoveringSession(
        setup,
        { delayMs: 60_000 },
        { signal: controller.signal }
      )
      const reserved = { activeResources: 1, usedJetStreamConsumers: 1, usedBufferedMessages: 32 }
      await lease.ready
      await expect.poll(() => received).toEqual([1])
      expect(setup.runtime.inspect()).toMatchObject(reserved)

      await setup.killActiveConnection()
      await expect.poll(() => lease.inspect().phase).toBe('reconnecting')
      expect(setup.runtime.inspect()).toMatchObject(reserved)

      if (end === 'close') await lease.close()
      else controller.abort()
      await lease.closed
      await sleep(50)

      expect(setup.runtime.inspect()).toMatchObject({
        activeResources: 0,
        usedJetStreamConsumers: 0,
        usedBufferedMessages: 0,
        usedBufferedBytes: 0,
      })
    }
  )

  it('reports no terminal phase or attempt error while a failure is recovered', async () => {
    const setup = await fixture('no-flash')
    await setup.client.publish(setup.subject, 'one')
    const { lease, received } = recoveringSession(setup, { delayMs: 10 })
    const seen: JetStreamLeaseInspection[] = []
    lease.subscribe(() => seen.push(lease.inspect()))
    await lease.ready
    await expect.poll(() => received).toEqual([1])

    await setup.killActiveConnection()
    await expect.poll(() => lease.inspect().restarts).toBe(1)
    await expect.poll(() => lease.inspect().phase).toBe('live')

    expect(seen.map((inspection) => inspection.phase)).toContain('reconnecting')
    expect(seen.filter((inspection) => ['closed', 'error'].includes(inspection.phase))).toEqual(
      []
    )
    expect(
      seen.filter((inspection) => inspection.error !== undefined && inspection.phase !== 'reconnecting')
    ).toEqual([])
    expect(lease.inspect().error).toBeUndefined()
  })

  it('keeps recovering when a lease listener throws', async () => {
    const setup = await fixture('throwing-listener')
    await setup.client.publish(setup.subject, 'one')
    const { lease, received } = recoveringSession(setup, { delayMs: 10 })
    let thrown = 0
    lease.subscribe(() => {
      thrown += 1
      throw new TypeError('listener bug')
    })
    await lease.ready
    await expect.poll(() => received).toEqual([1])

    await setup.killActiveConnection()
    await setup.client.publish(setup.subject, 'two')

    await expect.poll(() => received, { timeout: 5_000 }).toEqual([1, 2])
    expect(lease.inspect()).toMatchObject({ phase: 'live', restarts: 1 })
    expect(thrown).toBeGreaterThan(0)
    await expect.poll(() => setup.diagnostics('listener-failed').length).toBe(thrown)
    await expect(lease.close()).resolves.toBeUndefined()
  })

  it.each([
    { name: 'shouldRetry aborts and allows a retry', retry: true, delayFails: false },
    { name: 'shouldRetry aborts and refuses a retry', retry: false, delayFails: false },
    { name: 'shouldRetry aborts and delayMs throws', retry: true, delayFails: true },
  ])('closes cleanly without a restart when $name', async ({ retry, delayFails }) => {
    const setup = await fixture('retry-callback-abort', { createStream: false })
    const controller = new AbortController()
    let decisions = 0
    const { lease } = recoveringSession(
      setup,
      {
        delayMs: delayFails
          ? () => {
              throw new Error('delay unavailable')
            }
          : 10,
        shouldRetry: () => {
          decisions += 1
          controller.abort()
          return retry
        },
      },
      { signal: controller.signal }
    )

    await expect(lease.closed).resolves.toBeUndefined()
    expect(decisions).toBe(1)
    expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 0 })
    expect(lease.inspect().error).toBeUndefined()
    expect(setup.diagnostics('session-retrying')).toEqual([])
  })

  it('closes an open recovering session cleanly when only the runtime closes', async () => {
    const setup = await fixture('runtime-close')
    await setup.client.publish(setup.subject, 'one')
    const { lease, received } = recoveringSession(setup, { delayMs: 10 })
    await lease.ready
    await expect.poll(() => received).toEqual([1])

    await setup.runtime.close()

    await expect(lease.closed).resolves.toBeUndefined()
    expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 0 })
    expect(await setup.streamConsumers()).toEqual([])
  })

  it('closes a reducing session cleanly when only the runtime closes', async () => {
    const setup = await fixture('runtime-close-reducing')
    await setup.client.publish(setup.subject, 'one')
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())
    const definition = defineReducingJetStreamSession(
      setup.runtime,
      `reducing-${setup.stream}`,
      { stream: setup.stream, filter: setup.subject, start: 'all', codec: natsCodecs.text },
      { scope: 'count:v1', initial: () => 0, reduce: (count) => count + 1 }
    )
    const handle = registry.acquire(definition)
    await handle.ready
    await expect.poll(() => handle.getSnapshot().value?.data).toBe(1)

    await setup.runtime.close()

    await expect.poll(() => handle.getSnapshot().phase, { timeout: 3_000 }).toBe('closed')
    // The default recovery delay is one second; a mistaken retry would fail after it.
    await sleep(1_500)
    expect(handle.getSnapshot()).toMatchObject({ phase: 'closed', value: { restarts: 0 } })
    expect(handle.getSnapshot().error).toBeUndefined()
    expect(await setup.streamConsumers()).toEqual([])
  })

  it('replaces a consumer lost mid-stream and resumes after the last cursor', async () => {
    const setup = await fixture('resume')
    await setup.client.publish(setup.subject, 'one')
    await setup.client.publish(setup.subject, 'two')
    const { lease, received } = recoveringSession(setup, { delayMs: 10 })
    await lease.ready
    await expect.poll(() => received).toEqual([1, 2])

    await setup.killActiveConnection()
    await expect.poll(() => lease.inspect().restarts).toBe(1)
    await setup.client.publish(setup.subject, 'three')

    await expect.poll(() => received, { timeout: 5_000 }).toEqual([1, 2, 3])
    await expect.poll(() => lease.inspect().phase).toBe('live')
    expect(lease.inspect().cursor).toMatchObject({ stream: setup.stream, sequence: 3 })
    expect(setup.consumerCreates).toHaveLength(2)
  })

  it('ends in error with the last failure once recovery attempts are exhausted', async () => {
    const setup = await fixture('exhausted', { createStream: false })
    const { lease } = recoveringSession(setup, { delayMs: 10, maxAttempts: 2 })

    const error = await lease.closed.then(
      () => undefined,
      (reason: unknown) => reason
    )

    expect(error).toBeInstanceOf(Error)
    expect((error as Error).message).toMatch(/stream not found/)
    await expect(lease.ready).rejects.toBe(error)
    expect(lease.inspect()).toMatchObject({ phase: 'error', restarts: 1, error })
    await expect(lease.caughtUp).rejects.toBe(error)
    expect(setup.consumerCreates).toEqual([])
    await sleep(50)
    expect(setup.runtime.inspect()).toMatchObject({ activeResources: 0, usedJetStreamConsumers: 0 })
  })

  it('deletes the consumer of a recovery attempt that was still opening at close', async () => {
    const setup = await fixture('close-in-flight')
    await setup.client.publish(setup.subject, 'one')
    const memory = createMemoryCheckpointStore()
    let loads = 0
    let releaseLoad!: () => void
    const loadGate = new Promise<void>((resolve) => {
      releaseLoad = resolve
    })
    const store: CheckpointStore = {
      async load(key) {
        loads += 1
        if (loads === 1) throw new Error('checkpoint store unavailable')
        await loadGate
        return memory.load(key)
      },
      save: (key, checkpoint) => memory.save(key, checkpoint),
      clear: (key) => memory.clear(key),
    }
    const { lease, received } = recoveringSession(setup, { delayMs: 0 }, { store })
    await expect.poll(() => loads).toBe(2)
    expect(lease.inspect()).toMatchObject({ phase: 'reconnecting', restarts: 1 })

    const closing = lease.close()
    releaseLoad()
    await closing

    expect(lease.inspect()).toMatchObject({ phase: 'closed', restarts: 1 })
    expect(received).toEqual([])
    expect(setup.consumerCreates).toHaveLength(1)
    expect(await setup.streamConsumers()).toEqual([])
  })
})
