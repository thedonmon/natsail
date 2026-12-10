import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { Kvm } from '@nats-io/kv'
import { afterEach, describe, expect, it } from 'vitest'

import {
  createNatsRuntime,
  natsCodecs,
  type NatsailScheduler,
  type NatsPayloadCodec,
} from '@natsail/core'
import {
  createKvSessionSource,
  defineKvSession,
  JetStreamCatchUpCancelledError,
  JetStreamDecodeError,
  JetStreamKvBucketNotFoundError,
  type KvSessionSnapshot,
} from '@natsail/jetstream'
import { createSessionRegistry, SessionContractMismatchError } from '@natsail/session'

import { connectToTestNats } from './helpers.js'

const macrotask = () => new Promise((resolve) => setImmediate(resolve))

function gate() {
  let open!: () => void
  const opened = new Promise<void>((resolve) => {
    open = resolve
  })
  return { open, opened }
}

describe('JetStream KV state sessions', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  })

  async function kvFixture(bucketOptions: Parameters<Kvm['create']>[1] = {}) {
    const admin = await connectToTestNats()
    const manager = await jetstreamManager(admin)
    const bucket = `kv_${crypto.randomUUID().replaceAll('-', '_')}`
    const kv = await new Kvm(jetstream(admin)).create(bucket, {
      storage: StorageType.Memory,
      ...bucketOptions,
    })
    const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
    const stream = `KV_${bucket}`
    const streamConsumers = async () => {
      const names: string[] = []
      for await (const info of manager.consumers.list(stream)) names.push(info.name)
      return names
    }
    cleanups.push(async () => {
      await runtime.close().catch(() => undefined)
      await manager.streams.delete(stream).catch(() => undefined)
      await admin.drain().catch(() => undefined)
    })
    return { admin, manager, kv, bucket, stream, runtime, streamConsumers }
  }

  function pausingWorkBudget(pauseAtYield?: number) {
    let ticks = 0
    let yields = 0
    let pauseAt = pauseAtYield
    const paused = gate()
    const resume = gate()
    const scheduler: NatsailScheduler = {
      now: () => {
        ticks += 1
        return ticks
      },
      schedule: (task, delayMs) => {
        const timer = setTimeout(task, delayMs)
        return { cancel: () => clearTimeout(timer) }
      },
      yield: async () => {
        yields += 1
        if (yields === pauseAt) {
          paused.open()
          await resume.opened
        }
        await macrotask()
      },
    }
    return {
      workBudget: { yieldAfterMs: 1, scheduler },
      paused: paused.opened,
      resume: resume.open,
      pauseAtNextYield: () => {
        pauseAt = yields + 1
      },
    }
  }

  /** Holds the session's consumer deletes until `release`, and reports when one starts. */
  async function holdConsumerDeletes(runtime: ReturnType<typeof createNatsRuntime>, stream: string) {
    const connection = await runtime.connection()
    const request = connection.request
    const started = gate()
    const released = gate()
    connection.request = async function (subject, ...rest) {
      if (subject.startsWith(`$JS.API.CONSUMER.DELETE.${stream}.`)) {
        started.open()
        await released.opened
      }
      return request.call(connection, subject, ...rest)
    }
    cleanups.unshift(async () => {
      released.open()
      connection.request = request
    })
    return { started: started.opened, release: released.open }
  }

  it('hydrates many keys and revisions using last-per-subject without replaying old revisions', async () => {
    const { kv, bucket, runtime, streamConsumers } = await kvFixture({ history: 10 })
    const codec = natsCodecs.json<{ rev: number }>()
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())

    for (let keyIndex = 0; keyIndex < 20; keyIndex += 1) {
      for (let rev = 1; rev <= 5; rev += 1) {
        await kv.put(`k.${keyIndex}`, codec.encode({ rev }))
      }
    }
    await kv.put('deleted.key', codec.encode({ rev: 1 }))
    await kv.delete('deleted.key')

    const handle = registry.acquire(defineKvSession(runtime, `kv:${bucket}`, { bucket, codec }))
    await handle.ready

    const snapshot = handle.getSnapshot().value!
    expect(snapshot.phase).toBe('live')
    expect(snapshot.entries).toBe(snapshot.data)
    expect(snapshot.entries.size).toBe(20)
    expect(snapshot.entries.has('deleted.key')).toBe(false)
    for (let keyIndex = 0; keyIndex < 20; keyIndex += 1) {
      expect(snapshot.entries.get(`k.${keyIndex}`)).toEqual({ rev: 5 })
    }
    // 20 live keys + 1 deleted tombstone = 21 latest entries, not 102 total revisions.
    expect(snapshot.replay.delivered).toBe(21)

    await handle.release()
    await registry.close()
    expect(await streamConsumers()).toEqual([])
    expect(runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
      usedBufferedMessages: 0,
    })
  })

  it('keeps initial replaying empty, batches live puts/deletes/purges, and preserves snapshot immutability', async () => {
    const { kv, bucket, runtime } = await kvFixture()
    const codec = natsCodecs.text
    await kv.put('a', '1')
    await kv.put('b', '2')

    const snapshots: KvSessionSnapshot<string>[] = []
    const frozenAtPublish: Array<Map<string, string>> = []
    const lease = createKvSessionSource(runtime, {
      bucket,
      codec,
      liveBatchMs: 40,
      batchPolicy: { maxItems: 50 },
    })(async (snapshot) => {
      snapshots.push(snapshot)
      frozenAtPublish.push(new Map(snapshot.entries))
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))

    await lease.caughtUp
    await expect.poll(() => snapshots.at(-1)?.phase).toBe('live')

    expect(snapshots[0]?.phase).toBe('replaying')
    expect(snapshots[0]?.entries.size).toBe(0)
    expect(snapshots[0]?.entries).not.toBe(snapshots[1]?.entries)
    expect(Object.fromEntries(snapshots.at(-1)!.entries)).toEqual({ a: '1', b: '2' })

    const liveStartCount = snapshots.length
    await Promise.all([
      kv.put('a', '3'),
      kv.delete('b'),
      kv.put('c', '4').then(() => kv.purge('c')),
      kv.put('d', '5'),
      kv.put('e', '6'),
    ])

    await expect
      .poll(() => Object.fromEntries(snapshots.at(-1)!.entries))
      .toEqual({ a: '3', d: '5', e: '6' })

    const liveUpdates = snapshots.length - liveStartCount
    expect(liveUpdates).toBeGreaterThan(0)
    expect(liveUpdates).toBeLessThan(6)

    // No-op deletion advances cursor without copying the published Map.
    const beforeNoOp = snapshots.at(-1)!
    await kv.delete('never.existed')
    await expect.poll(() => snapshots.at(-1)?.cursor?.sequence).toBeGreaterThan(
      beforeNoOp.cursor!.sequence
    )
    const afterNoOp = snapshots.at(-1)!
    expect(afterNoOp.entries).toBe(beforeNoOp.entries)

    for (let index = 0; index < snapshots.length; index += 1) {
      expect(snapshots[index]!.entries).toEqual(frozenAtPublish[index]!)
    }
  })

  it('publishes the hydrated map only after a live batch applying to it in place finishes', async () => {
    const { kv, bucket, runtime } = await kvFixture()
    const codec = natsCodecs.text
    await kv.put('a', '1')
    await kv.put('b', '2')
    await kv.put('c', '3')

    const replaying = gate()
    const { workBudget, paused, resume, pauseAtNextYield } = pausingWorkBudget()
    const snapshots: KvSessionSnapshot<string>[] = []
    const frozenAtPublish: Array<Map<string, string>> = []
    const lease = createKvSessionSource(runtime, {
      bucket,
      codec,
      batchPolicy: { maxItems: 2 },
      liveBatchMs: 60_000,
      workBudget,
    })(async (snapshot) => {
      snapshots.push(snapshot)
      frozenAtPublish.push(new Map(snapshot.entries))
      if (snapshot.phase === 'replaying') await replaying.opened
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))

    // Replay finishes while the replaying snapshot is still being accepted, so catch-up waits.
    await expect.poll(() => lease.inspect().phase).toBe('live')
    // Two live puts fill one batch. Pause after the first lands in the unpublished map.
    pauseAtNextYield()
    await Promise.all([kv.put('live.1', '4'), kv.put('live.2', '5')])
    await paused
    replaying.open()
    // Let catch-up run as far as it can while the batch is paused.
    await macrotask()
    resume()
    await lease.caughtUp

    const live = snapshots.find((snapshot) => snapshot.phase === 'live')!
    expect(Object.fromEntries(live.entries)).toEqual({
      a: '1',
      b: '2',
      c: '3',
      'live.1': '4',
      'live.2': '5',
    })
    expect(live.cursor?.sequence).toBe(5)

    // Later live batches copy the published map instead of changing it.
    await Promise.all([kv.put('live.3', '6'), kv.delete('a')])
    await expect
      .poll(() => Object.fromEntries(snapshots.at(-1)!.entries))
      .toEqual({ b: '2', c: '3', 'live.1': '4', 'live.2': '5', 'live.3': '6' })
    for (let index = 0; index < snapshots.length; index += 1) {
      expect(snapshots[index]!.entries).toEqual(frozenAtPublish[index]!)
    }
  })

  it('rebuilds from the latest values when recovery finds its cursor behind retention', async () => {
    const { kv, bucket, manager, stream, runtime, streamConsumers } = await kvFixture()
    const codec = natsCodecs.text
    await kv.put('a', 'a1')
    await kv.put('b', 'b1')

    const snapshots: KvSessionSnapshot<string>[] = []
    const frozenAtPublish: Array<Map<string, string>> = []
    const lease = createKvSessionSource(runtime, { bucket, codec, recovery: { delayMs: 200 } })(
      async (snapshot) => {
        snapshots.push(snapshot)
        frozenAtPublish.push(new Map(snapshot.entries))
      }
    )
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await lease.ready
    expect(snapshots.at(-1)?.cursor?.sequence).toBe(2)

    for (const name of await streamConsumers()) await manager.consumers.delete(stream, name)
    await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('reconnecting')
    // With history 1, these writes drop sequences 1..6, so the cursor (2) is behind first_seq 7.
    for (let revision = 2; revision <= 4; revision += 1) {
      await kv.put('a', `a${revision}`)
      await kv.put('b', `b${revision}`)
    }
    expect((await manager.streams.info(stream)).state.first_seq).toBe(7)

    await expect
      .poll(() => snapshots.at(-1) && Object.fromEntries(snapshots.at(-1)!.entries), {
        timeout: 5_000,
      })
      .toEqual({ a: 'a4', b: 'b4' })
    expect(snapshots.at(-1)).toMatchObject({ phase: 'live', cursor: { sequence: 8 } })
    expect(lease.inspect()).toMatchObject({ phase: 'live' })
    expect(lease.inspect().restarts).toBeGreaterThanOrEqual(2)
    for (let index = 0; index < snapshots.length; index += 1) {
      expect(snapshots[index]!.entries).toEqual(frozenAtPublish[index]!)
    }

    await kv.delete('a')
    await expect
      .poll(() => Object.fromEntries(snapshots.at(-1)!.entries))
      .toEqual({ b: 'b4' })
  })

  it('rebuilds after a retention gap even when the gap lands on the last recovery attempt', async () => {
    const { kv, bucket, manager, stream, runtime, streamConsumers } = await kvFixture()
    const codec = natsCodecs.text
    await kv.put('a', 'a1')
    await kv.put('b', 'b1')

    const snapshots: KvSessionSnapshot<string>[] = []
    const lease = createKvSessionSource(runtime, {
      bucket,
      codec,
      recovery: { maxAttempts: 2, delayMs: 500 },
    })(async (snapshot) => {
      snapshots.push(snapshot)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await lease.ready

    // Losing the consumer uses the first retry. While it waits, retention drops the cursor.
    for (const name of await streamConsumers()) await manager.consumers.delete(stream, name)
    await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('reconnecting')
    for (let revision = 2; revision <= 4; revision += 1) {
      await kv.put('a', `a${revision}`)
      await kv.put('b', `b${revision}`)
    }

    await expect
      .poll(() => snapshots.at(-1) && Object.fromEntries(snapshots.at(-1)!.entries), {
        timeout: 5_000,
      })
      .toEqual({ a: 'a4', b: 'b4' })
    expect(snapshots.at(-1)?.phase).toBe('live')
    expect(lease.inspect().phase).toBe('live')
  })

  it('does not publish live when the session closes while catch-up waits to publish', async () => {
    const { kv, bucket, runtime } = await kvFixture()
    await kv.put('a', '1')

    const replaying = gate()
    const phases: string[] = []
    const lease = createKvSessionSource(runtime, { bucket, codec: natsCodecs.text })(
      async (snapshot) => {
        phases.push(snapshot.phase)
        if (snapshot.phase === 'replaying') await replaying.opened
      }
    )
    cleanups.unshift(() => lease.close().catch(() => undefined))

    // Replay has caught up, but the replaying snapshot is still being accepted.
    await expect.poll(() => lease.inspect().phase).toBe('live')
    await lease.close()
    replaying.open()
    await lease.caughtUp.catch(() => undefined)
    await macrotask()

    expect(phases).toEqual(['replaying'])
  })

  it('does not publish live when catch-up finishes waiting while a close is in flight', async () => {
    const { kv, bucket, runtime, stream } = await kvFixture()
    await kv.put('a', '1')

    const replaying = gate()
    const phases: string[] = []
    const lease = createKvSessionSource(runtime, { bucket, codec: natsCodecs.text })(
      async (snapshot) => {
        phases.push(snapshot.phase)
        if (snapshot.phase === 'replaying') await replaying.opened
      }
    )
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await expect.poll(() => lease.inspect().phase).toBe('live')

    // The close waits on its consumer delete while the replaying snapshot is accepted.
    const deletes = await holdConsumerDeletes(runtime, stream)
    const closing = lease.close()
    await deletes.started
    replaying.open()
    await macrotask()
    deletes.release()
    await closing

    expect(phases).toEqual(['replaying'])
  })

  it('does not publish live when a decode failure lands while catch-up waits to publish', async () => {
    const { kv, bucket, runtime, stream } = await kvFixture()
    const codec = natsCodecs.json<string>()
    await kv.put('a', codec.encode('a1'))

    const replaying = gate()
    const phases: string[] = []
    const lease = createKvSessionSource(runtime, { bucket, codec })(async (snapshot) => {
      phases.push(snapshot.phase)
      if (snapshot.phase === 'replaying') await replaying.opened
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await expect.poll(() => lease.inspect().phase).toBe('live')

    // The failed attempt waits on its consumer delete while the replaying snapshot is accepted.
    const deletes = await holdConsumerDeletes(runtime, stream)
    await kv.put('a', 'not json')
    await deletes.started
    replaying.open()
    await macrotask()
    deletes.release()
    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamDecodeError)
    await macrotask()

    expect(phases).not.toContain('live')
  })

  it('publishes reconnecting when the session loses its consumer while catch-up waits to publish', async () => {
    const { kv, bucket, manager, runtime, stream, streamConsumers } = await kvFixture()
    await kv.put('a', '1')

    const replaying = gate()
    const phases: string[] = []
    const lease = createKvSessionSource(runtime, {
      bucket,
      codec: natsCodecs.text,
      recovery: { delayMs: 60_000 },
    })(async (snapshot) => {
      phases.push(snapshot.phase)
      if (snapshot.phase === 'replaying') await replaying.opened
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await expect.poll(() => lease.inspect().phase).toBe('live')

    for (const name of await streamConsumers()) await manager.consumers.delete(stream, name)
    await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('reconnecting')
    replaying.open()
    await lease.caughtUp

    await expect.poll(() => phases).toEqual(['replaying', 'reconnecting'])
  })

  it('does not publish a queued live snapshot after a close lands behind a slow reconnecting snapshot', async () => {
    const { kv, bucket, manager, runtime, stream, streamConsumers } = await kvFixture()
    await kv.put('a', '1')

    const reconnecting = gate()
    const phases: string[] = []
    const lease = createKvSessionSource(runtime, {
      bucket,
      codec: natsCodecs.text,
      recovery: { delayMs: 0 },
    })(async (snapshot) => {
      phases.push(snapshot.phase)
      if (snapshot.phase === 'reconnecting') await reconnecting.opened
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await expect.poll(() => phases).toEqual(['replaying', 'live'])

    // The reconnect lands while the reconnecting snapshot is still being accepted.
    for (const name of await streamConsumers()) await manager.consumers.delete(stream, name)
    await expect.poll(() => phases, { timeout: 5_000 }).toEqual(['replaying', 'live', 'reconnecting'])
    await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('live')
    const closing = lease.close()
    reconnecting.open()
    await closing
    await macrotask()

    expect(phases).toEqual(['replaying', 'live', 'reconnecting'])
  })

  it('reports a terminal decode failure without passing through reconnecting', async () => {
    const { kv, bucket, runtime, stream } = await kvFixture()
    const codec = natsCodecs.json<string>()
    await kv.put('a', codec.encode('a1'))

    const phases: string[] = []
    const lease = createKvSessionSource(runtime, { bucket, codec })(async (snapshot) => {
      phases.push(snapshot.phase)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await expect.poll(() => phases).toEqual(['replaying', 'live'])

    // The failed attempt waits on its consumer delete before the lease settles as failed.
    const deletes = await holdConsumerDeletes(runtime, stream)
    await kv.put('a', 'not json')
    await deletes.started
    expect(lease.inspect().phase).not.toBe('reconnecting')
    deletes.release()
    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamDecodeError)
    await macrotask()

    expect(phases).toEqual(['replaying', 'live'])
  })

  it('does not publish live when a rebuilt session fails while catch-up waits to publish', async () => {
    const { kv, bucket, manager, stream, runtime, streamConsumers } = await kvFixture()
    const codec = natsCodecs.json<string>()
    await kv.put('a', codec.encode('a1'))
    await kv.put('b', codec.encode('b1'))

    const reconnecting = gate()
    let holdReconnecting = false
    const phases: string[] = []
    const lease = createKvSessionSource(runtime, { bucket, codec, recovery: { delayMs: 500 } })(
      async (snapshot) => {
        phases.push(snapshot.phase)
        if (holdReconnecting && snapshot.phase === 'reconnecting') await reconnecting.opened
      }
    )
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await lease.ready

    // The reconnecting snapshot stays unaccepted, so the rebuilt attempt's catch-up waits on it.
    holdReconnecting = true
    for (const name of await streamConsumers()) await manager.consumers.delete(stream, name)
    await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('reconnecting')
    for (let revision = 2; revision <= 4; revision += 1) {
      await kv.put('a', codec.encode(`a${revision}`))
      await kv.put('b', codec.encode(`b${revision}`))
    }
    await expect.poll(() => lease.inspect().restarts, { timeout: 5_000 }).toBe(2)
    await expect.poll(() => lease.inspect().phase, { timeout: 5_000 }).toBe('live')

    // A malformed value then fails the rebuilt attempt terminally.
    await kv.put('a', 'not json')
    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamDecodeError)
    reconnecting.open()
    await lease.caughtUp.catch(() => undefined)
    await macrotask()

    expect(phases).toEqual(['replaying', 'live', 'reconnecting'])
  })

  it('replays last-per-subject again when an attempt fails before any batch commits', async () => {
    const { kv, bucket } = await kvFixture({ history: 5 })
    for (let revision = 1; revision <= 3; revision += 1) {
      for (const key of ['x', 'y', 'z']) await kv.put(key, `${key}${revision}`)
    }

    // The first ordered consumer creation fails, so the first attempt commits nothing.
    const connection = await connectToTestNats()
    const request = connection.request
    let failedCreates = 0
    connection.request = async function (subject, ...rest) {
      if (subject.startsWith(`$JS.API.CONSUMER.CREATE.KV_${bucket}`) && failedCreates === 0) {
        failedCreates += 1
        throw new Error('consumer create failed')
      }
      return request.call(connection, subject, ...rest)
    }
    const runtime = createNatsRuntime({ connect: async () => connection })
    cleanups.unshift(() => runtime.close().catch(() => undefined))

    const lease = createKvSessionSource(runtime, {
      bucket,
      codec: natsCodecs.text,
      recovery: { delayMs: 10 },
    })(async () => undefined)
    cleanups.unshift(() => lease.close().catch(() => undefined))
    const { delivered } = await lease.caughtUp

    expect(failedCreates).toBe(1)
    expect(lease.inspect().restarts).toBe(1)
    // Three keys, not nine revisions.
    expect(delivered).toBe(3)
  })

  it('removes keys on per-key TTL expiry (Nats-Marker-Reason: MaxAge) without decoding markers', async () => {
    const { kv, bucket, runtime } = await kvFixture({ markerTTL: 1_000 })
    const codec = natsCodecs.json<{ keep: boolean }>()
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())

    await kv.put('permanent', codec.encode({ keep: true }))
    await kv.create('ephemeral', codec.encode({ keep: false }), '1s')

    const handle = registry.acquire(defineKvSession(runtime, `ttl:${bucket}`, { bucket, codec }))
    await handle.ready

    expect(Object.fromEntries(handle.getSnapshot().value!.entries)).toEqual({
      permanent: { keep: true },
      ephemeral: { keep: false },
    })

    await expect
      .poll(() => Object.fromEntries(handle.getSnapshot().value?.entries ?? new Map()), {
        timeout: 5_000,
      })
      .toEqual({ permanent: { keep: true } })
    expect(handle.getSnapshot().phase).toBe('live')
  })

  it('filters replay and live updates by single and multiple wildcard key patterns', async () => {
    const { kv, bucket, runtime } = await kvFixture()
    const codec = natsCodecs.text
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())

    await kv.put('room1.a', 'r1a')
    await kv.put('room1.nested.b', 'r1nb')
    await kv.put('room2.a', 'r2a')
    await kv.put('room2.nested.b', 'r2nb')
    await kv.put('other.x', 'ox')

    const single = registry.acquire(
      defineKvSession(runtime, `wild-1:${bucket}`, { bucket, keys: 'room1.>', codec })
    )
    const multi = registry.acquire(
      defineKvSession(runtime, `wild-m:${bucket}`, {
        bucket,
        keys: ['room1.*', 'room2.>'],
        codec,
      })
    )
    await Promise.all([single.ready, multi.ready])

    expect(Object.fromEntries(single.getSnapshot().value!.entries)).toEqual({
      'room1.a': 'r1a',
      'room1.nested.b': 'r1nb',
    })
    expect(Object.fromEntries(multi.getSnapshot().value!.entries)).toEqual({
      'room1.a': 'r1a',
      'room2.a': 'r2a',
      'room2.nested.b': 'r2nb',
    })

    await kv.put('other.y', 'oy')
    await kv.put('room1.nested.c', 'r1nc')
    await kv.put('room2.b', 'r2b')

    await expect
      .poll(() => Object.fromEntries(single.getSnapshot().value!.entries))
      .toEqual({
        'room1.a': 'r1a',
        'room1.nested.b': 'r1nb',
        'room1.nested.c': 'r1nc',
      })
    await expect
      .poll(() => Object.fromEntries(multi.getSnapshot().value!.entries))
      .toEqual({
        'room1.a': 'r1a',
        'room2.a': 'r2a',
        'room2.nested.b': 'r2nb',
        'room2.b': 'r2b',
      })
  })

  it('fails immediately with JetStreamKvBucketNotFoundError on a missing bucket', async () => {
    const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
    cleanups.push(() => runtime.close().catch(() => undefined))
    const missingBucket = `missing_${crypto.randomUUID().replaceAll('-', '_')}`
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())

    const handle = registry.acquire(
      defineKvSession(runtime, `missing:${missingBucket}`, {
        bucket: missingBucket,
        codec: natsCodecs.text,
        recovery: { delayMs: 50, maxAttempts: 5 },
      })
    )

    const error = await handle.ready.then(
      () => undefined,
      (reason: unknown) => reason
    )
    expect(error).toBeInstanceOf(JetStreamKvBucketNotFoundError)
    expect(error).toMatchObject({
      name: 'JetStreamKvBucketNotFoundError',
      code: 'kv-bucket-not-found',
      bucket: missingBucket,
    })
    expect(handle.getSnapshot()).toMatchObject({ phase: 'error', error })
    expect(runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
      usedBufferedMessages: 0,
    })
  })

  it('recovers when the ordered consumer is deleted mid-replay and hydrates all keys', async () => {
    const { kv, bucket, manager, stream, runtime, streamConsumers } = await kvFixture()
    const codec = natsCodecs.text
    for (let index = 0; index < 12; index += 1) {
      await kv.put(`k.${index}`, `v.${index}`)
    }

    const { workBudget, paused, resume } = pausingWorkBudget(5)
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())
    const handle = registry.acquire(
      defineKvSession(runtime, `recover:${bucket}`, {
        bucket,
        codec,
        maxBufferedMessages: 1,
        batchPolicy: { maxItems: 4 },
        recovery: { delayMs: 10 },
        workBudget,
      })
    )

    await paused
    for (const name of await streamConsumers()) {
      await manager.consumers.delete(stream, name)
    }
    resume()

    await expect
      .poll(() => handle.getSnapshot().value?.phase, { timeout: 5_000 })
      .toBe('live')

    const snapshot = handle.getSnapshot().value!
    expect(snapshot.restarts).toBeGreaterThanOrEqual(1)
    expect(snapshot.entries.size).toBe(12)
    for (let index = 0; index < 12; index += 1) {
      expect(snapshot.entries.get(`k.${index}`)).toBe(`v.${index}`)
    }

    await handle.release()
    await registry.close()
    expect(await streamConsumers()).toEqual([])
    expect(runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
      usedBufferedMessages: 0,
    })
  })

  it('settles cleanly without hanging when runtime closes mid-replay', async () => {
    const { kv, bucket, runtime, streamConsumers } = await kvFixture()
    const codec = natsCodecs.text
    for (let index = 0; index < 12; index += 1) {
      await kv.put(`k.${index}`, `v.${index}`)
    }

    const { workBudget, paused, resume } = pausingWorkBudget(5)
    const lease = createKvSessionSource(runtime, {
      bucket,
      codec,
      maxBufferedMessages: 1,
      batchPolicy: { maxItems: 4 },
      workBudget,
    })(async () => undefined)

    await paused
    const closing = runtime.close()
    resume()

    await closing
    await expect(lease.caughtUp).rejects.toBeInstanceOf(JetStreamCatchUpCancelledError)
    expect(await streamConsumers()).toEqual([])
    expect(runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
      usedBufferedMessages: 0,
      usedBufferedBytes: 0,
    })
  })

  it('fails terminally with JetStreamDecodeError without retrying when a key payload is malformed', async () => {
    const { kv, bucket, runtime, streamConsumers } = await kvFixture()
    await kv.put('good', natsCodecs.json<{ ok: boolean }>().encode({ ok: true }))
    await kv.put('bad', new TextEncoder().encode('{not-json'))

    const lease = createKvSessionSource(runtime, {
      bucket,
      codec: natsCodecs.json<{ ok: boolean }>(),
      recovery: { delayMs: 10, maxAttempts: 5 },
    })(async () => undefined)
    cleanups.unshift(() => lease.close().catch(() => undefined))

    const error = await lease.closed.then(
      () => undefined,
      (reason: unknown) => reason
    )
    expect(error).toBeInstanceOf(JetStreamDecodeError)
    expect((error as JetStreamDecodeError).cause).toBeInstanceOf(SyntaxError)
    expect(lease.inspect()).toMatchObject({ phase: 'error', restarts: 0, error })
    await expect(lease.caughtUp).rejects.toBe(error)
    expect(await streamConsumers()).toEqual([])
    expect(runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
      usedBufferedMessages: 0,
    })
  })

  it('runs concurrent KV sessions on the same bucket and shares identical definitions', async () => {
    const { kv, bucket, runtime, streamConsumers } = await kvFixture()
    const codec = natsCodecs.text
    const registry = createSessionRegistry()
    cleanups.unshift(() => registry.close())

    const def1 = defineKvSession(runtime, `s1:${bucket}`, { bucket, keys: 'room1.>', codec })
    const def2 = defineKvSession(runtime, `s2:${bucket}`, { bucket, keys: 'room2.>', codec })
    const h1a = registry.acquire(def1)
    const h1b = registry.acquire(def1)
    const h2 = registry.acquire(def2)
    await Promise.all([h1a.ready, h1b.ready, h2.ready])

    expect(await streamConsumers()).toHaveLength(2)

    await kv.put('room1.x', 'one')
    await kv.put('room2.y', 'two')

    await expect.poll(() => Object.fromEntries(h1a.getSnapshot().value!.entries)).toEqual({
      'room1.x': 'one',
    })
    expect(h1b.getSnapshot().value!.entries.get('room1.x')).toBe('one')
    await expect.poll(() => Object.fromEntries(h2.getSnapshot().value!.entries)).toEqual({
      'room2.y': 'two',
    })

    await h1a.release()
    expect(await streamConsumers()).toHaveLength(2)

    await h1b.release()
    await h2.release()
    await registry.close()
    expect(await streamConsumers()).toEqual([])
    expect(runtime.inspect()).toMatchObject({
      activeResources: 0,
      usedJetStreamConsumers: 0,
      usedBufferedMessages: 0,
    })
  })

  describe('option validation, start validation, and contract mismatch', () => {
    const runtime = createNatsRuntime({
      connect: async () => {
        throw new Error('should not connect')
      },
    })

    it.each([
      ['empty bucket', { bucket: '' }],
      ['dotted bucket', { bucket: 'bad.bucket' }],
      ['slashed bucket', { bucket: 'bad/bucket' }],
      ['empty key', { keys: '' }],
      ['empty keys array', { keys: [] }],
      ['double-dot key', { keys: 'a..b' }],
      ['leading-dot key', { keys: '.a' }],
      ['trailing-dot key', { keys: 'a.' }],
      ['non-final > wildcard', { keys: 'a.>.b' }],
      ['embedded * wildcard', { keys: 'a*' }],
      ['embedded > wildcard', { keys: 'a>' }],
      ['invalid key in array', { keys: ['valid.key', 'bad..key'] }],
      ['overlapping keys', { keys: ['room1.*', 'room1.>'] }],
      ['overlapping literal and wildcard keys', { keys: ['room1.a', 'room1.*'] }],
      ['missing codec', { codec: undefined as unknown as NatsPayloadCodec<string> }],
      ['incomplete codec', { codec: { encode: () => new Uint8Array() } as unknown as NatsPayloadCodec<string> }],
      ['zero liveBatchMs', { liveBatchMs: 0 }],
      ['negative liveBatchMs', { liveBatchMs: -1 }],
      ['NaN liveBatchMs', { liveBatchMs: Number.NaN }],
      ['empty scope', { scope: '' }],
    ] as const)('rejects %s synchronously', (_label, patch) => {
      const options = {
        bucket: 'valid_bucket',
        codec: natsCodecs.text,
        ...patch,
      }
      expect(() => createKvSessionSource(runtime, options)).toThrow(TypeError)
      expect(() => defineKvSession(runtime, 'k', options)).toThrow(TypeError)
    })

    it.each([
      ['bucket', { bucket: 'bucket_b' }],
      ['keys', { keys: 'other.>' }],
      ['scope', { scope: 'v2' }],
      ['liveBatchMs', { liveBatchMs: 5 }],
    ] as const)('rejects SessionRegistry contract mismatch when %s differs', async (_label, patch) => {
      const { bucket, runtime: activeRuntime } = await kvFixture()
      const registry = createSessionRegistry()
      cleanups.unshift(() => registry.close())

      const handle = registry.acquire(
        defineKvSession(activeRuntime, 'shared', {
          bucket,
          keys: 'room1.>',
          scope: 'v1',
          liveBatchMs: 16,
          codec: natsCodecs.text,
        })
      )

      expect(() =>
        registry.acquire(
          defineKvSession(activeRuntime, 'shared', {
            bucket,
            keys: 'room1.>',
            scope: 'v1',
            liveBatchMs: 16,
            codec: natsCodecs.text,
            ...patch,
          })
        )
      ).toThrow(SessionContractMismatchError)

      await handle.release()
      await registry.close()
    })
  })
})
