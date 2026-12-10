import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'
import {
  createReducingJetStreamSessionSource,
  type JetStreamStateReducer,
  type JetStreamStateSnapshot,
} from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  const promise = new Promise<T>((done) => (resolve = done))
  return { promise, resolve }
}

describe('reducing JetStream session catch-up', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  })

  async function fixture(prefix: string) {
    const admin = await connectToTestNats()
    const manager = await jetstreamManager(admin)
    const client = jetstream(admin)
    const stream = `REDUCE_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const subject = uniqueSubject(prefix)
    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
    cleanups.push(async () => {
      await runtime.close().catch(() => undefined)
      await manager.streams.delete(stream).catch(() => undefined)
      await admin.drain()
    })
    const reduced: number[] = []
    const reducer: JetStreamStateReducer<string, readonly number[]> = {
      scope: 'sequences',
      initial: () => [],
      reduce: (state, delivery) => {
        reduced.push(delivery.cursor.sequence)
        return [...state, delivery.cursor.sequence]
      },
    }
    const source = createReducingJetStreamSessionSource(
      runtime,
      { stream, filter: subject, start: 'all', codec: natsCodecs.text },
      reducer
    )
    return { client, reduced, source, subject }
  }

  it('publishes the catch-up snapshot with the cursor of the newest reduced delivery', async () => {
    const { client, reduced, source, subject } = await fixture('reduce-catch-up-cursor')
    for (let sequence = 1; sequence <= 3; sequence += 1) await client.publish(subject, `m${sequence}`)

    // Hold the replaying snapshot so a live delivery is reduced before catch-up publishes.
    const replaying = deferred()
    const releaseReplaying = deferred()
    const snapshots: JetStreamStateSnapshot<readonly number[]>[] = []
    const lease = source(async (snapshot) => {
      snapshots.push(snapshot)
      if (snapshot.phase === 'replaying') {
        replaying.resolve()
        await releaseReplaying.promise
      }
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await replaying.promise
    await expect.poll(() => reduced).toEqual([1, 2, 3])
    await client.publish(subject, 'm4')
    await expect.poll(() => reduced).toEqual([1, 2, 3, 4])
    // The live batch commits its state and cursor once its reducer returns.
    await new Promise((resolve) => setImmediate(resolve))
    releaseReplaying.resolve()
    await lease.ready

    const live = snapshots.find((snapshot) => snapshot.phase === 'live')!
    expect(live.data).toEqual([1, 2, 3, 4])
    expect(live.cursor?.sequence).toBe(4)
  })
})
