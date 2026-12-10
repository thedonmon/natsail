import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'
import { defineReducingJetStreamSession } from '@natsail/jetstream'
import {
  createSessionRegistry,
  type SessionLifecycleEvent,
  type SessionRegistryEvent,
} from '@natsail/session'

import { connectToTestNats, uniqueSubject } from './helpers.js'

describe('shared session observers', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  it('keeps a reducing JetStream session live when one observer throws', async () => {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `TEST_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const subject = uniqueSubject('session-listener')
    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const runtime = createNatsRuntime({ connect: async () => runtimeConnection })
    const sessions = createSessionRegistry()
    closeAfterTest.push(async () => {
      await sessions.close()
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })
    await client.publish(subject, 'stored')

    const events = sessions.events[Symbol.asyncIterator]()
    const definition = defineReducingJetStreamSession(
      runtime,
      `integration:listener-failure:${stream}`,
      { stream, filter: subject, start: 'all', codec: natsCodecs.text, batchPolicy: { maxItems: 1 } },
      {
        scope: 'listener-failure:v1',
        initial: () => [] as string[],
        reduce: (messages, delivery) => [...messages, delivery.value],
      }
    )
    const failing = sessions.acquire(definition)
    const healthy = sessions.acquire(definition)
    const failure = new Error('observer render failed')
    failing.subscribe(() => {
      throw failure
    })
    const live: string[][] = []
    let valueRevision = 0
    healthy.subscribe(() => {
      const snapshot = healthy.getSnapshot()
      if (snapshot.valueRevision === valueRevision) return
      valueRevision = snapshot.valueRevision
      if (snapshot.value?.phase === 'live') live.push([...snapshot.value.data])
    })

    await healthy.ready
    await expect.poll(() => healthy.getSnapshot().value?.phase).toBe('live')
    for (const message of ['one', 'two', 'three']) {
      await client.publish(subject, message)
      await expect.poll(() => healthy.getSnapshot().value?.data.at(-1)).toBe(message)
    }

    expect(live).toEqual([
      ['stored'],
      ['stored', 'one'],
      ['stored', 'one', 'two'],
      ['stored', 'one', 'two', 'three'],
    ])
    expect(healthy.getSnapshot()).toMatchObject({ phase: 'live', value: { phase: 'live' } })
    expect(healthy.getSnapshot().error).toBeUndefined()
    expect(sessions.inspect().sessions).toMatchObject([{ phase: 'live', references: 2 }])
    expect((await manager.streams.info(stream)).state.consumer_count).toBe(1)

    await failing.release()
    await healthy.release()
    expect(sessions.inspect().activeSessions).toBe(0)
    await expect.poll(async () => (await manager.streams.info(stream)).state.consumer_count).toBe(0)

    await sessions.close()
    const reported: SessionRegistryEvent[] = []
    for (let next = await events.next(); !next.done; next = await events.next()) {
      reported.push(next.value)
    }
    // A lagging reader still sees one failure for every snapshot the throwing observer saw.
    const failures = reported.filter(
      (event): event is SessionLifecycleEvent => event.type === 'listener-failed'
    )
    expect(failures.map((event) => event.revision)).toEqual(
      Array.from({ length: failures.at(-1)!.revision }, (_, index) => index + 1)
    )
    expect(failures).toEqual(
      failures.map(() => expect.objectContaining({ key: definition.key, error: failure }))
    )
    expect(failures.at(-1)).toMatchObject({ phase: 'closed' })
  })
})
