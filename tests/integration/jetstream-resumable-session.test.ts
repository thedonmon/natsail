import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'
import {
  defineReducingJetStreamSession,
  type JetStreamStateReducer,
  type JetStreamStateSnapshot,
} from '@natsail/jetstream'
import { createSessionRegistry } from '@natsail/session'

import { connectToTestNats, uniqueSubject } from './helpers.js'

type Chat = JetStreamStateSnapshot<readonly string[]>

describe('resumable reducing JetStream sessions', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  })

  async function fixture(prefix: string, maxMessages?: number) {
    const admin = await connectToTestNats()
    const manager = await jetstreamManager(admin)
    const client = jetstream(admin)
    const stream = `RESUME_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const subject = uniqueSubject(prefix)
    const streamConfig = {
      name: stream,
      subjects: [subject],
      storage: StorageType.Memory,
      ...(maxMessages === undefined ? {} : { max_msgs: maxMessages }),
    }
    await manager.streams.add(streamConfig)
    const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
    const registry = createSessionRegistry({ retain: {} })
    const reduced: number[] = []
    const reducer: JetStreamStateReducer<string, readonly string[]> = {
      scope: 'texts',
      initial: () => [],
      reduce: (state, delivery) => {
        reduced.push(delivery.cursor.sequence)
        return [...state, delivery.value]
      },
    }
    const definition = defineReducingJetStreamSession(
      runtime,
      'chat',
      { stream, filter: subject, start: 'all', codec: natsCodecs.text },
      reducer
    )
    cleanups.push(async () => {
      await registry.close().catch(() => undefined)
      await runtime.close().catch(() => undefined)
      await manager.streams.delete(stream).catch(() => undefined)
      await admin.drain()
    })
    const publish = async (...texts: string[]) => {
      for (const text of texts) await client.publish(subject, text)
    }
    const recreate = async () => {
      await manager.streams.delete(stream)
      await manager.streams.add(streamConfig)
    }
    return { definition, publish, recreate, reduced, registry }
  }

  it('shows the kept state at once and reads only what arrived after its cursor', async () => {
    const { definition, publish, reduced, registry } = await fixture('resume-after-cursor')
    await publish('a', 'b', 'c')
    const first = registry.acquire(definition)
    await first.ready
    await first.release()
    expect(registry.inspect().checkpoints).toHaveLength(1)

    await publish('d', 'e')
    reduced.length = 0
    const second = registry.acquire(definition)
    const shown: Chat[] = []
    second.subscribe(() => {
      const value = second.getSnapshot().value as Chat | undefined
      if (value) shown.push(value)
    })
    // The kept state, marked as replaying, before the new consumer delivers anything.
    expect(second.getSnapshot().value).toMatchObject({
      phase: 'replaying',
      data: ['a', 'b', 'c'],
      cursor: { sequence: 3 },
    })
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({
      phase: 'live',
      data: ['a', 'b', 'c', 'd', 'e'],
      cursor: { sequence: 5 },
    })
    expect(reduced).toEqual([4, 5])
    // Every value shown while resuming builds on the kept state; none starts empty.
    expect(shown.map(({ data }) => data.slice(0, 3))).toEqual(
      shown.map(() => ['a', 'b', 'c'])
    )
    expect(shown.length).toBeGreaterThan(0)

    await publish('f')
    await expect
      .poll(() => (second.getSnapshot().value as Chat).data)
      .toEqual(['a', 'b', 'c', 'd', 'e', 'f'])
  })

  it('rebuilds once from the start when the stream no longer holds the kept cursor', async () => {
    const { definition, publish, reduced, registry } = await fixture('resume-retention-gap', 3)
    await publish('a', 'b')
    const first = registry.acquire(definition)
    await first.ready
    await first.release()

    // The stream keeps three messages, so sequence 3 is gone before the resume.
    await publish('c', 'd', 'e', 'f')
    reduced.length = 0
    const second = registry.acquire(definition)
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({ phase: 'live', data: ['d', 'e', 'f'] })
    expect(reduced).toEqual([4, 5, 6])
  })

  it('rebuilds once from the start when the stream was recreated', async () => {
    const { definition, publish, recreate, registry } = await fixture('resume-recreated')
    await publish('a', 'b')
    const first = registry.acquire(definition)
    await first.ready
    await first.release()

    await recreate()
    await publish('x')
    const second = registry.acquire(definition)
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({
      phase: 'live',
      data: ['x'],
      cursor: { sequence: 1 },
    })
  })

  it('resumes with nothing new after the kept cursor', async () => {
    const { definition, publish, reduced, registry } = await fixture('resume-nothing-new')
    await publish('a', 'b')
    const first = registry.acquire(definition)
    await first.ready
    await first.release()

    reduced.length = 0
    const second = registry.acquire(definition)
    await second.ready
    expect(second.getSnapshot().value).toMatchObject({
      phase: 'live',
      data: ['a', 'b'],
      cursor: { sequence: 2 },
    })
    expect(reduced).toEqual([])
    await publish('c')
    await expect.poll(() => (second.getSnapshot().value as Chat).data).toEqual(['a', 'b', 'c'])
  })

  it('keeps nothing from a session that never applied a delivery', async () => {
    const { definition, registry } = await fixture('resume-empty')
    const first = registry.acquire(definition)
    await first.ready
    await first.release()
    expect(registry.inspect().checkpoints).toEqual([])
  })
})
