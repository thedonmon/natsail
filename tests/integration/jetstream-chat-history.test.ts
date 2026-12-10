import { jetstream, jetstreamManager, StorageType, type StreamConfig } from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs, NatsRuntimeRequestAbortedError } from '@natsail/core'
import {
  createWindowedJetStreamSessionSource,
  loadEarlierJetStreamMessages,
  type JetStreamMessageWindow,
  type JetStreamStateSnapshot,
} from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

const sequencesOf = (messages: Iterable<{ sequence: number }>) =>
  Array.from(messages, (message) => message.sequence)

describe('windowed chat history', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  })

  async function fixture(config: Partial<StreamConfig> = {}) {
    const admin = await connectToTestNats()
    const manager = await jetstreamManager(admin)
    const client = jetstream(admin)
    const stream = `CHAT_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const room = uniqueSubject('chat-room')
    const other = uniqueSubject('chat-other')
    await manager.streams.add({
      name: stream,
      subjects: [room, other],
      storage: StorageType.Memory,
      allow_direct: true,
      ...config,
    })
    const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
    cleanups.push(async () => {
      await runtime.close().catch(() => undefined)
      await manager.streams.delete(stream).catch(() => undefined)
      await admin.drain()
    })
    /** Publishes `count` messages, sending every `otherEvery`th one to the other subject. */
    const publish = async (count: number, otherEvery = 0) => {
      const sequences: number[] = []
      for (let index = 1; index <= count; index += 1) {
        const toOther = otherEvery > 0 && index % otherEvery === 0
        const ack = await client.publish(toOther ? other : room, `m${index}`)
        if (!toOther) sequences.push(ack.seq)
      }
      return sequences
    }
    const load = (before: number, limit: number, extra: { scanLimit?: number } = {}) =>
      loadEarlierJetStreamMessages(runtime, {
        stream,
        filter: room,
        before,
        limit,
        codec: natsCodecs.text,
        ...extra,
      })
    return { admin, manager, client, stream, room, other, runtime, publish, load }
  }

  it('keeps only the newest window messages through replay and a live burst', async () => {
    const { runtime, stream, room, publish, client } = await fixture()
    const replayed = await publish(300)
    const snapshots: JetStreamStateSnapshot<JetStreamMessageWindow<string>>[] = []
    const lease = createWindowedJetStreamSessionSource(runtime, {
      stream,
      filter: room,
      start: 'all',
      window: 50,
      codec: natsCodecs.text,
    })(async (snapshot) => {
      snapshots.push(snapshot)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await lease.ready

    const caughtUp = snapshots.at(-1)!.data
    expect(sequencesOf(caughtUp)).toEqual(replayed.slice(-50))
    const caughtUpCopy = sequencesOf(caughtUp)

    const burst = await Promise.all(
      Array.from({ length: 1_000 }, (_, index) => client.publish(room, `live${index}`))
    )
    const all = [...replayed, ...burst.map((ack) => ack.seq).sort((a, b) => a - b)]
    await expect.poll(() => snapshots.at(-1)!.cursor?.sequence).toBe(all.at(-1))

    for (const snapshot of snapshots) expect(snapshot.data.length).toBeLessThanOrEqual(50)
    const last = snapshots.at(-1)!.data
    expect(sequencesOf(last.toArray())).toEqual(all.slice(-50))
    expect(last.at(-1)?.value).toBe(`live${999}`)
    // Later appends never change a window that was already published.
    expect(sequencesOf(caughtUp)).toEqual(caughtUpCopy)
  })

  it('pages back from the window oldest sequence with no gap and no duplicate', async () => {
    const { runtime, stream, room, publish, load } = await fixture()
    // Every third message goes to another subject, so the filter is not dense.
    const matching = await publish(400, 3)
    const snapshots: JetStreamStateSnapshot<JetStreamMessageWindow<string>>[] = []
    const lease = createWindowedJetStreamSessionSource(runtime, {
      stream,
      filter: room,
      start: 'all',
      window: 40,
      codec: natsCodecs.text,
    })(async (snapshot) => {
      snapshots.push(snapshot)
    })
    cleanups.unshift(() => lease.close().catch(() => undefined))
    await lease.ready
    const window = snapshots.at(-1)!.data

    const merged = sequencesOf(window)
    let before = window.at(0)!.sequence
    let pages = 0
    for (;;) {
      const page = await load(before, 25)
      merged.unshift(...sequencesOf(page.messages))
      pages += 1
      before = page.before
      if (page.exhausted) break
      expect(page.messages).toHaveLength(25)
    }
    expect(merged).toEqual(matching)
    expect(pages).toBe(Math.ceil((matching.length - 40) / 25))
  })

  it('returns what retention and deletes left and reports exhausted at the first retained message', async () => {
    const { manager, stream, publish, load } = await fixture({ max_msgs: 100 })
    const published = await publish(250)
    const retained = published.slice(-100)
    // Remove an interior run, so a page has to scan across the hole.
    const removed = retained.slice(40, 60)
    for (const sequence of removed) await manager.streams.deleteMessage(stream, sequence, false)
    const remaining = retained.filter((sequence) => !removed.includes(sequence))

    const newest = await load(published.at(-1)! + 1, 50)
    expect(sequencesOf(newest.messages)).toEqual(remaining.slice(-50))
    expect(newest.exhausted).toBe(false)

    const rest = await load(newest.before, 50)
    expect(sequencesOf(rest.messages)).toEqual(remaining.slice(0, -50))
    expect(rest.exhausted).toBe(true)

    // A cursor that retention already passed returns nothing.
    const purged = await load(retained[0]!, 10)
    expect(purged).toEqual({ messages: [], before: retained[0], exhausted: true })
  })

  it('stops a sparse scan at scanLimit and continues from the returned cursor', async () => {
    const { manager, stream, load, other, client } = await fixture()
    for (let index = 0; index < 300; index += 1) await client.publish(other, `noise${index}`)
    const lastSeq = (await manager.streams.info(stream)).state.last_seq

    const bounded = await load(lastSeq + 1, 10, { scanLimit: 120 })
    expect(bounded).toEqual({ messages: [], before: lastSeq + 1 - 120, exhausted: false })

    const continued = await load(bounded.before, 10, { scanLimit: 120 })
    expect(continued).toEqual({ messages: [], before: lastSeq + 1 - 240, exhausted: false })

    const finished = await load(continued.before, 10, { scanLimit: 120 })
    expect(finished).toEqual({ messages: [], before: 1, exhausted: true })

    // The default scan limit covers this stream in one call.
    expect(await load(lastSeq + 1, 10)).toEqual({ messages: [], before: 1, exhausted: true })
  })

  it('loads concurrent pages independently', async () => {
    const { runtime, stream, room, other, publish } = await fixture()
    const matching = await publish(300, 2)
    const page = (filter: string, before: number, limit: number) =>
      loadEarlierJetStreamMessages(runtime, {
        stream,
        filter,
        before,
        limit,
        codec: natsCodecs.text,
      })
    const otherSequences = Array.from({ length: 150 }, (_, index) => (index + 1) * 2)
    const [newestRoom, olderRoom, newestOther] = await Promise.all([
      page(room, 301, 30),
      page(room, matching[50]!, 20),
      page(other, 301, 40),
    ])
    expect(sequencesOf(newestRoom.messages)).toEqual(matching.slice(-30))
    expect(sequencesOf(olderRoom.messages)).toEqual(matching.slice(30, 50))
    expect(sequencesOf(newestOther.messages)).toEqual(otherSequences.slice(-40))
    expect(newestOther.messages.at(-1)?.value).toBe('m300')
  })

  describe.each([
    ['aborting the signal', 'signal'],
    ['closing the runtime', 'runtime'],
  ] as const)('%s during a page', (_name, cancel) => {
    it('rejects with NatsRuntimeRequestAbortedError and opens no consumer', async () => {
      const { admin, manager, runtime, stream, other, client, load } = await fixture()
      await Promise.all(
        Array.from({ length: 2_000 }, (_, index) => client.publish(other, `noise${index}`))
      )
      const controller = new AbortController()
      // Cancel once the first direct get reaches the server; the sparse scan needs many more.
      const observed = admin.subscribe(`$JS.API.DIRECT.GET.${stream}`, {
        max: 1,
        callback: () => {
          if (cancel === 'signal') controller.abort()
          else void runtime.close()
        },
      })
      await admin.flush()

      const page = loadEarlierJetStreamMessages(runtime, {
        stream,
        filter: uniqueSubject('never'),
        before: 2_001,
        limit: 1,
        scanLimit: 2_000,
        codec: natsCodecs.text,
        signal: controller.signal,
      })
      await expect(page).rejects.toBeInstanceOf(NatsRuntimeRequestAbortedError)
      await observed.closed
      expect((await manager.streams.info(stream)).state.consumer_count).toBe(0)
      if (cancel === 'runtime') await runtime.close()
      else await expect(load(2_001, 1)).resolves.toMatchObject({ messages: [] })
    })
  })

  it.each([
    ['limit 0', { limit: 0 }, RangeError],
    ['negative limit', { limit: -1 }, RangeError],
    ['non-integer before', { before: 10.5 }, RangeError],
    ['before 0', { before: 0 }, RangeError],
  ] as const)('rejects %s', async (_name, override, error) => {
    const { runtime, stream, room } = await fixture()
    await expect(
      loadEarlierJetStreamMessages(runtime, {
        stream,
        filter: room,
        before: 10,
        limit: 5,
        codec: natsCodecs.text,
        ...override,
      })
    ).rejects.toBeInstanceOf(error)
  })

  it('rejects a missing stream and a stream without direct get', async () => {
    const { runtime, manager, room } = await fixture()
    const options = { filter: room, before: 10, limit: 5, codec: natsCodecs.text }
    await expect(
      loadEarlierJetStreamMessages(runtime, { ...options, stream: 'CHAT_MISSING_STREAM' })
    ).rejects.toMatchObject({ name: 'StreamNotFoundError' })

    const plain = `CHAT_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    await manager.streams.add({
      name: plain,
      subjects: [uniqueSubject('chat-plain')],
      storage: StorageType.Memory,
    })
    cleanups.push(() => manager.streams.delete(plain).then(() => undefined))
    await expect(loadEarlierJetStreamMessages(runtime, { ...options, stream: plain })).rejects.toThrow(
      /does not allow direct get/
    )
  })
})
