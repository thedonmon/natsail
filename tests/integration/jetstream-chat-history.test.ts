import { jetstream, jetstreamManager, StorageType, type StreamConfig } from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import {
  createNatsRuntime,
  natsCodecs,
  NatsRuntimeRequestAbortedError,
  type NatsPayloadCodec,
} from '@natsail/core'
import {
  createWindowedJetStreamSessionSource,
  JetStreamDecodeError,
  JetStreamDirectGetError,
  loadEarlierJetStreamMessages,
  type JetStreamMessageWindow,
  type JetStreamStateSnapshot,
  type WindowedJetStreamSessionOptions,
} from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

type WindowSnapshot = JetStreamStateSnapshot<JetStreamMessageWindow<string>>

function deferred() {
  let resolve!: () => void
  const promise = new Promise<void>((done) => (resolve = done))
  return { promise, resolve }
}

const sequencesOf = (messages: Iterable<{ sequence: number }>) =>
  Array.from(messages, (message) => message.sequence)

/** Text codec that rejects the payload `bad`. */
const strictText: NatsPayloadCodec<string> = {
  encode: natsCodecs.text.encode,
  decode: (data) => {
    const text = natsCodecs.text.decode(data)
    if (text === 'bad') throw new SyntaxError('bad payload')
    return text
  },
}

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
    let connects = 0
    const runtime = createNatsRuntime({
      connect: () => {
        connects += 1
        return connectToTestNats()
      },
    })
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
    /** Publishes `count` messages concurrently and returns their sequences in order. */
    const burst = async (count: number, subject = room) => {
      const sequences: number[] = []
      for (let offset = 0; offset < count; offset += 500) {
        const acks = await Promise.all(
          Array.from({ length: Math.min(500, count - offset) }, (_, index) =>
            client.publish(subject, `b${offset + index}`)
          )
        )
        sequences.push(...acks.map((ack) => ack.seq))
      }
      return sequences.sort((a, b) => a - b)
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
    const open = (
      options: Partial<WindowedJetStreamSessionOptions<string>> & { window: number }
    ) => {
      const snapshots: WindowSnapshot[] = []
      const lease = createWindowedJetStreamSessionSource(runtime, {
        stream,
        filter: room,
        codec: natsCodecs.text,
        ...options,
      } as WindowedJetStreamSessionOptions<string>)(async (snapshot) => {
        snapshots.push(snapshot)
      })
      cleanups.unshift(() => lease.close().catch(() => undefined))
      return { lease, snapshots, latest: () => snapshots.at(-1)! }
    }
    /** Counts direct get requests the server receives for the stream. */
    const countDirectGets = async (onRequest?: () => void) => {
      let count = 0
      admin.subscribe(`$JS.API.DIRECT.GET.${stream}`, {
        callback: () => {
          count += 1
          if (count === 1) onRequest?.()
        },
      })
      await admin.flush()
      return () => count
    }
    const consumerCount = async () => (await manager.streams.info(stream)).state.consumer_count
    return {
      ...{ admin, manager, client, stream, room, other, runtime },
      ...{ publish, burst, load, open, countDirectGets, consumerCount },
      connects: () => connects,
    }
  }

  describe('session', () => {
    it('keeps only the newest window messages through replay and a live burst', async () => {
      const { publish, burst, open } = await fixture()
      const replayed = await publish(300)
      const { lease, snapshots, latest } = open({ window: 50, start: 'all' })
      await lease.ready

      const caughtUp = latest().data
      expect(sequencesOf(caughtUp)).toEqual(replayed.slice(-50))
      const caughtUpCopy = sequencesOf(caughtUp)

      const all = [...replayed, ...(await burst(1_000))]
      await expect.poll(() => latest().cursor?.sequence).toBe(all.at(-1))

      for (const snapshot of snapshots) expect(snapshot.data.length).toBeLessThanOrEqual(50)
      expect(sequencesOf(latest().data.toArray())).toEqual(all.slice(-50))
      // Later appends never change a window that was already published.
      expect(sequencesOf(caughtUp)).toEqual(caughtUpCopy)
    })

    it("hydrates only the tail of a long history with start 'tail'", async () => {
      const { burst, open, countDirectGets, client, room } = await fixture()
      const history = await burst(3_000)
      const directGets = await countDirectGets()
      const { lease, latest } = open({ window: 20 })
      await lease.ready

      expect(sequencesOf(latest().data)).toEqual(history.slice(-20))
      // The consumer started after the history, so it replayed nothing.
      expect(latest().replay.delivered).toBe(0)
      expect(directGets()).toBe(1)

      const live = [(await client.publish(room, 'live')).seq]
      await expect.poll(() => latest().cursor?.sequence).toBe(live[0])
      expect(sequencesOf(latest().data)).toEqual([...history.slice(-19), ...live])
    })

    it("loses and repeats nothing published while 'tail' hydrates", async () => {
      const { burst, open, countDirectGets } = await fixture()
      const history = await burst(300)
      let racing: Promise<number[]> | undefined
      await countDirectGets(() => {
        racing = burst(200)
      })
      const { lease, latest } = open({ window: 1_000 })
      await lease.ready
      const raced = await racing!

      await expect.poll(() => latest().cursor?.sequence).toBe(raced.at(-1))
      expect(sequencesOf(latest().data)).toEqual([...history, ...raced])
    })

    it("starts an empty stream with an empty window under 'tail'", async () => {
      const { open, publish } = await fixture()
      const { lease, latest } = open({ window: 5 })
      await lease.ready
      expect(latest()).toMatchObject({ phase: 'live', replay: { delivered: 0 } })
      expect(latest().data.length).toBe(0)

      const published = await publish(3)
      await expect.poll(() => sequencesOf(latest().data)).toEqual(published)
    })

    it('recovers a deleted consumer and rebuilds through the tail after a retention gap', async () => {
      const { burst, open, manager, stream } = await fixture({ max_msgs: 40 })
      const deleteConsumers = async () => {
        for await (const consumer of manager.consumers.list(stream)) {
          await manager.consumers.delete(stream, consumer.name)
        }
      }
      const history = await burst(30)
      const { lease, latest } = open({ window: 10, recovery: { delayMs: 300 } })
      await lease.ready
      expect(sequencesOf(latest().data)).toEqual(history.slice(-10))

      // Recovery resumes after the applied cursor.
      await deleteConsumers()
      await expect.poll(() => latest().restarts, { timeout: 5_000 }).toBe(1)
      const resumed = await burst(5)
      await expect.poll(() => sequencesOf(latest().data)).toEqual([...history, ...resumed].slice(-10))

      // Retention drops messages behind the cursor while recovery waits; the window rebuilds.
      await deleteConsumers()
      const gap = await burst(100)
      await expect
        .poll(() => sequencesOf(latest().data), { timeout: 5_000 })
        .toEqual(gap.slice(-10))
      const after = await burst(2)
      await expect
        .poll(() => sequencesOf(latest().data))
        .toEqual([...gap.slice(-8), ...after])
      expect(latest().phase).toBe('live')
    })

    it("reads the tail again when retention passes its sequence during the scan", async () => {
      const { runtime, burst, open, manager, stream } = await fixture()
      await burst(100)
      // Let the scan read the history, then hold it until retention has moved on.
      const connection = await runtime.connection()
      const requestMany = connection.requestMany
      const scanned = deferred()
      const release = deferred()
      let held = false
      connection.requestMany = async function (subject, ...rest) {
        const replies = await requestMany.call(connection, subject, ...rest)
        if (held || !subject.startsWith('$JS.API.DIRECT.GET.')) return replies
        held = true
        const buffered = []
        for await (const reply of replies) buffered.push(reply)
        scanned.resolve()
        await release.promise
        return Object.assign(
          (async function* () {
            yield* buffered
          })(),
          { stop: () => undefined }
        )
      } as typeof requestMany
      cleanups.unshift(async () => {
        connection.requestMany = requestMany
      })

      const { lease, latest } = open({ window: 500 })
      await scanned.promise
      const published = await burst(50)
      await manager.streams.purge(stream, { seq: published[40]! })
      release.resolve()
      await lease.ready

      // Without the reread, the window would hold the scanned history, then skip to the survivors.
      expect(sequencesOf(latest().data)).toEqual(published.slice(40))
    })

    it("keeps a failed attempt's late tail scan from replacing the window", async () => {
      const { runtime, burst, open, stream } = await fixture()
      const history = await burst(20)
      const connection = await runtime.connection()
      const request = connection.request
      const requestMany = connection.requestMany
      // The consumer's stream read fails once, while its tail scan is still holding.
      let failed = false
      connection.request = async function (subject, ...rest) {
        if (!failed && subject === `$JS.API.STREAM.INFO.${stream}`) {
          failed = true
          throw new Error('network down')
        }
        return request.call(connection, subject, ...rest)
      } as typeof request
      const release = deferred()
      let held = false
      connection.requestMany = async function (subject, ...rest) {
        if (!held && subject.startsWith('$JS.API.DIRECT.GET.')) {
          held = true
          await release.promise
        }
        return requestMany.call(connection, subject, ...rest)
      } as typeof requestMany
      cleanups.unshift(async () => {
        connection.request = request
        connection.requestMany = requestMany
      })

      const { lease, latest } = open({ window: 50, recovery: { delayMs: 200 } })
      await lease.ready
      expect(latest().restarts).toBe(1)
      const live = await burst(5)
      await expect.poll(() => sequencesOf(latest().data)).toEqual([...history, ...live])

      // The first attempt's scan finishes late; it must not replace the window.
      release.resolve()
      await new Promise((resolve) => setTimeout(resolve, 200))
      const next = await burst(1)
      await expect
        .poll(() => sequencesOf(latest().data))
        .toEqual([...history, ...live, ...next])
    })

    it("fails 'tail' on a missing stream once, without recovery", async () => {
      const { runtime } = await fixture()
      const lease = createWindowedJetStreamSessionSource(runtime, {
        stream: 'CHAT_MISSING_STREAM',
        filter: uniqueSubject('missing'),
        codec: natsCodecs.text,
        window: 5,
        recovery: { delayMs: 10, maxAttempts: 3 },
      })(async () => undefined)
      await expect(lease.closed).rejects.toMatchObject({
        name: 'JetStreamDirectGetError',
        code: 'stream-not-found',
      })
      expect(lease.inspect().restarts).toBe(0)
    })

    it.each([
      ['window 0', { window: 0 }, RangeError],
      ['a fractional window', { window: 1.5 }, RangeError],
      ['scanLimit 0', { window: 5, scanLimit: 0 }, RangeError],
      ["'tail' with several filters", { window: 5, filter: ['a.b', 'c.d'] }, TypeError],
      ["'tail' with an empty filter", { window: 5, filter: '' }, TypeError],
      ['a resume store', { window: 5, resume: { key: 'chat', store: {} } }, TypeError],
    ] as const)('rejects %s', async (_name, override, error) => {
      const { runtime, stream, room } = await fixture()
      expect(() =>
        createWindowedJetStreamSessionSource(runtime, {
          stream,
          filter: room,
          codec: natsCodecs.text,
          ...override,
        } as WindowedJetStreamSessionOptions<string>)
      ).toThrow(error)
    })
  })

  describe('loadEarlierJetStreamMessages', () => {
    it('pages back from the window oldest sequence with no gap and no duplicate', async () => {
      const { publish, open, load } = await fixture()
      // Every third message goes to another subject, so the filter is not dense.
      const matching = await publish(400, 3)
      const { lease, latest } = open({ window: 40 })
      await lease.ready
      const window = latest().data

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

    it('reads a range with more matches than one direct get batch', async () => {
      const { burst, load } = await fixture()
      const published = await burst(1_600)
      const newest = await load(published.at(-1)! + 1, 1_500)
      expect(sequencesOf(newest.messages)).toEqual(published.slice(-1_500))
      expect(newest.exhausted).toBe(false)
      const rest = await load(newest.before, 1_500)
      expect(sequencesOf(rest.messages)).toEqual(published.slice(0, 100))
      expect(rest.exhausted).toBe(true)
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

    it('reports an empty stream as exhausted, fresh or purged', async () => {
      const { manager, stream, publish, load } = await fixture()
      expect(await load(100, 10)).toEqual({ messages: [], before: 1, exhausted: true })

      await publish(5)
      await manager.streams.purge(stream)
      expect(await load(100, 10)).toEqual({ messages: [], before: 6, exhausted: true })
    })

    it('stops a sparse scan at scanLimit and continues from the returned cursor', async () => {
      const { manager, stream, load, burst, other } = await fixture()
      await burst(300, other)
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
      it('rejects with NatsRuntimeRequestAbortedError and leaks nothing', async () => {
        const { runtime, stream, other, burst, load, countDirectGets, consumerCount } =
          await fixture()
        await burst(2_000, other)
        const controller = new AbortController()
        // Cancel once the first direct get reaches the server; the sparse scan needs many more.
        await countDirectGets(() => {
          if (cancel === 'signal') controller.abort()
          else void runtime.close()
        })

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
        expect(await consumerCount()).toBe(0)
        if (cancel === 'runtime') {
          await runtime.close()
        } else {
          expect(runtime.inspect().activeResources).toBe(0)
          await expect(load(2_001, 1)).resolves.toMatchObject({ messages: [] })
        }
        expect(runtime.inspect().activeResources).toBe(0)
      })
    })

    it('rejects a pre-aborted signal without connecting', async () => {
      const { runtime, stream, room, connects } = await fixture()
      const controller = new AbortController()
      controller.abort()
      await expect(
        loadEarlierJetStreamMessages(runtime, {
          stream,
          filter: room,
          before: 10,
          limit: 5,
          codec: natsCodecs.text,
          signal: controller.signal,
        })
      ).rejects.toBeInstanceOf(NatsRuntimeRequestAbortedError)
      expect(connects()).toBe(0)
      expect(runtime.inspect().activeResources).toBe(0)
    })

    it.each([
      ['limit 0', { limit: 0 }, RangeError],
      ['negative limit', { limit: -1 }, RangeError],
      ['non-integer before', { before: 10.5 }, RangeError],
      ['before 0', { before: 0 }, RangeError],
      ['scanLimit 0', { scanLimit: 0 }, RangeError],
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
  })

  it('fails a missing stream or one without direct get with JetStreamDirectGetError', async () => {
    const { runtime, manager, room } = await fixture()
    const options = { filter: room, before: 10, limit: 5, codec: natsCodecs.text }
    await expect(
      loadEarlierJetStreamMessages(runtime, { ...options, stream: 'CHAT_MISSING_STREAM' })
    ).rejects.toMatchObject({
      name: 'JetStreamDirectGetError',
      code: 'stream-not-found',
      stream: 'CHAT_MISSING_STREAM',
    })

    const plain = `CHAT_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    await manager.streams.add({ name: plain, subjects: [room + '.plain'], storage: StorageType.Memory })
    cleanups.push(() => manager.streams.delete(plain).then(() => undefined))
    const disabled = loadEarlierJetStreamMessages(runtime, { ...options, stream: plain })
    await expect(disabled).rejects.toBeInstanceOf(JetStreamDirectGetError)
    await expect(disabled).rejects.toMatchObject({ code: 'direct-get-disabled' })

    // A tail session fails at once; recovery does not retry it.
    const lease = createWindowedJetStreamSessionSource(runtime, {
      stream: plain,
      filter: room + '.plain',
      codec: natsCodecs.text,
      window: 5,
      recovery: { delayMs: 10 },
    })(async () => undefined)
    await expect(lease.closed).rejects.toMatchObject({ code: 'direct-get-disabled' })
    expect(lease.inspect().restarts).toBe(0)
  })

  it('fails a payload the codec rejects with JetStreamDecodeError, in a page and in a tail', async () => {
    const { runtime, stream, room, client } = await fixture()
    await client.publish(room, 'ok')
    const bad = (await client.publish(room, 'bad')).seq
    await client.publish(room, 'ok')

    const page = loadEarlierJetStreamMessages(runtime, {
      stream,
      filter: room,
      before: 10,
      limit: 5,
      codec: strictText,
    })
    await expect(page).rejects.toBeInstanceOf(JetStreamDecodeError)
    await expect(page).rejects.toMatchObject({ cursor: { sequence: bad } })

    const lease = createWindowedJetStreamSessionSource(runtime, {
      stream,
      filter: room,
      codec: strictText,
      window: 5,
      recovery: { delayMs: 10 },
    })(async () => undefined)
    await expect(lease.closed).rejects.toBeInstanceOf(JetStreamDecodeError)
    expect(lease.inspect().restarts).toBe(0)
  })
})
