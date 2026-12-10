import { afterEach, describe, expect, it, vi } from 'vitest'

import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  defineSession,
  type CursorSessionSource,
  type ResumableSessionSource,
  type ResumableReducedState,
  type SessionRegistryEvent,
  type SessionSourceStart,
} from '@natsail/session'

import { controllableSource } from './fixtures/fakes'

type Message = { readonly seq?: number; readonly text: string }
type Chat = ResumableReducedState<string[], number>

class CursorLost extends Error {}

/** Every call opens a lease the test controls; `leases` records how each one started. */
function cursorSource() {
  const leases: Array<{
    start: SessionSourceStart<number>
    deliver(message: Message): Promise<void>
    ready(): void
    fail(error: unknown): void
    close: ReturnType<typeof vi.fn<() => Promise<void>>>
  }> = []
  const source: CursorSessionSource<Message, number> = (accept, start) => {
    let ready!: () => void
    let failReady!: (error: unknown) => void
    let finish!: () => void
    let failClosed!: (error: unknown) => void
    const readyPromise = new Promise<void>((resolve, reject) => {
      ready = resolve
      failReady = reject
    })
    const closed = new Promise<void>((resolve, reject) => {
      finish = resolve
      failClosed = reject
    })
    void readyPromise.catch(() => undefined)
    void closed.catch(() => undefined)
    const close = vi.fn(async () => finish())
    leases.push({
      start,
      deliver: accept,
      ready,
      fail: (error) => {
        failReady(error)
        failClosed(error)
      },
      close,
    })
    return { ready: readyPromise, closed, close }
  }
  return { source, leases, lease: () => leases.at(-1)! }
}

/** A gate the test opens to let one pending step finish. */
function gate() {
  let open!: () => void
  const opened = new Promise<void>((resolve) => {
    open = resolve
  })
  return { opened, open }
}

const appendText = {
  initial: () => [] as string[],
  reduce: (state: string[], message: Message) => [...state, message.text],
  cursor: (message: Message) => message.seq,
  cursorLost: (error: unknown) => error instanceof CursorLost,
}

const flush = () => new Promise<void>((resolve) => setTimeout(resolve, 0))

afterEach(() => {
  vi.useRealTimers()
})

describe('resumable reducing session source', () => {
  it('folds every value received before suspend, publishes it, and returns the matching checkpoint', async () => {
    const chat = cursorSource()
    const published: Chat[] = []
    const reducing = gate()
    const reduced = createResumableReducingSessionSource(chat.source, {
      ...appendText,
      reduce: async (state, message) => {
        await reducing.opened
        return [...state, message.text]
      },
    })
    const lease = reduced(async (value) => void published.push(value))
    chat.lease().ready()
    await lease.ready

    const held = ['a', 'b', 'c'].map((text, index) =>
      chat.lease().deliver({ seq: index + 1, text })
    )
    const suspended = lease.suspend()
    // A delivery after suspend starts is left for the resumed lease.
    await chat.lease().deliver({ seq: 4, text: 'late' })
    reducing.open()
    await Promise.all(held)

    const checkpoint = await suspended
    expect(checkpoint).toEqual({ state: ['a', 'b', 'c'], cursor: 3 })
    // The last value matches the checkpoint and no longer claims to be live.
    expect(published.at(-1)).toEqual({ phase: 'resuming', data: ['a', 'b', 'c'], cursor: 3 })
    expect(chat.lease().close).toHaveBeenCalledOnce()
    await expect(lease.closed).resolves.toBeUndefined()
  })

  it('never writes state or publishes after close, even with a reduce in flight', async () => {
    const chat = cursorSource()
    const published: Chat[] = []
    const reducing = gate()
    const reduced = createResumableReducingSessionSource(chat.source, {
      ...appendText,
      reduce: async (state, message) => {
        await reducing.opened
        return [...state, message.text]
      },
    })
    const lease = reduced(async (value) => void published.push(value))
    chat.lease().ready()
    await lease.ready
    const before = published.length

    const inFlight = chat.lease().deliver({ seq: 1, text: 'a' })
    await lease.close()
    reducing.open()
    await inFlight

    expect(published).toHaveLength(before)
    await expect(lease.suspend()).resolves.toBeUndefined()
  })

  it('keeps the pair of the last published value when a reduce fails or a value has no cursor', async () => {
    const chat = cursorSource()
    const published: Chat[] = []
    const reduced = createResumableReducingSessionSource(chat.source, {
      ...appendText,
      reduce: (state, message) => {
        if (message.text === 'bad') throw new Error('bad message')
        return [...state, message.text]
      },
    })
    const lease = reduced(async (value) => void published.push(value))
    chat.lease().ready()
    await lease.ready

    await chat.lease().deliver({ seq: 1, text: 'a' })
    await expect(chat.lease().deliver({ seq: 2, text: 'bad' })).rejects.toThrow('bad message')
    await chat.lease().deliver({ text: 'no cursor' })

    await expect(lease.suspend()).resolves.toEqual({ state: ['a'], cursor: 1 })
    expect(published.at(-1)).toEqual({ phase: 'resuming', data: ['a'], cursor: 1 })
  })

  it('publishes values folded during replay before suspending so the checkpoint matches them', async () => {
    const chat = cursorSource()
    const published: Chat[] = []
    const reduced = createResumableReducingSessionSource(chat.source, appendText)
    const lease = reduced(async (value) => void published.push(value))

    await chat.lease().deliver({ seq: 1, text: 'a' })
    expect(published).toEqual([{ phase: 'replaying', data: [] }])

    await expect(lease.suspend()).resolves.toEqual({ state: ['a'], cursor: 1 })
    expect(published.at(-1)).toEqual({ phase: 'resuming', data: ['a'], cursor: 1 })
  })

  it('fails the lease instead of hanging ready when a publish rejects', async () => {
    const chat = cursorSource()
    const reduced = createResumableReducingSessionSource(chat.source, appendText)
    const lease = reduced(async (value) => {
      if (value.phase === 'live') throw new Error('subscriber gone')
    })
    chat.lease().ready()

    await expect(lease.ready).rejects.toThrow('subscriber gone')
    await expect(lease.closed).rejects.toThrow('subscriber gone')
    await expect(lease.suspend()).resolves.toBeUndefined()
  })

  it('opens no source when accept throws synchronously', async () => {
    const chat = cursorSource()
    const reduced = createResumableReducingSessionSource(chat.source, appendText)
    const lease = reduced(() => {
      throw new Error('accept threw')
    })

    await expect(lease.ready).rejects.toThrow('accept threw')
    expect(chat.leases).toHaveLength(0)
  })

  it('resumes after the checkpoint from the kept state', async () => {
    const chat = cursorSource()
    const published: Chat[] = []
    const reduced = createResumableReducingSessionSource(chat.source, appendText)
    const lease = reduced(async (value) => void published.push(value), {
      state: ['a', 'b'],
      cursor: 2,
    })
    chat.lease().ready()
    await lease.ready
    await chat.lease().deliver({ seq: 3, text: 'c' })

    expect(chat.leases.map(({ start }) => start)).toEqual([{ after: 2 }])
    expect(published).toEqual([
      { phase: 'resuming', data: ['a', 'b'], cursor: 2 },
      { phase: 'live', data: ['a', 'b'], cursor: 2 },
      { phase: 'live', data: ['a', 'b', 'c'], cursor: 3 },
    ])
  })

  it('rebuilds from the start once when a resumed lease loses its cursor, then fails', async () => {
    const chat = cursorSource()
    const published: Chat[] = []
    const reduced = createResumableReducingSessionSource(chat.source, appendText)
    const lease = reduced(async (value) => void published.push(value), {
      state: ['a', 'b'],
      cursor: 2,
    })

    chat.lease().fail(new CursorLost('gone'))
    await flush()
    expect(chat.leases.map(({ start }) => start)).toEqual([{ after: 2 }, 'start'])
    expect(published.at(-1)).toEqual({ phase: 'replaying', data: [] })

    // The rebuilt state comes from the replay, not from the dropped pair.
    await chat.lease().deliver({ seq: 1, text: 'x' })
    chat.lease().fail(new CursorLost('gone again'))

    await expect(lease.ready).rejects.toThrow('gone again')
    expect(chat.leases).toHaveLength(2)
    await expect(lease.suspend()).resolves.toBeUndefined()
  })

  it('fails the lease instead of hanging when cursorLost throws', async () => {
    const chat = cursorSource()
    const broken = new Error('cursorLost threw')
    const reduced = createResumableReducingSessionSource(chat.source, {
      ...appendText,
      cursorLost: () => {
        throw broken
      },
    })
    const lease = reduced(async () => undefined, { state: ['a'], cursor: 1 })

    chat.lease().fail(new CursorLost('gone'))

    await expect(lease.ready).rejects.toBe(broken)
    await expect(lease.closed).rejects.toBe(broken)
  })
})

const chatDefinition = (source: CursorSessionSource<Message, number>, contract = 'chat:v1') =>
  defineSession({
    key: 'chat',
    contract,
    source: createResumableReducingSessionSource(source, appendText),
  })

async function openLive(
  registry: ReturnType<typeof createSessionRegistry>,
  chat: ReturnType<typeof cursorSource>,
  contract?: string
) {
  const handle = registry.acquire(chatDefinition(chat.source, contract))
  chat.lease().ready()
  await handle.ready
  return handle
}

function recordEvents(registry: ReturnType<typeof createSessionRegistry>) {
  const events: SessionRegistryEvent[] = []
  const iterator = registry.events[Symbol.asyncIterator]()
  void (async () => {
    for (;;) {
      const next = await iterator.next()
      if (next.done) return
      events.push(next.value)
    }
  })()
  return {
    checkpoints: () =>
      events.flatMap((event) =>
        event.type.startsWith('checkpoint-')
          ? [{ type: event.type, ...('reason' in event && event.reason ? { reason: event.reason } : {}) }]
          : []
      ),
  }
}

describe('session registry retain', () => {
  it('shows the kept value at once and resumes after its checkpoint', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    await chat.lease().deliver({ seq: 2, text: 'b' })
    await first.release()
    expect(registry.inspect().checkpoints).toMatchObject([{ key: 'chat', contract: 'chat:v1' }])

    const second = registry.acquire(chatDefinition(chat.source))
    expect(second.getSnapshot()).toMatchObject({
      phase: 'connecting',
      // The kept data shows at once, marked as replaying until the resumed source is ready.
      value: { phase: 'resuming', data: ['a', 'b'], cursor: 2 },
    })
    expect(chat.lease().start).toEqual({ after: 2 })
    expect(registry.inspect().checkpoints).toEqual([])

    chat.lease().ready()
    await second.ready
    await chat.lease().deliver({ seq: 3, text: 'c' })
    expect(second.getSnapshot()).toMatchObject({
      phase: 'live',
      value: { phase: 'live', data: ['a', 'b', 'c'], cursor: 3 },
    })
    await registry.close()
  })

  it('evicts the oldest kept session past maxEntries and any older than maxAgeMs', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const registry = createSessionRegistry({ retain: { maxEntries: 2, maxAgeMs: 1_000 } })
    const events = recordEvents(registry)
    for (const key of ['one', 'two', 'three']) {
      const chat = cursorSource()
      const handle = registry.acquire({ ...chatDefinition(chat.source), key })
      chat.lease().ready()
      await handle.ready
      await chat.lease().deliver({ seq: 1, text: key })
      await handle.release()
      vi.advanceTimersByTime(400)
    }
    expect(registry.inspect().checkpoints.map(({ key }) => key)).toEqual(['two', 'three'])

    vi.advanceTimersByTime(400)
    expect(registry.inspect().checkpoints.map(({ key }) => key)).toEqual(['three'])
    await flush()
    expect(events.checkpoints()).toEqual([
      { type: 'checkpoint-kept' },
      { type: 'checkpoint-kept' },
      { type: 'checkpoint-kept' },
      { type: 'checkpoint-evicted', reason: 'capacity' },
      { type: 'checkpoint-evicted', reason: 'expired' },
    ])

    // An expired entry is not resumed.
    vi.advanceTimersByTime(1_000)
    const chat = cursorSource()
    registry.acquire({ ...chatDefinition(chat.source), key: 'three' })
    expect(chat.lease().start).toBe('start')
    await registry.close()
  })

  it('closes a definition that opts out of retain, and keeps every acquire of its key in agreement', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const definition = defineSession({ ...chatDefinition(chat.source), retain: false })
    const first = registry.acquire(definition)
    chat.lease().ready()
    await first.ready
    await chat.lease().deliver({ seq: 1, text: 'a' })
    expect(() => registry.acquire(chatDefinition(chat.source))).toThrow('retain: false')

    await first.release()
    await flush()
    expect(registry.inspect().checkpoints).toEqual([])
    expect(chat.lease().close).toHaveBeenCalledOnce()
    expect(() => defineSession({ ...definition, retain: true as unknown as false })).toThrow(
      TypeError
    )
  })

  it('discards a kept session acquired with another contract', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const events = recordEvents(registry)
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    await first.release()

    const other = registry.acquire(chatDefinition(chat.source, 'chat:v2'))
    expect(other.getSnapshot()).toMatchObject({
      phase: 'connecting',
      value: { phase: 'replaying', data: [] },
    })
    expect(chat.lease().start).toBe('start')
    await flush()
    expect(events.checkpoints()).toEqual([
      { type: 'checkpoint-kept' },
      { type: 'checkpoint-evicted', reason: 'contract-mismatch' },
    ])
    await registry.close()
  })

  it('keeps nothing from a session whose lease failed, whatever its suspend returns', async () => {
    const registry = createSessionRegistry({ retain: {} })
    let fail!: (error: unknown) => void
    const closed = new Promise<void>((_resolve, reject) => {
      fail = reject
    })
    const starts: unknown[] = []
    const source: ResumableSessionSource<string, number> = (accept, checkpoint) => {
      starts.push(checkpoint)
      void accept('value')
      return { ready: Promise.resolve(), closed, close: async () => undefined, suspend: async () => 1 }
    }
    const first = registry.acquire(defineSession({ key: 'chat', contract: 'v1', source }))
    await first.ready
    fail(new Error('source failed'))
    await flush()
    expect(first.getSnapshot().phase).toBe('error')
    await first.release()

    expect(registry.inspect().checkpoints).toEqual([])
    registry.acquire(defineSession({ key: 'chat', contract: 'v1', source }))
    expect(starts).toEqual([undefined, undefined])
    await registry.close()
  })

  it('opens an acquire made during close after the closing session kept its checkpoint', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    const closing = gate()
    chat.lease().close.mockImplementationOnce(() => closing.opened)

    const released = first.release()
    const second = registry.acquire(chatDefinition(chat.source))
    await flush()
    expect(chat.leases).toHaveLength(1)

    closing.open()
    await released
    await flush()
    expect(chat.leases).toHaveLength(2)
    expect(chat.lease().start).toEqual({ after: 1 })
    expect(second.getSnapshot()).toMatchObject({
      phase: 'connecting',
      value: { data: ['a'], cursor: 1 },
    })
    await registry.close()
  })

  it('never shows a session as live when its source closes before it is ready', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const handle = registry.acquire(chatDefinition(chat.source))
    const phases: string[] = []
    handle.subscribe(() => phases.push(handle.getSnapshot().phase))

    await chat.lease().close()
    await flush()

    expect(phases).not.toContain('live')
    expect(handle.getSnapshot().phase).toBe('closed')
    await registry.close()
  })

  it('keeps nothing from a session whose source already closed', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    await chat.lease().close()
    await flush()
    expect(first.getSnapshot().phase).toBe('closed')

    await first.release()
    expect(registry.inspect().checkpoints).toEqual([])
    registry.acquire(chatDefinition(chat.source))
    expect(chat.lease().start).toBe('start')
    await registry.close()
  })

  it('drops what a closing session kept when the reacquired session restarts first', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    const closing = gate()
    chat.lease().close.mockImplementationOnce(() => closing.opened)

    const released = first.release()
    const second = registry.acquire(chatDefinition(chat.source))
    const restarted = second.restart()
    chat.lease().ready()
    closing.open()
    await released
    await restarted
    await flush()

    // The restart opened fresh, and the closed session's checkpoint is not left behind.
    expect(chat.lease().start).toBe('start')
    expect(registry.inspect().checkpoints).toEqual([])
    await registry.close()
  })

  it('leaves the checkpoint for the next acquire when an acquire made during close is released', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    const closing = gate()
    chat.lease().close.mockImplementationOnce(() => closing.opened)

    const released = first.release()
    // A remount that lets go at once, as React StrictMode does.
    const brief = registry.acquire(chatDefinition(chat.source))
    const briefReleased = brief.release()
    closing.open()
    await released
    await briefReleased
    await flush()
    expect(chat.leases).toHaveLength(1)
    expect(registry.inspect().checkpoints).toHaveLength(1)

    registry.acquire(chatDefinition(chat.source))
    expect(chat.lease().start).toEqual({ after: 1 })
    await registry.close()
  })

  it('peeks the active or kept snapshot for a matching contract without claiming it', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: { maxAgeMs: 1_000 } })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    expect(registry.peek('chat', 'chat:v1')).toBe(first.getSnapshot())
    expect(registry.peek('chat', 'chat:v2')).toBeUndefined()

    await first.release()
    const kept = registry.peek<Chat>('chat', 'chat:v1')
    expect(kept).toMatchObject({ phase: 'connecting', value: { phase: 'resuming', data: ['a'] } })
    // The same object until it changes, and peeking does not claim it.
    expect(registry.peek('chat', 'chat:v1')).toBe(kept)
    expect(registry.inspect().checkpoints).toHaveLength(1)

    vi.advanceTimersByTime(1_000)
    expect(registry.peek('chat', 'chat:v1')).toBeUndefined()
    await registry.close()
  })

  it('clears kept sessions when the registry closes', async () => {
    const chat = cursorSource()
    const registry = createSessionRegistry({ retain: {} })
    const first = await openLive(registry, chat)
    await chat.lease().deliver({ seq: 1, text: 'a' })
    await first.release()
    expect(registry.inspect().checkpoints).toHaveLength(1)

    await registry.close()
    expect(registry.inspect().checkpoints).toEqual([])
  })

  it('opens and closes a plain source exactly as before, even during its close', async () => {
    const plain = controllableSource<string>()
    const definition = defineSession({ key: 'plain', contract: 'v1', source: plain.source })
    const registry = createSessionRegistry({ retain: {} })
    const first = registry.acquire(definition)
    await first.ready
    await plain.deliver('a')
    plain.close.mockImplementationOnce(() => new Promise<void>(() => undefined))
    void first.release()

    const second = registry.acquire(definition)
    expect(plain.close).toHaveBeenCalledOnce()
    expect(second.getSnapshot()).toMatchObject({ phase: 'connecting', valueRevision: 0 })
    expect(plain.starts.mock.calls.map((call) => call.length)).toEqual([1, 1])
    expect(registry.inspect().checkpoints).toEqual([])
  })

  it.each([{ maxEntries: 0 }, { maxEntries: 1.5 }, { maxAgeMs: 0 }, { maxAgeMs: Number.NaN }])(
    'rejects retain options %o',
    (retain) => {
      expect(() => createSessionRegistry({ retain })).toThrow(TypeError)
    }
  )
})
