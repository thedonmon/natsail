/** @vitest-environment jsdom */

import { act, createElement, Fragment } from 'react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import { useNatsSession, type NatsSessionOptions } from '@natsail/react'
import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  defineSession,
  type SessionSource,
} from '@natsail/session'

import { renderInProvider, setPageVisibility } from './fixtures/fakes'

beforeEach(() => vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] }))
afterEach(() => {
  setPageVisibility('visible')
  vi.useRealTimers()
})

/** Every start opens a fresh ready lease; deliveries and failures go to the newest one. */
function leaseSource() {
  let accept!: (value: string) => Promise<void>
  let fail!: (error: unknown) => void
  const counts = { starts: 0, closes: 0 }
  const source: SessionSource<string> = (next) => {
    counts.starts += 1
    accept = next
    let finish!: () => void
    const closed = new Promise<void>((resolve, reject) => {
      finish = resolve
      fail = reject
    })
    return {
      ready: Promise.resolve(),
      closed,
      close: async () => {
        counts.closes += 1
        finish()
      },
    }
  }
  return {
    source,
    counts,
    deliver: (value: string) => act(async () => void (await accept(value))),
    fail: (error: unknown) =>
      act(async () => {
        fail(error)
        await Promise.resolve()
      }),
  }
}

function Probe({
  label,
  source,
  options,
}: {
  label: string
  source: SessionSource<string>
  options?: NatsSessionOptions
}) {
  const snapshot = useNatsSession('chat', source, { notifications: 'immediate', ...options })
  const error = snapshot.error instanceof Error ? snapshot.error.message : ''
  return createElement('output', null, `${label}:${snapshot.phase}:${error || snapshot.value}|`)
}

const advance = (ms: number) => act(async () => void (await vi.advanceTimersByTimeAsync(ms)))
const changeVisibility = (state: DocumentVisibilityState) =>
  act(async () => setPageVisibility(state))

it('keeps the session when the page shows again before the delay ends', async () => {
  const chat = leaseSource()
  const view = await renderInProvider(createElement(Probe, { label: 'a', source: chat.source }), {
    pauseWhenHidden: { afterMs: 100 },
  })
  await chat.deliver('hello')

  for (let toggle = 0; toggle < 5; toggle += 1) {
    await changeVisibility('hidden')
    await advance(90)
    await changeVisibility('visible')
  }
  await advance(1_000)

  expect(chat.counts).toEqual({ starts: 1, closes: 0 })
  expect(view.container.textContent).toBe('a:live:hello|')
  await view.unmount()
})

it('neither leaks nor reacquires a session after unmounting while paused', async () => {
  const chat = leaseSource()
  const view = await renderInProvider(createElement(Probe, { label: 'a', source: chat.source }), {
    pauseWhenHidden: { afterMs: 100 },
  })
  await chat.deliver('hello')
  await changeVisibility('hidden')
  await advance(100)
  expect(chat.counts).toEqual({ starts: 1, closes: 1 })
  expect(view.container.textContent).toBe('a:live:hello|')

  await view.unmount()
  await changeVisibility('visible')
  await advance(1_000)

  expect(chat.counts).toEqual({ starts: 1, closes: 1 })
  expect(view.sessions.inspect().activeSessions).toBe(0)
})

it('keeps the source for a hook that opts out and shows its later value and error on return', async () => {
  const chat = leaseSource()
  const view = await renderInProvider(
    createElement(
      Fragment,
      null,
      createElement(Probe, { label: 'paused', source: chat.source }),
      createElement(Probe, { label: 'pinned', source: chat.source, options: { pauseWhenHidden: false } })
    ),
    { pauseWhenHidden: { afterMs: 100 } }
  )
  await chat.deliver('one')
  await changeVisibility('hidden')
  await advance(100)

  expect(view.sessions.inspect().sessions).toMatchObject([{ key: 'chat', references: 1 }])
  await chat.deliver('two')
  expect(view.container.textContent).toBe('paused:live:one|pinned:live:two|')

  await changeVisibility('visible')
  expect(view.container.textContent).toBe('paused:live:two|pinned:live:two|')

  await changeVisibility('hidden')
  await advance(100)
  await chat.fail(new Error('consumer deleted'))
  expect(view.container.textContent).toBe('paused:live:two|pinned:error:consumer deleted|')

  await changeVisibility('visible')
  expect(view.container.textContent).toBe(
    'paused:error:consumer deleted|pinned:error:consumer deleted|'
  )
  expect(chat.counts.starts).toBe(1)
  await view.unmount()
})

it('lets a hook release sooner than the provider default', async () => {
  const chat = leaseSource()
  const view = await renderInProvider(
    createElement(Probe, { label: 'a', source: chat.source, options: { pauseWhenHidden: { afterMs: 10 } } }),
    { pauseWhenHidden: { afterMs: 1_000 } }
  )
  await changeVisibility('hidden')
  await advance(10)

  expect(chat.counts).toEqual({ starts: 1, closes: 1 })
  await changeVisibility('visible')
  expect(chat.counts).toEqual({ starts: 2, closes: 1 })
  await view.unmount()
})


it('never opens the session when it mounts on a hidden page with no delay', async () => {
  const chat = leaseSource()
  setPageVisibility('hidden')
  const view = await renderInProvider(createElement(Probe, { label: 'a', source: chat.source }), {
    pauseWhenHidden: { afterMs: 0 },
  })
  await advance(0)

  expect(chat.counts.starts).toBe(0)
  await changeVisibility('visible')
  expect(chat.counts.starts).toBe(1)
  await view.unmount()
})

it('releases an unselected panel while paused and resumes it when selected again', async () => {
  const chat = leaseSource()
  const panel = (paused: boolean) =>
    createElement(Probe, { label: 'a', source: chat.source, options: { paused } })
  const view = await renderInProvider(panel(false))
  await chat.deliver('one')

  await view.render(panel(true))
  expect(chat.counts).toEqual({ starts: 1, closes: 1 })
  expect(view.container.textContent).toBe('a:live:one|')

  await view.render(panel(false))
  expect(chat.counts).toEqual({ starts: 2, closes: 1 })
  // The reacquired session has no value yet, so the panel keeps showing the last one.
  expect(view.container.textContent).toBe('a:live:one|')
  await chat.deliver('two')
  expect(view.container.textContent).toBe('a:live:two|')
  await view.unmount()
})

it('keeps the source while another panel on the same key is selected', async () => {
  const chat = leaseSource()
  const view = await renderInProvider(
    createElement(
      Fragment,
      null,
      createElement(Probe, { label: 'sidebar', source: chat.source, options: { paused: true } }),
      createElement(Probe, { label: 'open', source: chat.source })
    )
  )
  await chat.deliver('one')

  expect(view.sessions.inspect().sessions).toMatchObject([{ key: 'chat', references: 1 }])
  expect(view.container.textContent).toBe('sidebar:connecting:undefined|open:live:one|')
  expect(chat.counts).toEqual({ starts: 1, closes: 0 })
  await view.unmount()
})

it('resumes a remounted panel from its kept value, never from an empty state', async () => {
  const leases: Array<{ start: unknown; accept(text: string): Promise<void>; ready(): void }> = []
  let seq = 0
  const chat = defineSession({
    key: 'chat',
    contract: 'chat:v1',
    source: createResumableReducingSessionSource<{ seq: number; text: string }, string[], number>(
      (accept, start) => {
        let ready!: () => void
        const lease = {
          ready: new Promise<void>((resolve) => (ready = resolve)),
          closed: new Promise<void>(() => undefined),
          close: async () => undefined,
        }
        leases.push({ start, accept: (text) => accept({ seq: ++seq, text }), ready })
        return lease
      },
      {
        initial: () => [],
        reduce: (state, message) => [...state, message.text],
        cursor: (message) => message.seq,
        cursorLost: () => false,
      }
    ),
  })
  const shown: string[] = []
  function Panel({ paused }: { paused: boolean }) {
    const snapshot = useNatsSession(chat, { notifications: 'immediate', paused })
    const text = snapshot.value?.data.join(',') ?? ''
    shown.push(text)
    return createElement('output', null, text)
  }
  const lease = () => leases.at(-1)!
  const view = await renderInProvider(createElement(Panel, { paused: false }), {
    sessions: createSessionRegistry({ retain: {} }),
  })
  await act(async () => lease().ready())
  await act(async () => void (await lease().accept('one')))

  // Unmount the panel, so the remounted one can only get the value from the registry's cache.
  await view.render(createElement(Fragment))
  expect(view.sessions.inspect().checkpoints).toMatchObject([{ key: 'chat' }])
  const shownBeforeResume = shown.length

  await view.render(createElement(Panel, { paused: false }))
  expect(lease().start).toEqual({ after: 1 })
  expect(view.container.textContent).toBe('one')
  await act(async () => lease().ready())
  await act(async () => void (await lease().accept('two')))

  expect(view.container.textContent).toBe('one,two')
  expect(shown.slice(shownBeforeResume)).not.toContain('')
  await view.unmount()
})

it('passes a definition’s retain: false to the registry, so nothing is kept on unmount', async () => {
  const leases: Array<{ accept(text: string): Promise<void>; ready(): void }> = []
  let seq = 0
  const chat = defineSession({
    key: 'chat',
    contract: 'chat:v1',
    retain: false,
    source: createResumableReducingSessionSource<{ seq: number; text: string }, string[], number>(
      (accept) => {
        let ready!: () => void
        leases.push({ accept: (text) => accept({ seq: ++seq, text }), ready: () => ready() })
        return {
          ready: new Promise<void>((resolve) => (ready = resolve)),
          closed: new Promise<void>(() => undefined),
          close: async () => undefined,
        }
      },
      {
        initial: () => [],
        reduce: (state, message) => [...state, message.text],
        cursor: (message) => message.seq,
        cursorLost: () => false,
      }
    ),
  })
  function Panel() {
    const snapshot = useNatsSession(chat, { notifications: 'immediate' })
    return createElement('output', null, snapshot.value?.data.join(',') ?? '')
  }
  const view = await renderInProvider(createElement(Panel), {
    sessions: createSessionRegistry({ retain: {} }),
  })
  await act(async () => leases.at(-1)!.ready())
  await act(async () => void (await leases.at(-1)!.accept('one')))
  expect(view.container.textContent).toBe('one')

  await view.render(createElement(Fragment))
  expect(view.sessions.inspect().checkpoints).toEqual([])
  await view.unmount()
})
