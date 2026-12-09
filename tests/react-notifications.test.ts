/** @vitest-environment jsdom */

import { act, createElement, Profiler, StrictMode, type ReactElement } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { NatsailBatchPolicy } from '@natsail/core'
import type { JetStreamStateSnapshot } from '@natsail/jetstream'
import {
  useNatsCoreSubscription,
  useNatsCoreSubscriptionReducer,
  useNatsCoreSubscriptionSelector,
  useNatsJetStreamReducer,
  useNatsSession,
  useNatsSessionSelector,
  type NatsSessionOptions,
} from '@natsail/react'
import { defineSession } from '@natsail/session'

import {
  controllableSource,
  renderInProvider,
  restartableSource,
  runtimeStub,
  subscribeStub,
} from './fixtures/fakes'

// React commits a synchronous notification and a microtask notification together, so
// render counts cannot show an early flush; count what the adapter hands to React instead.
const notifications = vi.hoisted(() => ({ count: 0 }))
vi.mock('react', async (importOriginal) => {
  const react = await importOriginal<typeof import('react')>()
  return {
    ...react,
    useSyncExternalStore: <Snapshot>(
      subscribe: (listener: () => void) => () => void,
      getSnapshot: () => Snapshot,
      getServerSnapshot?: () => Snapshot
    ) =>
      react.useSyncExternalStore(
        react.useCallback(
          (listener: () => void) =>
            subscribe(() => {
              notifications.count += 1
              listener()
            }),
          [subscribe]
        ),
        getSnapshot,
        getServerSnapshot
      ),
  }
})

const live = (data: number): JetStreamStateSnapshot<number> => ({
  phase: 'live',
  data,
  restarts: 0,
  replay: { delivered: 0, remaining: 0 },
})

it.each<[string, NatsailBatchPolicy<JetStreamStateSnapshot<number>>]>([
  ['maxItems', { maxItems: 3 }],
  ['maxBytes', { maxBytes: 3, sizeOf: () => 1 }],
])('starts microtask %s counting again after each flush', async (bound, batchPolicy) => {
  const controlled = controllableSource<JetStreamStateSnapshot<number>>()
  const definition = defineSession({
    key: `conversation:microtask-${bound}`,
    contract: 'conversation:v1',
    source: controlled.source,
  })

  function MicrotaskProbe() {
    const snapshot = useNatsJetStreamReducer(definition, { notifications: 'microtask', batchPolicy })
    return createElement('output', null, String(snapshot.value?.data))
  }

  const view = await renderInProvider(createElement(MicrotaskProbe))
  await act(async () => controlled.deliver(live(1)))
  const tick = async (...values: number[]) => {
    const before = notifications.count
    await act(async () => {
      for (const value of values) void controlled.deliver(live(value))
    })
    return notifications.count - before
  }

  expect(await tick(2, 3)).toBe(1)
  expect(await tick(4, 5)).toBe(1)
  expect(await tick(6, 7)).toBe(1)
  expect(await tick(8, 9, 10)).toBe(1)
  expect(view.container.textContent).toBe('10')

  await view.unmount()
  await view.sessions.close()
})

afterEach(() => vi.unstubAllGlobals())

/** Animation frames that run only when the test asks. */
function manualFrames() {
  const pending = new Map<number, FrameRequestCallback>()
  let next = 0
  vi.stubGlobal('requestAnimationFrame', (callback: FrameRequestCallback) => {
    pending.set(++next, callback)
    return next
  })
  vi.stubGlobal('cancelAnimationFrame', (frame: number) => pending.delete(frame))
  return {
    pending: () => pending.size,
    run: () =>
      act(async () => {
        const due = [...pending.values()]
        pending.clear()
        for (const callback of due) callback(0)
      }),
  }
}

const subject = { subject: 'events.burst', decode: () => 0 }
type HookProbe = (options: NatsSessionOptions, source: ReturnType<typeof subscribeStub<number>>) => unknown

const hooks: Array<[string, HookProbe]> = [
  ['useNatsSession', (options, core) => useNatsSession('burst', core.source, options).value],
  ['useNatsCoreSubscription', (options) => useNatsCoreSubscription('burst', subject, options).value],
  [
    'useNatsCoreSubscriptionReducer',
    (options) =>
      useNatsCoreSubscriptionReducer('burst', subject, () => 0, (_state, value: number) => value, options)
        .value,
  ],
  [
    'useNatsSessionSelector',
    (options, core) => useNatsSessionSelector('burst', core.source, (s) => s.value, undefined, options),
  ],
  [
    'useNatsCoreSubscriptionSelector',
    (options) =>
      useNatsCoreSubscriptionSelector('burst', subject, (s) => s.value, undefined, options),
  ],
]

/** Renders one hook under a Profiler; `commits` counts React commits of that subtree. */
async function renderHook(
  hook: HookProbe,
  options: NatsSessionOptions = {},
  wrap: (element: ReactElement) => ReactElement = (element) => element
) {
  const core = subscribeStub<number>()
  const counter = { commits: 0 }
  function Probe() {
    return createElement('output', null, String(hook(options, core)))
  }
  const view = await renderInProvider(
    wrap(createElement(Profiler, { id: 'hook', onRender: () => (counter.commits += 1) }, createElement(Probe))),
    { runtime: runtimeStub({ subscribe: core.subscribe }) }
  )
  return { ...view, core, counter }
}

describe('session and Core hook notifications', () => {
  it.each(hooks)('%s coalesces a 1,000-message burst into one commit with the final value by default', async (_name, hook) => {
    const frames = manualFrames()
    const view = await renderHook(hook)
    await act(async () => view.core.deliver(0))
    expect(view.container.textContent).toBe('0')
    const commitsBeforeBurst = view.counter.commits

    for (let value = 1; value <= 1_000; value += 1) {
      await act(async () => view.core.deliver(value))
    }
    expect(view.counter.commits).toBe(commitsBeforeBurst)
    expect(view.container.textContent).toBe('0')

    await frames.run()
    expect(view.counter.commits).toBe(commitsBeforeBurst + 1)
    expect(view.container.textContent).toBe('1000')

    await view.unmount()
    await view.sessions.close()
  })

  it.each(hooks)("%s renders every message with 'immediate'", async (_name, hook) => {
    const frames = manualFrames()
    const view = await renderHook(hook, { notifications: 'immediate' })
    await act(async () => view.core.deliver(0))
    const commitsBeforeBurst = view.counter.commits

    for (let value = 1; value <= 3; value += 1) {
      await act(async () => view.core.deliver(value))
      expect(view.container.textContent).toBe(String(value))
    }
    expect(view.counter.commits).toBe(commitsBeforeBurst + 3)
    expect(frames.pending()).toBe(0)

    await view.unmount()
    await view.sessions.close()
  })

  it('coalesces under StrictMode effect replay', async () => {
    const frames = manualFrames()
    const view = await renderHook(hooks[0]![1], {}, (element) => createElement(StrictMode, null, element))
    await act(async () => view.core.deliver(0))
    const commitsBeforeBurst = view.counter.commits

    for (let value = 1; value <= 10; value += 1) {
      await act(async () => view.core.deliver(value))
    }
    expect(view.counter.commits).toBe(commitsBeforeBurst)

    await frames.run()
    expect(view.counter.commits).toBe(commitsBeforeBurst + 1)
    expect(view.container.textContent).toBe('10')

    await view.unmount()
    await view.sessions.close()
  })

  it.each([
    ['fails', (source: ReturnType<typeof restartableSource<number>>) => source.lease().fail(new Error('source failed')), 'error:2'],
    ['closes', (source: ReturnType<typeof restartableSource<number>>) => source.lease().finish(), 'closed:2'],
    ['restarts', (_source: unknown, view: { sessions: { restart(key: string): Promise<void> } }) => void view.sessions.restart('transition'), 'connecting:2'],
  ] as const)(
    'renders the latest value at once when the session %s with a frame pending',
    async (_case, transition, expected) => {
      const frames = manualFrames()
      const source = restartableSource<number>()
      let commits = 0

      function TransitionProbe() {
        const snapshot = useNatsSession('transition', source.source)
        return createElement('output', null, `${snapshot.phase}:${snapshot.value}`)
      }

      const view = await renderInProvider(
        createElement(Profiler, { id: 'transition', onRender: () => (commits += 1) }, createElement(TransitionProbe))
      )
      await act(async () => source.deliver(1))
      await act(async () => source.deliver(2))
      expect(view.container.textContent).toBe('live:1')

      await act(async () => {
        transition(source, view)
        await Promise.resolve()
      })
      expect(view.container.textContent).toBe(expected)
      const commitsAfterTransition = commits

      await frames.run()
      expect(commits).toBe(commitsAfterTransition)
      expect(view.container.textContent).toBe(expected)

      await view.unmount()
      await view.sessions.close()
    }
  )

  it('hands React nothing after an unmount with a frame pending', async () => {
    const frames = manualFrames()
    const consoleError = vi.spyOn(console, 'error')
    const view = await renderHook(hooks[0]![1])
    await act(async () => view.core.deliver(1))
    await act(async () => view.core.deliver(2))
    expect(frames.pending()).toBe(1)

    await view.unmount()
    const notificationsAtUnmount = notifications.count
    await frames.run()
    await act(async () => view.core.deliver(3))

    expect(notifications.count).toBe(notificationsAtUnmount)
    expect(consoleError).not.toHaveBeenCalled()
    consoleError.mockRestore()
    await view.sessions.close()
  })

  it("does not show the previous key's pending value after a key change", async () => {
    const frames = manualFrames()
    const first = controllableSource<string>()
    const second = controllableSource<string>()

    function KeyedProbe({ sessionKey }: { sessionKey: 'first' | 'second' }) {
      const snapshot = useNatsSession(sessionKey, sessionKey === 'first' ? first.source : second.source)
      return createElement('output', null, `${snapshot.phase}:${snapshot.value ?? ''}`)
    }

    const view = await renderInProvider(createElement(KeyedProbe, { sessionKey: 'first' }))
    await act(async () => first.deliver('old-1'))
    await act(async () => first.deliver('old-2'))
    expect(view.container.textContent).toBe('live:old-1')

    await view.render(createElement(KeyedProbe, { sessionKey: 'second' }))
    expect(view.container.textContent).not.toContain('old')
    await frames.run()
    expect(view.container.textContent).not.toContain('old')

    await act(async () => second.deliver('new-1'))
    expect(view.container.textContent).toBe('live:new-1')

    await view.unmount()
    await view.sessions.close()
  })

  it('keeps rendering when requestAnimationFrame runs its callback synchronously', async () => {
    vi.stubGlobal('requestAnimationFrame', (callback: FrameRequestCallback) => {
      callback(0)
      return 0
    })
    const view = await renderHook(hooks[0]![1])

    for (let value = 1; value <= 4; value += 1) {
      await act(async () => view.core.deliver(value))
      expect(view.container.textContent).toBe(String(value))
    }

    await view.unmount()
    await view.sessions.close()
  })
})
