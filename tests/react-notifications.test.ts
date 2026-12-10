/** @vitest-environment jsdom */

import { act, createElement, Profiler, StrictMode, type ReactElement } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { natsCodecs } from '@natsail/core'
import type { JetStreamStateSnapshot } from '@natsail/jetstream'
import {
  useNatsCoreSubscription,
  useNatsCoreSubscriptionReducer,
  useNatsCoreSubscriptionSelector,
  useNatsJetStreamReducer,
  useNatsJetStreamSubscription,
  useNatsSession,
  useNatsSessionRegistry,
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

// The hooks under test only see the session source, so route JetStream through the runtime double.
vi.mock('@natsail/jetstream', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@natsail/jetstream')>()),
  createJetStreamSessionSource:
    (runtime: { subscribe: (options: unknown, accept: unknown) => unknown }, options: unknown) =>
    (accept: unknown) =>
      runtime.subscribe(options, accept),
}))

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
const stream = { stream: 'EVENTS', filter: 'events.>', start: 'all', codec: natsCodecs.text } as const
type HookProbe = (options: NatsSessionOptions, source: ReturnType<typeof subscribeStub<number>>) => unknown
const burstDefinition = (core: ReturnType<typeof subscribeStub<number>>) =>
  defineSession({ key: 'burst', contract: 'burst:v1', source: core.source })

const hooks: Array<[string, HookProbe]> = [
  ['useNatsSession(key, source)', (options, core) => useNatsSession('burst', core.source, options).value],
  ['useNatsSession(definition)', (options, core) => useNatsSession(burstDefinition(core), options).value],
  [
    'useNatsSession(registry, key, source)',
    (options, core) => useNatsSession(useNatsSessionRegistry(), 'burst', core.source, options).value,
  ],
  [
    'useNatsSession(registry, definition)',
    (options, core) => useNatsSession(useNatsSessionRegistry(), burstDefinition(core), options).value,
  ],
  ['useNatsJetStreamSubscription', (options) => useNatsJetStreamSubscription('burst', stream, options).value],
  ['useNatsCoreSubscription', (options) => useNatsCoreSubscription('burst', subject, options).value],
  [
    'useNatsCoreSubscriptionReducer',
    (options) =>
      useNatsCoreSubscriptionReducer('burst', subject, () => 0, (_state, value: number) => value, options)
        .value,
  ],
  [
    'useNatsSessionSelector(key, source)',
    (options, core) => useNatsSessionSelector('burst', core.source, (s) => s.value, undefined, options),
  ],
  [
    'useNatsSessionSelector(registry, key, source)',
    (options, core) =>
      useNatsSessionSelector(useNatsSessionRegistry(), 'burst', core.source, (s) => s.value, undefined, options),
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

  it('cancels a pending frame on unmount and commits nothing afterwards', async () => {
    const frames = manualFrames()
    const consoleError = vi.spyOn(console, 'error')
    const view = await renderHook(hooks[0]![1])
    await act(async () => view.core.deliver(1))
    await act(async () => view.core.deliver(2))
    expect(frames.pending()).toBe(1)

    await view.unmount()
    const commitsAtUnmount = view.counter.commits
    expect(frames.pending()).toBe(0)
    await act(async () => view.core.deliver(3))
    await frames.run()

    expect(frames.pending()).toBe(0)
    expect(view.counter.commits).toBe(commitsAtUnmount)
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
  it('coalesces session values that carry their own phase field', async () => {
    const frames = manualFrames()
    const controlled = controllableSource<{ phase: string; n: number }>()
    let commits = 0

    function OrderProbe() {
      const snapshot = useNatsSession('orders', controlled.source)
      return createElement('output', null, `${snapshot.value?.phase}:${snapshot.value?.n}`)
    }

    const view = await renderInProvider(
      createElement(Profiler, { id: 'orders', onRender: () => (commits += 1) }, createElement(OrderProbe))
    )
    await act(async () => controlled.deliver({ phase: 'pending', n: 0 }))
    const commitsBeforeBurst = commits

    for (let n = 1; n <= 1_000; n += 1) {
      await act(async () => controlled.deliver({ phase: 'pending', n }))
    }
    expect(commits).toBe(commitsBeforeBurst)

    await frames.run()
    expect(commits).toBe(commitsBeforeBurst + 1)
    expect(view.container.textContent).toBe('pending:1000')

    await view.unmount()
    await view.sessions.close()
  })

  it('renders a JetStream reducer state phase change at once with a frame pending', async () => {
    const frames = manualFrames()
    const controlled = controllableSource<JetStreamStateSnapshot<number>>()
    const definition = defineSession({ key: 'conversation', contract: 'conversation:v1', source: controlled.source })
    const state = (phase: JetStreamStateSnapshot<number>['phase'], data: number) => ({
      phase,
      data,
      restarts: 0,
      replay: { delivered: 0, remaining: 0 },
    })

    function ReducerProbe() {
      const snapshot = useNatsJetStreamReducer(definition)
      return createElement('output', null, `${snapshot.value?.phase}:${snapshot.value?.data}`)
    }

    const view = await renderInProvider(createElement(ReducerProbe))
    await act(async () => controlled.deliver(state('live', 1)))
    await act(async () => controlled.deliver(state('live', 2)))
    expect(view.container.textContent).toBe('live:1')

    await act(async () => controlled.deliver(state('reconnecting', 3)))
    expect(view.container.textContent).toBe('reconnecting:3')
    expect(frames.pending()).toBe(0)

    await view.unmount()
    await view.sessions.close()
  })

  it('compares against the current selector after only the selector changes', async () => {
    const controlled = controllableSource<Record<string, number>>()

    function PickProbe({ id }: { id: string }) {
      const value = useNatsSessionSelector('picks', controlled.source, (snapshot) => snapshot.value?.[id], undefined, {
        notifications: 'immediate',
      })
      return createElement('output', null, String(value))
    }

    const view = await renderInProvider(createElement(PickProbe, { id: 'a' }))
    await act(async () => controlled.deliver({ a: 1, b: 2 }))
    expect(view.container.textContent).toBe('1')

    await view.render(createElement(PickProbe, { id: 'b' }))
    expect(view.container.textContent).toBe('2')

    await act(async () => controlled.deliver({ a: 1, b: 1 }))
    expect(view.container.textContent).toBe('1')

    await view.unmount()
    await view.sessions.close()
  })
})
