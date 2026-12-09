/** @vitest-environment jsdom */

import { act, createElement, Fragment } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it, vi } from 'vitest'

import {
  NatsailBatchItemTooLargeError,
  type NatsailBatchPolicy,
  type NatsailScheduler,
  type NatsRuntime,
} from '@natsail/core'
import {
  useNatsConnection,
  useNatsCoreSubscriptionReducer,
  useNatsCoreSubscriptionSelector,
  useNatsJetStreamReducer,
  useNatsJetStreamReducerSelector,
  useNatsRuntime,
  useNatsRuntimeStatus,
  useNatsSession,
  useNatsSessionSelector,
} from '@natsail/react'
import {
  createSessionRegistry,
  defineSession,
  type SessionRegistry,
  type SessionSource,
} from '@natsail/session'
import type { JetStreamStateSnapshot } from '@natsail/jetstream'

import {
  controllableEvents,
  controllableSource,
  renderInProvider,
  runtimeStub,
  subscribeStub,
} from './fixtures/fakes'

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

function live<T>(data: T): JetStreamStateSnapshot<T> {
  return { phase: 'live', data, restarts: 0, replay: { delivered: 0, remaining: 0 } }
}

function jetStreamDefinition(key: string) {
  const controlled = controllableSource<JetStreamStateSnapshot<number>>()
  const definition = defineSession({ key, contract: 'conversation:v1', source: controlled.source })
  return { controlled, definition }
}

/** Each lease can finish or fail; leases after the first never become ready, so a restart stays connecting. */
function restartableDefinition(key: string) {
  let accept!: (value: JetStreamStateSnapshot<number>) => Promise<void>
  const leases: Array<{ finish(): void; fail(error: unknown): void }> = []
  const source: SessionSource<JetStreamStateSnapshot<number>> = (next) => {
    accept = next
    let finish!: () => void
    let fail!: (error: unknown) => void
    const closed = new Promise<void>((resolve, reject) => {
      finish = resolve
      fail = reject
    })
    leases.push({ finish, fail })
    return {
      ready: leases.length === 1 ? Promise.resolve() : new Promise<void>(() => undefined),
      closed,
      close: async () => finish(),
    }
  }
  return {
    definition: defineSession({ key, contract: 'conversation:v1', source }),
    deliver: (value: JetStreamStateSnapshot<number>) => accept(value),
    lease: () => leases.at(-1)!,
  }
}

const tenBytesPerItem: NatsailBatchPolicy<JetStreamStateSnapshot<number>> = {
  maxBytes: 15,
  sizeOf: (state) => state.data * 10,
}

function Probe<T>({
  label,
  registry,
  source,
}: {
  label: string
  registry: SessionRegistry
  source: SessionSource<T>
}) {
  const snapshot = useNatsSession(registry, 'conversation:react', source)
  return createElement('output', null, `${label}:${snapshot.phase}:${String(snapshot.value ?? '')}`)
}

describe('React session adapter', () => {
  it('shares a session across hooks and releases it after the final unmount', async () => {
    const registry = createSessionRegistry({ idleCloseMs: 10 })
    const controlled = controllableSource<string>()
    const probe = (label: string) =>
      createElement(Probe<string>, { key: label, label, registry, source: controlled.source })
    const view = await renderInProvider(createElement(Fragment, null, probe('first'), probe('second')))

    await act(async () => controlled.deliver('hello'))
    expect(view.container.textContent).toBe('first:live:hellosecond:live:hello')

    await view.render(probe('first'))
    expect(controlled.close).not.toHaveBeenCalled()

    await view.unmount()
    await new Promise((resolve) => setTimeout(resolve, 15))
    expect(controlled.close).toHaveBeenCalledOnce()
  })

  it('keeps the previous selection when a custom isEqual reports no change', async () => {
    const controlled = controllableSource<string>()
    const selections: Array<{ text: string }> = []
    let renders = 0

    function SelectorProbe() {
      renders += 1
      const selected = useNatsSessionSelector(
        'selector-session',
        controlled.source,
        (snapshot) => ({ text: snapshot.value ?? '' }),
        (previous, next) => previous.text.length === next.text.length
      )
      selections.push(selected)
      return createElement('output', null, selected.text)
    }

    const view = await renderInProvider(createElement(SelectorProbe))
    await act(async () => controlled.deliver('abc'))
    const rendersAfterFirstValue = renders
    const firstSelection = selections.at(-1)
    expect(view.container.textContent).toBe('abc')

    await act(async () => controlled.deliver('xyz'))
    expect(renders).toBe(rendersAfterFirstValue)

    await view.render(createElement(SelectorProbe))
    expect(renders).toBe(rendersAfterFirstValue + 1)
    expect(selections.at(-1)).toBe(firstSelection)
    expect(view.container.textContent).toBe('abc')

    await view.unmount()
  })

  it('exposes runtime connection state without duplicating connection ownership', async () => {
    const events = controllableEvents()

    function StatusProbe() {
      return createElement('output', null, useNatsRuntimeStatus().state)
    }

    const view = await renderInProvider(createElement(StatusProbe), {
      runtime: runtimeStub({ events: events.iterable }),
    })
    expect(view.container.textContent).toBe('idle')

    await act(async () => {
      events.push({ type: 'status', state: 'reconnecting', at: 1 })
      await Promise.resolve()
    })
    expect(view.container.textContent).toBe('reconnecting')

    await view.unmount()
    await vi.waitFor(() => expect(events.activeIterators()).toBe(0))
  })

  it('resolves the runtime-owned connection without application effects', async () => {
    const connection = { getServer: () => 'nats://test' }
    const connect = vi.fn().mockResolvedValue(connection)

    function ConnectionProbe() {
      const snapshot = useNatsConnection()
      return createElement(
        'output',
        null,
        `${snapshot.status.state}:${snapshot.connection?.getServer() ?? 'none'}`
      )
    }

    const view = await renderInProvider(createElement(ConnectionProbe), {
      runtime: runtimeStub({ connection: connect } as Partial<NatsRuntime>),
    })

    expect(view.container.textContent).toBe('idle:nats://test')
    expect(connect).toHaveBeenCalledOnce()
    await view.unmount()
  })

  it('opens a shared Core NATS subscription without application source glue', async () => {
    const core = subscribeStub<string>()

    function CoreProbe() {
      const value = useNatsCoreSubscriptionSelector(
        'orders',
        { subject: 'events.orders', decode: () => 'decoded' },
        (snapshot) => snapshot.value
      )
      return createElement('output', null, value ?? '')
    }

    const view = await renderInProvider(createElement(CoreProbe), {
      runtime: runtimeStub({ subscribe: core.subscribe }),
    })
    expect(core.subscribe).toHaveBeenCalledOnce()
    expect(vi.mocked(core.subscribe).mock.calls[0]?.[0]).toMatchObject({
      subject: 'events.orders',
    })

    await act(async () => core.deliver('created'))
    expect(view.container.textContent).toBe('created')

    await view.unmount()
    expect(core.close).toHaveBeenCalledOnce()
  })

  it('reduces every Core NATS delivery before React renders the collection', async () => {
    const core = subscribeStub<string>()

    function ReducedProbe() {
      const snapshot = useNatsCoreSubscriptionReducer(
        'events:reduced',
        { subject: 'events.reduced', decode: () => 'decoded' },
        () => [] as string[],
        (values, value) => [...values, value]
      )
      return createElement('output', null, snapshot.value?.join(',') ?? '')
    }

    const view = await renderInProvider(createElement(ReducedProbe), {
      runtime: runtimeStub({ subscribe: core.subscribe }),
    })

    await act(async () => {
      await Promise.all([core.deliver('one'), core.deliver('two'), core.deliver('three')])
    })
    expect(view.container.textContent).toBe('one,two,three')
    expect(core.subscribe).toHaveBeenCalledOnce()

    await view.unmount()
    await view.sessions.close()
  })

  it('renders the first live state at once and coalesces later live states to one frame', async () => {
    vi.useFakeTimers()
    const { controlled, definition } = jetStreamDefinition('conversation:coalesced')
    let renders = 0

    function ReducedJetStreamProbe() {
      renders += 1
      return createElement('output', null, String(useNatsJetStreamReducer(definition).value?.data))
    }

    const view = await renderInProvider(createElement(ReducedJetStreamProbe))
    await act(async () => controlled.deliver(live(1)))
    const rendersAfterFirstLive = renders
    expect(view.container.textContent).toBe('1')

    await act(async () => {
      await controlled.deliver(live(2))
      await controlled.deliver(live(3))
    })
    expect(renders).toBe(rendersAfterFirstLive)

    await act(async () => vi.advanceTimersByTimeAsync(16))
    expect(view.container.textContent).toBe('3')
    expect(renders).toBe(rendersAfterFirstLive + 1)

    await view.unmount()
    await view.sessions.close()
  })

  describe.each([
    ['requestAnimationFrame', true],
    ['the 16ms timer fallback', false],
  ] as const)('batch bounds per frame with %s', (_mode, animationFrame) => {
    it.each([
      ['maxItems', { maxItems: 3 }],
      ['maxBytes', { maxBytes: 3, sizeOf: () => 1 }],
    ] as const)('starts %s counting again after each frame', async (_bound, batchPolicy) => {
      vi.useFakeTimers()
      vi.stubGlobal(
        'requestAnimationFrame',
        animationFrame ? (task: () => void) => setTimeout(task, 16) : undefined
      )
      vi.stubGlobal('cancelAnimationFrame', (timer: number) => clearTimeout(timer))
      const { controlled, definition } = jetStreamDefinition(`conversation:frame-${_bound}`)
      const policy = batchPolicy as NatsailBatchPolicy<JetStreamStateSnapshot<number>>
      let renders = 0

      function FrameProbe() {
        renders += 1
        const snapshot = useNatsJetStreamReducer(definition, { batchPolicy: policy })
        return createElement('output', null, String(snapshot.value?.data))
      }

      const view = await renderInProvider(createElement(FrameProbe))
      await act(async () => controlled.deliver(live(1)))
      await act(async () => {
        await controlled.deliver(live(2))
        await controlled.deliver(live(3))
      })
      await act(async () => vi.advanceTimersByTimeAsync(16))
      expect(view.container.textContent).toBe('3')
      const rendersAfterFirstFrame = renders

      await act(async () => {
        await controlled.deliver(live(4))
        await controlled.deliver(live(5))
      })
      expect(renders).toBe(rendersAfterFirstFrame)
      expect(view.container.textContent).toBe('3')

      await act(async () => vi.advanceTimersByTimeAsync(16))
      expect(renders).toBe(rendersAfterFirstFrame + 1)
      expect(view.container.textContent).toBe('5')

      await act(async () => {
        await controlled.deliver(live(6))
        await controlled.deliver(live(7))
        await controlled.deliver(live(8))
      })
      expect(renders).toBe(rendersAfterFirstFrame + 2)
      expect(view.container.textContent).toBe('8')

      await view.unmount()
      await view.sessions.close()
    })
  })

  it('renders a byte bound before a live state would overflow it', async () => {
    vi.useFakeTimers()
    const { controlled, definition } = jetStreamDefinition('conversation:react-byte-policy')
    let renders = 0

    function Probe() {
      renders += 1
      const snapshot = useNatsJetStreamReducer(definition, {
        batchPolicy: { maxBytes: 3, sizeOf: () => 2 },
      })
      return createElement('output', null, String(snapshot.value?.data))
    }

    const view = await renderInProvider(createElement(Probe))
    await act(async () => controlled.deliver(live(1)))
    const rendersAfterFirstLive = renders

    await act(async () => controlled.deliver(live(2)))
    expect(renders).toBe(rendersAfterFirstLive)
    await act(async () => controlled.deliver(live(3)))
    expect(renders).toBe(rendersAfterFirstLive + 1)
    expect(view.container.textContent).toBe('3')

    await act(async () => vi.advanceTimersByTimeAsync(16))
    expect(renders).toBe(rendersAfterFirstLive + 1)

    await view.unmount()
    await view.sessions.close()
  })

  it.each([
    [
      'an invalid sizeOf result',
      () => Number.NaN,
      (error: unknown) => {
        expect(error).toBeInstanceOf(TypeError)
        expect(error).toMatchObject({ message: expect.stringContaining('finite non-negative') })
      },
    ],
    [
      'an oversized live state',
      (state: JetStreamStateSnapshot<number>) => state.data * 10,
      (error: unknown) => {
        expect(error).toBeInstanceOf(NatsailBatchItemTooLargeError)
        expect(error).toMatchObject({ size: 20, limit: 15 })
      },
    ],
  ])(
    'renders %s as that hook error while other hooks keep the session live',
    async (_case, sizeOf, assertError) => {
      const { controlled, definition } = jetStreamDefinition('conversation:react-policy-failure')
      let failure: unknown

      function FailingProbe() {
        const snapshot = useNatsJetStreamReducer(definition, {
          notifications: 'microtask',
          batchPolicy: { maxBytes: 15, sizeOf },
        })
        if (snapshot.phase === 'error') failure = snapshot.error
        return createElement('output', null, `failing:${snapshot.phase}:${snapshot.value?.data};`)
      }
      function HealthyProbe() {
        const snapshot = useNatsJetStreamReducer(definition, { notifications: 'immediate' })
        return createElement('output', null, `healthy:${snapshot.phase}:${snapshot.value?.data}`)
      }

      const view = await renderInProvider(
        createElement(
          Fragment,
          null,
          createElement(FailingProbe, { key: 'failing' }),
          createElement(HealthyProbe, { key: 'healthy' })
        )
      )
      await act(async () => {
        await expect(controlled.deliver(live(1))).resolves.toBeUndefined()
        await expect(controlled.deliver(live(2))).resolves.toBeUndefined()
        await expect(controlled.deliver(live(3))).resolves.toBeUndefined()
      })

      expect(view.container.textContent).toBe('failing:error:2;healthy:live:3')
      assertError(failure)
      expect(view.sessions.inspect().sessions).toMatchObject([
        { key: definition.key, phase: 'live', valueRevision: 3 },
      ])

      await view.unmount()
      await view.sessions.close()
    }
  )

  it('keeps a policy failure fixed until the session key changes or the hook remounts', async () => {
    const first = jetStreamDefinition('conversation:react-sticky-failure')
    const second = jetStreamDefinition('conversation:react-sticky-failure-next')
    let renders = 0
    let failure: unknown

    function StickyProbe({
      definition,
      batchPolicy,
    }: {
      definition: typeof first.definition
      batchPolicy: NatsailBatchPolicy<JetStreamStateSnapshot<number>>
    }) {
      renders += 1
      const snapshot = useNatsJetStreamReducer(definition, {
        notifications: 'microtask',
        batchPolicy,
      })
      if (snapshot.phase === 'error') failure = snapshot.error
      return createElement('output', null, `${snapshot.phase}:${snapshot.value?.data}`)
    }
    const probe = (
      definition: typeof first.definition,
      batchPolicy = tenBytesPerItem,
      key = 'probe'
    ) => createElement(StickyProbe, { key, definition, batchPolicy })

    const view = await renderInProvider(probe(first.definition), {
      sessions: createSessionRegistry({ idleCloseMs: 1_000 }),
    })
    await act(async () => {
      await first.controlled.deliver(live(1))
      await first.controlled.deliver(live(2))
    })
    expect(view.container.textContent).toBe('error:2')
    const rendersAfterFailure = renders
    const firstFailure = failure
    expect(firstFailure).toMatchObject({ name: 'NatsailBatchItemTooLargeError', size: 20 })

    await act(async () => {
      for (const data of [3, 1, 4]) await first.controlled.deliver(live(data))
    })
    expect(view.container.textContent).toBe('error:2')
    expect(renders).toBe(rendersAfterFailure)
    expect(failure).toBe(firstFailure)

    await view.render(probe(first.definition, { ...tenBytesPerItem }))
    expect(view.container.textContent).toBe('error:2')

    await view.render(probe(first.definition, tenBytesPerItem, 'remounted'))
    expect(view.container.textContent).toBe('live:4')

    await view.render(probe(second.definition, tenBytesPerItem, 'remounted'))
    await act(async () => second.controlled.deliver(live(1)))
    expect(view.container.textContent).toBe('live:1')

    await view.unmount()
    await view.sessions.close()
  })

  it.each([
    ['fails', (source: ReturnType<typeof restartableDefinition>) => source.lease().fail(new Error('source failed')), 'error:2'],
    ['closes', (source: ReturnType<typeof restartableDefinition>) => source.lease().finish(), 'closed:2'],
  ] as const)(
    'renders the session phase at once when the session %s with a coalesced live state pending',
    async (_case, transition, expected) => {
      vi.useFakeTimers()
      const source = restartableDefinition(`conversation:react-transition-${_case}`)

      function TransitionProbe() {
        const snapshot = useNatsJetStreamReducer(source.definition)
        return createElement('output', null, `${snapshot.phase}:${snapshot.value?.data}`)
      }

      const view = await renderInProvider(createElement(TransitionProbe))
      await act(async () => {
        await source.deliver(live(1))
        await source.deliver(live(2))
      })
      expect(view.container.textContent).toBe('live:1')

      await act(async () => {
        transition(source)
        await Promise.resolve()
      })
      expect(view.container.textContent).toBe(expected)

      await view.unmount()
      await view.sessions.close()
    }
  )

  it('renders a restart at once with a coalesced live state pending', async () => {
    vi.useFakeTimers()
    const source = restartableDefinition('conversation:react-transition-restart')

    function TransitionProbe() {
      const snapshot = useNatsJetStreamReducer(source.definition)
      return createElement('output', null, `${snapshot.phase}:${snapshot.value?.data}`)
    }

    const view = await renderInProvider(createElement(TransitionProbe))
    await act(async () => {
      await source.deliver(live(1))
      await source.deliver(live(2))
    })
    await act(async () => {
      void view.sessions.restart(source.definition.key)
      await Promise.resolve()
    })
    expect(view.container.textContent).toBe('connecting:2')

    await view.unmount()
    await view.sessions.close()
  })

  it('closes cleanly after a first live state larger than maxBytes', async () => {
    const source = restartableDefinition('conversation:react-oversized-first-live')

    function ClosingProbe() {
      const snapshot = useNatsJetStreamReducer(source.definition, {
        notifications: 'microtask',
        batchPolicy: tenBytesPerItem,
      })
      return createElement('output', null, `${snapshot.phase}:${snapshot.value?.data}`)
    }

    const view = await renderInProvider(createElement(ClosingProbe))
    await act(async () => source.deliver(live(2)))
    expect(view.container.textContent).toBe('live:2')

    await act(async () => {
      source.lease().finish()
      await Promise.resolve()
    })
    expect(view.container.textContent).toBe('closed:2')

    await view.unmount()
    await view.sessions.close()
  })

  it('keeps scheduling after a custom scheduler runs its task synchronously', async () => {
    const { controlled, definition } = jetStreamDefinition('conversation:react-sync-scheduler')
    const scheduler: NatsailScheduler = {
      now: () => 0,
      schedule: (task) => {
        task()
        return { cancel: () => undefined }
      },
      yield: async () => undefined,
    }
    const batchPolicy = { maxWaitMs: 5 }

    function SyncProbe() {
      const snapshot = useNatsJetStreamReducer(definition, { batchPolicy, scheduler })
      return createElement('output', null, String(snapshot.value?.data))
    }

    const view = await renderInProvider(createElement(SyncProbe))
    for (const data of [1, 2, 3, 4]) {
      await act(async () => controlled.deliver(live(data)))
      expect(view.container.textContent).toBe(String(data))
    }

    await view.unmount()
    await view.sessions.close()
  })

  it('returns the provider runtime and rejects use outside a provider', async () => {
    const runtime = runtimeStub()
    let seen: NatsRuntime | undefined

    function RuntimeProbe() {
      seen = useNatsRuntime()
      return null
    }

    const view = await renderInProvider(createElement(RuntimeProbe), { runtime })
    expect(seen).toBe(runtime)
    await view.unmount()

    const root = createRoot(document.createElement('div'))
    await expect(act(async () => root.render(createElement(RuntimeProbe)))).rejects.toThrow(
      'This hook requires a NatsProvider'
    )
    await act(async () => root.unmount())
  })

  it('coalesces live updates after catch-up even when the selection ignores the session phase', async () => {
    vi.useFakeTimers()
    let accept!: (value: JetStreamStateSnapshot<number>) => Promise<void>
    let markReady!: () => void
    const ready = new Promise<void>((resolve) => {
      markReady = resolve
    })
    const definition = defineSession<JetStreamStateSnapshot<number>>({
      key: 'conversation:react-selector-catch-up',
      contract: 'conversation:v1',
      source: (next) => {
        accept = next
        return { ready, closed: new Promise<void>(() => undefined), close: async () => undefined }
      },
    })
    let renders = 0

    function DataProbe() {
      renders += 1
      const data = useNatsJetStreamReducerSelector(definition, (snapshot) => snapshot.value?.data)
      return createElement('output', null, String(data))
    }

    const view = await renderInProvider(createElement(DataProbe))
    await act(async () => accept(live(1)))
    expect(view.container.textContent).toBe('1')
    await act(async () => {
      markReady()
      await ready
    })
    expect(view.sessions.inspect().sessions[0]?.phase).toBe('live')
    const rendersAfterCatchUp = renders

    await act(async () => {
      await accept(live(2))
      await accept(live(3))
    })
    expect(renders).toBe(rendersAfterCatchUp)
    expect(view.container.textContent).toBe('1')

    await act(async () => vi.advanceTimersByTimeAsync(16))
    expect(renders).toBe(rendersAfterCatchUp + 1)
    expect(view.container.textContent).toBe('3')

    await view.unmount()
    await view.sessions.close()
  })
})
