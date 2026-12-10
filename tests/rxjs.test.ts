import { describe, expect, it, vi } from 'vitest'
import { Subject, take } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

import {
  NatsailBatchItemTooLargeError,
  type NatsailBatchPolicy,
  type NatsRuntime,
  type NatsRuntimeEvent,
} from '@natsail/core'
import {
  batchWithPolicy,
  observeNatsCoreSubscription,
  observeNatsJetStreamReducer,
  observeNatsJetStreamReplayProgress,
  observeNatsJetStreamState,
  observeNatsRuntimeEvents,
  observeNatsRuntimeStatus,
  observeNatsSessionEvents,
  observeNatsSessionValues,
} from '@natsail/rxjs'
import { createSessionRegistry, defineSession } from '@natsail/session'
import type { JetStreamStateSnapshot } from '@natsail/jetstream'

import {
  controllableEvents,
  controllableSource,
  runtimeStub,
  subscribeStub,
} from './fixtures/fakes'

describe('batchWithPolicy', () => {
  const sizeOf = (value: string) => value.length
  const run = (
    policy: NatsailBatchPolicy<string>,
    source: string,
    expected: string,
    values: Record<string, string>,
    batches: Record<string, string[]>,
    error?: unknown
  ) => {
    const scheduler = new TestScheduler((actual, want) => expect(actual).toEqual(want))
    scheduler.run(({ cold, expectObservable }) => {
      expectObservable(
        cold(source, values, error).pipe(batchWithPolicy(policy, { scheduler }))
      ).toBe(expected, batches, error)
    })
  }

  it.each([
    ['count', { maxItems: 2 }, 'a-b-c---', '--x-----', { x: ['a', 'b'] }],
    ['bytes', { maxBytes: 2, sizeOf }, 'a-b-c---', '--x-----', { x: ['a', 'b'] }],
    [
      'overflow before add',
      { maxBytes: 4, maxWaitMs: 5, sizeOf },
      'A-B------',
      '--x----y-',
      { x: ['aa'], y: ['BBB'] },
    ],
    ['time', { maxWaitMs: 3 }, 'a-b---c----', '---x-----y-', { x: ['a', 'b'], y: ['c'] }],
    [
      'count flush cancels its timer',
      { maxItems: 3, maxWaitMs: 50 },
      'a 9ms b 9ms c 19ms d',
      '20ms x 69ms y',
      { x: ['a', 'b', 'c'], y: ['d'] },
    ],
    ['completion', { maxItems: 5 }, 'a-b-|', '----(x|)', { x: ['a', 'b'] }],
  ] as const)('flushes on %s in source order', (_reason, policy, source, expected, batches) => {
    run(policy, source, expected, { a: 'a', b: 'b', c: 'c', d: 'd', A: 'aa', B: 'BBB' }, batches as never)
  })

  it('schedules nothing and emits nothing while idle', () => {
    vi.useFakeTimers()
    try {
      const source = new Subject<number>()
      const batches: number[][] = []
      const subscription = source
        .pipe(batchWithPolicy({ maxWaitMs: 16 }))
        .subscribe((batch) => batches.push([...batch]))

      vi.advanceTimersByTime(1_000)
      expect(vi.getTimerCount()).toBe(0)
      source.next(1)
      expect(vi.getTimerCount()).toBe(1)
      vi.advanceTimersByTime(16)
      expect(batches).toEqual([[1]])
      expect(vi.getTimerCount()).toBe(0)
      source.next(2)
      subscription.unsubscribe()
      expect(vi.getTimerCount()).toBe(0)
      expect(batches).toEqual([[1]])
    } finally {
      vi.useRealTimers()
    }
  })

  it('leaves no timer when a downstream take unsubscribes during an overflow flush', () => {
    vi.useFakeTimers()
    try {
      const source = new Subject<string>()
      const batches: (readonly string[])[] = []
      source
        .pipe(batchWithPolicy({ maxBytes: 4, maxWaitMs: 50, sizeOf }), take(1))
        .subscribe((batch) => batches.push(batch))

      source.next('aa')
      source.next('BBB')

      expect(batches).toEqual([['aa']])
      expect(vi.getTimerCount()).toBe(0)
    } finally {
      vi.useRealTimers()
    }
  })

  it('errors on an oversized item without emitting the pending batch', () => {
    run(
      { maxBytes: 3, sizeOf },
      'a-b-X',
      '----#',
      { a: 'a', b: 'b', X: 'XXXXX' },
      {},
      new NatsailBatchItemTooLargeError(5, 3)
    )
  })

  it('flushes the pending batch before a source error', () => {
    run({ maxItems: 5 }, 'a-b-#', '----(x#)', { a: 'a', b: 'b' }, { x: ['a', 'b'] }, new Error('boom'))
  })

  it('rejects an invalid policy at operator creation', () => {
    expect(() => batchWithPolicy({})).toThrow('at least one bound')
  })
})

describe('RxJS session adapter', () => {
  it('opens one registry-shared Core NATS subscription for multiple subscribers', async () => {
    const { subscribe, deliver, close } = subscribeStub<string>()
    const runtime = runtimeStub({ subscribe })
    const registry = createSessionRegistry()
    const values = observeNatsCoreSubscription(registry, runtime, 'orders', {
      subject: 'events.orders',
      decode: () => 'decoded',
    })
    const first: string[] = []
    const second: string[] = []

    const firstSubscription = values.subscribe((value) => first.push(value))
    const secondSubscription = values.subscribe((value) => second.push(value))
    await Promise.resolve()
    expect(subscribe).toHaveBeenCalledOnce()

    await deliver('created')
    expect(first).toEqual(['created'])
    expect(second).toEqual(['created'])

    firstSubscription.unsubscribe()
    expect(close).not.toHaveBeenCalled()
    secondSubscription.unsubscribe()
    await Promise.resolve()
    expect(close).toHaveBeenCalledOnce()
  })

  it('emits each delivered value once and completes with the session', async () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<string>()
    const values: string[] = []
    let completions = 0

    observeNatsSessionValues(registry, 'conversation:values', controlled.source).subscribe({
      next: (value) => values.push(value),
      complete: () => {
        completions += 1
      },
    })
    await Promise.resolve()

    await controlled.deliver('same')
    await controlled.deliver('same')
    await controlled.close()
    await Promise.resolve()

    expect(values).toEqual(['same', 'same'])
    expect(completions).toBe(1)
  })

  it('converts registry lifecycle diagnostics to a cancellable Observable', async () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<string>()
    const types: string[] = []
    const subscription = observeNatsSessionEvents(registry).subscribe((event) => {
      types.push(event.type)
    })

    const handle = registry.acquire('conversation:events', controlled.source)
    await handle.ready
    await handle.release()
    await Promise.resolve()

    expect(types).toEqual(expect.arrayContaining(['opened', 'retained', 'released', 'closed']))
    subscription.unsubscribe()
    await registry.close()
  })

  it('emits reduced JetStream session snapshots and completes when the session closes', async () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<JetStreamStateSnapshot<number>>()
    const definition = defineSession({
      key: 'conversation:rxjs-reducer-snapshots',
      contract: 'conversation:v1',
      source: controlled.source,
    })
    const snapshots: Array<{ phase: string; state: string | undefined }> = []
    let completions = 0
    observeNatsJetStreamReducer(registry, definition).subscribe({
      next: (snapshot) => snapshots.push({ phase: snapshot.phase, state: snapshot.value?.phase }),
      complete: () => {
        completions += 1
      },
    })
    await Promise.resolve()

    await controlled.deliver({
      phase: 'live',
      data: 1,
      restarts: 0,
      replay: { delivered: 1, remaining: 0 },
    })
    controlled.finish()
    await vi.waitFor(() => expect(completions).toBe(1))

    expect(snapshots).toEqual([
      { phase: 'connecting' },
      { phase: 'live' },
      { phase: 'live', state: 'live' },
      { phase: 'closed', state: 'live' },
    ])
    expect(registry.inspect().activeSessions).toBe(0)
  })

  it('emits each reduced JetStream value once without session lifecycle duplicates', async () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<JetStreamStateSnapshot<string[]>>()
    const definition = defineSession({
      key: 'conversation:rxjs-state-values',
      contract: 'conversation:v1',
      source: controlled.source,
    })
    const states: Array<JetStreamStateSnapshot<string[]>> = []
    let completions = 0
    observeNatsJetStreamState(registry, definition, { batchPolicy: { maxItems: 1 } }).subscribe({
      next: (state) => states.push(state),
      complete: () => {
        completions += 1
      },
    })
    await Promise.resolve()

    await controlled.deliver({
      phase: 'replaying',
      data: [],
      restarts: 0,
      replay: { delivered: 0, remaining: 2 },
    })
    await controlled.deliver({
      phase: 'live',
      data: ['one', 'two'],
      restarts: 0,
      replay: { delivered: 2, remaining: 0 },
    })
    await controlled.close()
    await vi.waitFor(() => expect(completions).toBe(1))

    expect(states.map(({ phase, data }) => ({ phase, data }))).toEqual([
      { phase: 'replaying', data: [] },
      { phase: 'live', data: ['one', 'two'] },
    ])
    await registry.close()
  })

  it('keeps replay progress out of the state stream and emits it on its own', async () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<JetStreamStateSnapshot<string[]>>()
    const definition = defineSession({
      key: 'conversation:rxjs-progress',
      contract: 'conversation:v1',
      source: controlled.source,
    })
    const states: string[] = []
    const progress: Array<string | undefined> = []
    observeNatsJetStreamState(registry, definition, { batchPolicy: { maxItems: 1 } }).subscribe(
      (state) => states.push(state.phase)
    )
    observeNatsJetStreamReplayProgress(registry, definition).subscribe((value) =>
      progress.push(value && `${value.delivered}/${value.remaining}`)
    )
    await Promise.resolve()

    const empty: string[] = []
    const replaying = (delivered: number, remaining?: number) => ({
      phase: 'replaying' as const,
      data: empty,
      restarts: 0,
      replay: { delivered, ...(remaining === undefined ? {} : { remaining }) },
    })
    await controlled.deliver(replaying(0))
    await controlled.deliver(replaying(4, 6))
    await controlled.deliver(replaying(8, 2))
    await controlled.deliver({
      phase: 'live',
      data: ['done'],
      restarts: 0,
      replay: { delivered: 10, remaining: 0 },
    })

    expect(states).toEqual(['replaying', 'live'])
    expect(progress).toEqual([undefined, '4/6', '8/2', undefined])
    await registry.close()
  })

  it('emits hydration immediately and coalesces cumulative live state to one render window', async () => {
    vi.useFakeTimers()
    try {
      const registry = createSessionRegistry()
      const controlled = controllableSource<JetStreamStateSnapshot<number>>()
      const definition = defineSession({
        key: 'conversation:rxjs-state-batches',
        contract: 'conversation:v1',
        source: controlled.source,
      })
      const states: Array<JetStreamStateSnapshot<number>> = []
      let completions = 0
      observeNatsJetStreamState(registry, definition).subscribe({
        next: (state) => states.push(state),
        complete: () => {
          completions += 1
        },
      })
      await Promise.resolve()

      await controlled.deliver({
        phase: 'replaying',
        data: 0,
        restarts: 0,
        replay: { delivered: 0, remaining: 3 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 3,
        restarts: 0,
        replay: { delivered: 3, remaining: 0 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 4,
        restarts: 0,
        replay: { delivered: 3, remaining: 0 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 5,
        restarts: 0,
        replay: { delivered: 3, remaining: 0 },
      })

      expect(states.map(({ phase, data }) => ({ phase, data }))).toEqual([
        { phase: 'replaying', data: 0 },
        { phase: 'live', data: 3 },
      ])
      await vi.advanceTimersByTimeAsync(15)
      expect(states.at(-1)?.data).toBe(3)
      await vi.advanceTimersByTimeAsync(1)
      expect(states.at(-1)?.data).toBe(5)

      await controlled.deliver({
        phase: 'live',
        data: 6,
        restarts: 0,
        replay: { delivered: 3, remaining: 0 },
      })
      await controlled.close()
      await Promise.resolve()

      expect(states.at(-1)?.data).toBe(6)
      expect(completions).toBe(1)
      await registry.close()
    } finally {
      vi.useRealTimers()
    }
  })

  it('flushes pending live state before an immediate reconnect phase', async () => {
    vi.useFakeTimers()
    try {
      const registry = createSessionRegistry()
      const controlled = controllableSource<JetStreamStateSnapshot<number>>()
      const definition = defineSession({
        key: 'conversation:rxjs-state-reconnect',
        contract: 'conversation:v1',
        source: controlled.source,
      })
      const states: Array<{ phase: string; data: number }> = []
      const subscription = observeNatsJetStreamState(registry, definition).subscribe((state) => states.push({ phase: state.phase, data: state.data }))
      await Promise.resolve()

      await controlled.deliver({
        phase: 'live',
        data: 1,
        restarts: 0,
        replay: { delivered: 1, remaining: 0 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 2,
        restarts: 0,
        replay: { delivered: 1, remaining: 0 },
      })
      await controlled.deliver({
        phase: 'reconnecting',
        data: 2,
        restarts: 1,
        replay: { delivered: 1 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 3,
        restarts: 1,
        replay: { delivered: 1, remaining: 0 },
      })

      expect(states).toEqual([
        { phase: 'live', data: 1 },
        { phase: 'live', data: 2 },
        { phase: 'reconnecting', data: 2 },
        { phase: 'live', data: 3 },
      ])
      subscription.unsubscribe()
      await Promise.resolve()
      expect(controlled.close).toHaveBeenCalledOnce()
      await registry.close()
    } finally {
      vi.useRealTimers()
    }
  })

  it('turns a large cumulative live burst into one presentation update', async () => {
    vi.useFakeTimers()
    try {
      const registry = createSessionRegistry()
      const controlled = controllableSource<JetStreamStateSnapshot<number>>()
      const definition = defineSession({
        key: 'conversation:rxjs-state-burst',
        contract: 'conversation:v1',
        source: controlled.source,
      })
      const rendered: number[] = []
      const subscription = observeNatsJetStreamState(registry, definition).subscribe((state) => rendered.push(state.data))
      await Promise.resolve()

      await controlled.deliver({
        phase: 'replaying',
        data: 0,
        restarts: 0,
        replay: { delivered: 0, remaining: 217 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 217,
        restarts: 0,
        replay: { delivered: 217, remaining: 0 },
      })
      for (let data = 218; data <= 434; data += 1) {
        await controlled.deliver({
          phase: 'live',
          data,
          restarts: 0,
          replay: { delivered: 217, remaining: 0 },
        })
      }

      expect(rendered).toEqual([0, 217])
      await vi.advanceTimersByTimeAsync(16)
      expect(rendered).toEqual([0, 217, 434])

      subscription.unsubscribe()
      await registry.close()
    } finally {
      vi.useRealTimers()
    }
  })

  it('applies shared count and byte bounds to cumulative live presentation', async () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<JetStreamStateSnapshot<number>>()
    const definition = defineSession({
      key: 'conversation:rxjs-shared-policy',
      contract: 'conversation:v1',
      source: controlled.source,
    })
    const states: number[] = []
    const subscription = observeNatsJetStreamState(registry, definition, {
      batchPolicy: { maxItems: 2, maxBytes: 2, sizeOf: () => 1 },
    }).subscribe((state) => states.push(state.data))
    await Promise.resolve()

    for (const data of [1, 2, 3]) {
      await controlled.deliver({
        phase: 'live',
        data,
        restarts: 0,
        replay: { delivered: 0, remaining: 0 },
      })
    }

    expect(states).toEqual([1, 3])
    subscription.unsubscribe()
    await registry.close()
  })

  it('discards a pending live partial when the source fails', async () => {
    vi.useFakeTimers()
    try {
      const registry = createSessionRegistry()
      const controlled = controllableSource<JetStreamStateSnapshot<number>>()
      const definition = defineSession({
        key: 'conversation:rxjs-abnormal-batch',
        contract: 'conversation:v1',
        source: controlled.source,
      })
      const states: number[] = []
      let failure: unknown
      observeNatsJetStreamState(registry, definition).subscribe({
        next: (state) => states.push(state.data),
        error: (error) => (failure = error),
      })
      await Promise.resolve()
      await controlled.deliver({
        phase: 'live',
        data: 1,
        restarts: 0,
        replay: { delivered: 0, remaining: 0 },
      })
      await controlled.deliver({
        phase: 'live',
        data: 2,
        restarts: 0,
        replay: { delivered: 0, remaining: 0 },
      })
      controlled.fail(new Error('source failed'))
      await Promise.resolve()

      expect(states).toEqual([1])
      expect(failure).toMatchObject({ message: 'source failed' })
      await registry.close()
    } finally {
      vi.useRealTimers()
    }
  })

  it('rejects invalid live state batch windows', () => {
    const registry = createSessionRegistry()
    const controlled = controllableSource<JetStreamStateSnapshot<number>>()
    const definition = defineSession({
      key: 'conversation:rxjs-state-invalid',
      contract: 'conversation:v1',
      source: controlled.source,
    })

    expect(() =>
      observeNatsJetStreamState(registry, definition, { batchPolicy: { maxWaitMs: -1 } })
    ).toThrow('maxWaitMs')
    expect(() =>
      observeNatsJetStreamState(registry, definition, { batchPolicy: { maxWaitMs: Number.NaN } })
    ).toThrow('maxWaitMs')
  })

  it('converts runtime events to a cancellable Observable and distinct status stream', async () => {
    const events = controllableEvents()
    const runtime = { events: events.iterable } as NatsRuntime
    const allEvents: NatsRuntimeEvent[] = []
    const states: string[] = []
    const eventSubscription = observeNatsRuntimeEvents(runtime).subscribe((event) => {
      allEvents.push(event)
    })
    const statusSubscription = observeNatsRuntimeStatus(runtime).subscribe((status) => {
      states.push(status.state)
    })

    events.push({ type: 'status', state: 'reconnecting', at: 1 })
    events.push({
      type: 'diagnostic',
      source: 'connection',
      code: 'retrying',
      level: 'info',
      message: 'Retrying',
      at: 2,
    })
    events.push({ type: 'status', state: 'reconnecting', at: 3 })
    events.push({ type: 'status', state: 'connected', at: 4 })
    await vi.waitFor(() => expect(allEvents).toHaveLength(4))
    await vi.waitFor(() => expect(states).toEqual(['reconnecting', 'connected']))

    eventSubscription.unsubscribe()
    statusSubscription.unsubscribe()
    await vi.waitFor(() => expect(events.activeIterators()).toBe(0))
  })
})
