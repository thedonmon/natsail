import { it } from '@effect/vitest'
import { Cause, Effect, Exit, Fiber, Option, Stream, Tracer } from 'effect'
import { TestClock } from 'effect/testing'
import { headers as natsHeaders, type MsgHdrs } from '@nats-io/nats-core'
import { beforeEach, describe, expect, vi } from 'vitest'

import { NatsailBatchItemTooLargeError, type NatsRuntime, type SubscriptionLease } from '@natsail/core'
import {
  makeNatsail,
  materializeNatsJetStreamEvents,
  NatsailJetStreamError,
  type NatsailJetStreamEvent,
  type NatsailService,
} from '@natsail/effect'
import type {
  JetStreamCatchUp,
  JetStreamDelivery,
  JetStreamLease,
  JetStreamProcessingDelivery,
  JetStreamProcessorHandler,
  JetStreamProcessorOptions,
  JetStreamSessionSourceOptions,
} from '@natsail/jetstream'
import { createSessionRegistry } from '@natsail/session'

import { runtimeStub } from './fixtures/fakes'

const jetStreamMocks = vi.hoisted(() => ({
  createJetStreamSessionSource: vi.fn(),
  processJetStream: vi.fn(),
}))

vi.mock('@natsail/jetstream', () => jetStreamMocks)

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (cause: unknown) => void
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

function delivery(
  value: number,
  sequence: number,
  replay: 'initial' | 'live'
): JetStreamDelivery<number> {
  return {
    value,
    subject: 'events.orders',
    cursor: { stream: 'ORDERS', sequence },
    duplicate: false,
    redelivered: false,
    consumerPending: 0,
    replay,
  }
}

function processingDelivery(value: number, sequence: number): JetStreamProcessingDelivery<number> {
  return {
    value,
    subject: 'jobs.orders',
    cursor: { stream: 'ORDERS', sequence },
    redelivered: false,
    deliveryAttempt: 1,
  }
}

function controlledJetStreamSource<T>() {
  let accept!: (value: JetStreamDelivery<T>) => Promise<void>
  const caughtUp = deferred<JetStreamCatchUp>()
  const closed = deferred<void>()
  const close = vi.fn(async () => closed.resolve())
  const lease: JetStreamLease<T> = {
    ready: Promise.resolve(),
    closed: closed.promise,
    caughtUp: caughtUp.promise,
    close,
    inspect: () => ({
      phase: 'replaying',
      initialPending: 0,
      initialDelivered: 0,
      remaining: 0,
      restarts: 0,
    }),
    subscribe: () => () => undefined,
  }
  const source = vi.fn((next: (value: JetStreamDelivery<T>) => Promise<void>) => {
    accept = next
    return lease
  })
  jetStreamMocks.createJetStreamSessionSource.mockReturnValue(source)

  return {
    source,
    close,
    deliver: (value: JetStreamDelivery<T>) => accept(value),
    catchUp: (value: JetStreamCatchUp) => caughtUp.resolve(value),
    fail: (cause: unknown) => closed.reject(cause),
  }
}

const sourceOptions = {
  stream: 'ORDERS',
  filter: 'events.orders',
  start: 'all',
  maxBufferedMessages: 4,
  decode: () => 0,
  recovery: { delayMs: 10 },
} satisfies JetStreamSessionSourceOptions<number>

describe('Effect JetStream adapter', () => {
  beforeEach(() => {
    jetStreamMocks.createJetStreamSessionSource.mockReset()
    jetStreamMocks.processJetStream.mockReset()
  })

  it('materializes an existing public JetStream event stream', async () => {
    const stream = materializeNatsJetStreamEvents(
      Stream.fromIterable<NatsailJetStreamEvent<number>>([
        { type: 'delivery', delivery: delivery(2, 1, 'initial') },
        {
          type: 'caught-up',
          catchUp: { cursor: { stream: 'ORDERS', sequence: 1 }, delivered: 1 },
        },
      ]),
      {
        initial: () => 0,
        reduceBatch: (state, deliveries) =>
          Effect.succeed(state + deliveries.reduce((sum, event) => sum + event.value, 0)),
      },
      { batchSize: 8, batchWithin: '1 millis' }
    )

    expect(Array.from(await Effect.runPromise(stream.pipe(Stream.runCollect)))).toEqual([
      { phase: 'replaying', data: 0, replay: { delivered: 0 } },
      {
        phase: 'live',
        data: 2,
        cursor: { stream: 'ORDERS', sequence: 1 },
        replay: { delivered: 1 },
      },
    ])
  })

  it('keeps work-budget state local to each cold-stream consumer', async () => {
    let clock = 0
    let yields = 0
    let reducers = 0
    const bothReducersStarted = deferred<void>()
    const scheduler = {
      now: () => {
        clock += 10
        return clock
      },
      schedule: (task: () => void, delayMs: number) => {
        const timer = setTimeout(task, delayMs)
        return { cancel: () => clearTimeout(timer) }
      },
      yield: async () => {
        yields += 1
      },
    }
    const stream = materializeNatsJetStreamEvents(
      Stream.fromIterable<NatsailJetStreamEvent<number>>([
        { type: 'caught-up', catchUp: { delivered: 0 } },
        { type: 'delivery', delivery: delivery(1, 1, 'live') },
      ]),
      {
        initial: () => 0,
        reduceBatch: (state, deliveries) =>
          Effect.promise(async () => {
            reducers += 1
            if (reducers === 2) bothReducersStarted.resolve()
            await bothReducersStarted.promise
            return state + deliveries.reduce((sum, event) => sum + event.value, 0)
          }),
      },
      {
        batchPolicy: { maxItems: 8, maxWaitMs: 1 },
        workBudget: { yieldAfterMs: 15, scheduler },
      }
    )

    await Promise.all([
      Effect.runPromise(stream.pipe(Stream.runCollect)),
      Effect.runPromise(stream.pipe(Stream.runCollect)),
    ])
    expect(reducers).toBe(2)
    expect(yields).toBe(2)
  })

  it('delivers ordered replay followed by one explicit caught-up event', async () => {
    const controlled = controlledJetStreamSource<number>()
    const service = makeNatsail({
      runtime: runtimeStub(),
      sessions: createSessionRegistry(),
    })
    const fiber = Effect.runFork(
      service.jetStreamEvents(sourceOptions).pipe(Stream.take(3), Stream.runCollect)
    )

    await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
    await controlled.deliver(delivery(1, 1, 'initial'))
    await controlled.deliver(delivery(2, 2, 'initial'))
    controlled.catchUp({ cursor: { stream: 'ORDERS', sequence: 2 }, delivered: 2 })

    const events = await Effect.runPromise(Fiber.join(fiber))
    expect(events.map((event: NatsailJetStreamEvent<number>) => event.type)).toEqual([
      'delivery',
      'delivery',
      'caught-up',
    ])
    expect(controlled.close).toHaveBeenCalledOnce()
    expect(jetStreamMocks.createJetStreamSessionSource).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        stream: 'ORDERS',
        recovery: { delayMs: 10 },
        signal: expect.any(AbortSignal),
      })
    )
  })

  it('applies reliable backpressure before the JetStream accept Promise resolves', async () => {
    const controlled = controlledJetStreamSource<number>()
    const service = makeNatsail({
      runtime: runtimeStub(),
      sessions: createSessionRegistry(),
    })
    let releaseFirst!: () => void
    const firstMayFinish = new Promise<void>((resolve) => {
      releaseFirst = resolve
    })
    const received: number[] = []
    const fiber = Effect.runFork(
      service
        .jetStreamDeliveries(sourceOptions, { bufferSize: 1, overflowStrategy: 'suspend' })
        .pipe(
          Stream.take(3),
          Stream.runForEach((event) =>
            Effect.promise(async () => {
              received.push(event.value)
              if (event.value === 1) await firstMayFinish
            })
          )
        )
    )

    await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
    await controlled.deliver(delivery(1, 1, 'initial'))
    await vi.waitFor(() => expect(received).toEqual([1]))
    await controlled.deliver(delivery(2, 2, 'initial'))

    let thirdAccepted = false
    const third = controlled.deliver(delivery(3, 3, 'initial')).then(() => {
      thirdAccepted = true
    })
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(thirdAccepted).toBe(false)

    releaseFirst()
    await third
    await Effect.runPromise(Fiber.join(fiber))
    expect(received).toEqual([1, 2, 3])
    expect(controlled.close).toHaveBeenCalledOnce()
  })

  it('rejects a delivery that never reached the consumer so its checkpoint cannot advance', async () => {
    const controlled = controlledJetStreamSource<number>()
    const service = makeNatsail({
      runtime: runtimeStub(),
      sessions: createSessionRegistry(),
    })
    const consumerGate = deferred<void>()
    const consumerStarted = deferred<void>()
    const fiber = Effect.runFork(
      service.jetStreamDeliveries(sourceOptions, { bufferSize: 1 }).pipe(
        Stream.take(1),
        Stream.runForEach(() =>
          Effect.promise(() => {
            consumerStarted.resolve()
            return consumerGate.promise
          })
        )
      )
    )

    await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
    void controlled.deliver(delivery(1, 1, 'initial'))
    await consumerStarted.promise
    void controlled.deliver(delivery(2, 2, 'initial'))
    const unseen = controlled.deliver(delivery(3, 3, 'initial'))
    await new Promise((resolve) => setTimeout(resolve, 10))

    consumerGate.resolve()
    await Effect.runPromise(Fiber.join(fiber))

    await expect(unseen).rejects.toThrow('closed before accepting')
  })

  it.each([
    [
      'bufferSize',
      (service: NatsailService) => service.jetStreamEvents(sourceOptions, { bufferSize: 0 }),
    ],
    [
      'resume',
      (service: NatsailService) =>
        service.materializeJetStream(
          { ...sourceOptions, resume: {} } as never,
          { initial: () => 0, reduceBatch: (state) => Effect.succeed(state) }
        ),
    ],
  ] as const)('defers an invalid JetStream %s option to a defect when the Stream runs', async (
    _name,
    create
  ) => {
    const service = makeNatsail({ runtime: runtimeStub(), sessions: createSessionRegistry() })
    let stream!: Stream.Stream<unknown, unknown>

    expect(() => {
      stream = create(service)
    }).not.toThrow()
    const exit = await Effect.runPromiseExit(Stream.runDrain(stream))

    if (!Exit.isFailure(exit)) throw new Error('Expected the invalid Stream to fail')
    expect(Cause.hasDies(exit.cause)).toBe(true)
  })

  it.effect('materializes replay atomically and microbatches live state', () =>
    Effect.gen(function* () {
      const controlled = controlledJetStreamSource<number>()
      const service = makeNatsail({
        runtime: runtimeStub(),
        sessions: createSessionRegistry(),
      })
      const reduced: number[][] = []
      const fiber = yield* Effect.forkChild(
        service
          .materializeJetStream(
            sourceOptions,
            {
              initial: () => 0,
              reduceBatch: (state, deliveries) =>
                Effect.sync(() => {
                  reduced.push(deliveries.map((event) => event.value))
                  return state + deliveries.reduce((sum, event) => sum + event.value, 0)
                }),
            },
            { batchSize: 10, batchWithin: '20 millis' }
          )
          .pipe(Stream.take(3), Stream.runCollect)
      )

      yield* Effect.promise(async () => {
        await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
        await controlled.deliver(delivery(1, 1, 'initial'))
        await controlled.deliver(delivery(2, 2, 'initial'))
        controlled.catchUp({ cursor: { stream: 'ORDERS', sequence: 2 }, delivered: 2 })
        await controlled.deliver(delivery(4, 3, 'live'))
      })
      // The live batch only flushes when the test clock passes the window.
      while (fiber.pollUnsafe() === undefined) {
        yield* Effect.promise(() => new Promise((resolve) => setImmediate(resolve)))
        yield* TestClock.adjust('20 millis')
      }

      expect(yield* Fiber.join(fiber)).toEqual([
        { phase: 'replaying', data: 0, replay: { delivered: 0 } },
        {
          phase: 'live',
          data: 3,
          cursor: { stream: 'ORDERS', sequence: 2 },
          replay: { delivered: 2 },
        },
        {
          phase: 'live',
          data: 7,
          cursor: { stream: 'ORDERS', sequence: 3 },
          replay: { delivered: 2 },
        },
      ])
      expect(reduced).toEqual([[1, 2], [4]])
      expect(controlled.close).toHaveBeenCalledOnce()
    })
  )

  it.effect('flushes caught-up state without waiting for the live batch timer', () =>
    Effect.gen(function* () {
      const controlled = controlledJetStreamSource<number>()
      const service = makeNatsail({
        runtime: runtimeStub(),
        sessions: createSessionRegistry(),
      })
      const fiber = yield* Effect.forkChild(
        service
          .materializeJetStream(
            sourceOptions,
            {
              initial: () => 0,
              reduceBatch: (state, deliveries) =>
                Effect.succeed(state + deliveries.reduce((sum, event) => sum + event.value, 0)),
            },
            { batchPolicy: { maxItems: 256, maxWaitMs: 60_000 } }
          )
          .pipe(Stream.take(2), Stream.runCollect)
      )

      yield* Effect.promise(async () => {
        await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
        await controlled.deliver(delivery(1, 1, 'initial'))
        controlled.catchUp({ cursor: { stream: 'ORDERS', sequence: 1 }, delivered: 1 })
      })

      // The test clock never advances, so a flush that waited for the timer would hang here.
      expect(yield* Fiber.join(fiber)).toEqual([
        { phase: 'replaying', data: 0, replay: { delivered: 0 } },
        {
          phase: 'live',
          data: 1,
          cursor: { stream: 'ORDERS', sequence: 1 },
          replay: { delivered: 1 },
        },
      ])
      expect(controlled.close).toHaveBeenCalledOnce()
    })
  )

  it.each([
    ['maxItems: 1', { batchPolicy: { maxItems: 1 } }],
    ['a batch that fills by count', { batchPolicy: { maxItems: 2, maxWaitMs: 60_000 } }],
    ['a batch that fills maxBytes exactly', { batchPolicy: { maxBytes: 4, sizeOf: () => 2 } }],
  ] as const)('emits live state when %s ends a chunk', async (_case, options) => {
    const controlled = controlledJetStreamSource<number>()
    const service = makeNatsail({ runtime: runtimeStub(), sessions: createSessionRegistry() })
    const states: Array<{ phase: string; data: number }> = []
    const fiber = Effect.runFork(
      service
        .materializeJetStream(
          sourceOptions,
          {
            initial: () => 0,
            reduceBatch: (state, deliveries) =>
              Effect.succeed(state + deliveries.reduce((sum, event) => sum + event.value, 0)),
          },
          options
        )
        .pipe(Stream.runForEach(({ phase, data }) => Effect.sync(() => states.push({ phase, data }))))
    )

    await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
    await controlled.deliver(delivery(1, 1, 'initial'))
    await controlled.deliver(delivery(2, 2, 'initial'))
    controlled.catchUp({ cursor: { stream: 'ORDERS', sequence: 2 }, delivered: 2 })
    await vi.waitFor(() => expect(states.at(-1)).toEqual({ phase: 'live', data: 3 }))
    await controlled.deliver(delivery(4, 3, 'live'))
    await controlled.deliver(delivery(5, 4, 'live'))

    await vi.waitFor(() => expect(states.at(-1)).toEqual({ phase: 'live', data: 12 }))
    expect(states.filter((state) => state.phase === 'live').map((state) => state.data)).toEqual(
      expect.arrayContaining([3, 12])
    )
    await Effect.runPromise(Fiber.interrupt(fiber))
    expect(controlled.close).toHaveBeenCalledOnce()
  })

  it('partitions materializer work at the shared byte bound', async () => {
    const controlled = controlledJetStreamSource<number>()
    const service = makeNatsail({
      runtime: runtimeStub(),
      sessions: createSessionRegistry(),
    })
    const reduced: number[][] = []
    const fiber = Effect.runFork(
      service
        .materializeJetStream(
          sourceOptions,
          {
            initial: () => 0,
            reduceBatch: (state, deliveries) =>
              Effect.sync(() => {
                reduced.push(deliveries.map((event) => event.value))
                return state + deliveries.reduce((sum, event) => sum + event.value, 0)
              }),
          },
          { batchPolicy: { maxBytes: 3, sizeOf: () => 2 } }
        )
        .pipe(Stream.take(2), Stream.runCollect)
    )

    await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
    await controlled.deliver(delivery(1, 1, 'initial'))
    await controlled.deliver(delivery(2, 2, 'initial'))
    controlled.catchUp({ cursor: { stream: 'ORDERS', sequence: 2 }, delivered: 2 })

    expect(await Effect.runPromise(Fiber.join(fiber))).toEqual([
      { phase: 'replaying', data: 0, replay: { delivered: 0 } },
      {
        phase: 'live',
        data: 3,
        cursor: { stream: 'ORDERS', sequence: 2 },
        replay: { delivered: 2 },
      },
    ])
    expect(reduced).toEqual([[1], [2]])
    expect(controlled.close).toHaveBeenCalledOnce()
  })

  it('dies with the shared oversize error and closes the consumer', async () => {
    const controlled = controlledJetStreamSource<number>()
    const service = makeNatsail({ runtime: runtimeStub(), sessions: createSessionRegistry() })
    const reduced: number[][] = []
    const fiber = Effect.runFork(
      service
        .materializeJetStream(
          sourceOptions,
          {
            initial: () => 0,
            reduceBatch: (state, deliveries) =>
              Effect.sync(() => {
                reduced.push(deliveries.map((event) => event.value))
                return state
              }),
          },
          { batchPolicy: { maxBytes: 3, sizeOf: (event) => event.value } }
        )
        .pipe(Stream.runDrain, Effect.exit)
    )

    await vi.waitFor(() => expect(controlled.source).toHaveBeenCalledOnce())
    await controlled.deliver(delivery(2, 1, 'initial'))
    void controlled.deliver(delivery(4, 2, 'initial')).catch(() => undefined)
    const exit = await Effect.runPromise(Fiber.join(fiber))

    if (!Exit.isFailure(exit)) throw new Error('Expected the oversized delivery to fail')
    expect(Cause.hasDies(exit.cause)).toBe(true)
    const defect = exit.cause.reasons.find(Cause.isDieReason)?.defect
    expect(defect).toBeInstanceOf(NatsailBatchItemTooLargeError)
    expect(defect).toMatchObject({ size: 4, limit: 3 })
    expect(reduced).toEqual([])
    expect(controlled.close).toHaveBeenCalledOnce()
  })

  it.each([undefined, { action: 'retry' as const, delayMs: 250 }])(
    'returns a processor disposition only after its Effect succeeds (%j)',
    async (disposition) => {
      let processorHandler!: JetStreamProcessorHandler<number>
      const closed = deferred<void>()
      const close = vi.fn(async () => closed.resolve())
      const lease: SubscriptionLease = {
        ready: Promise.resolve(),
        closed: closed.promise,
        close,
      }
      jetStreamMocks.processJetStream.mockImplementation(
        (
          _runtime: NatsRuntime,
          _options: JetStreamProcessorOptions<number>,
          handler: JetStreamProcessorHandler<number>
        ) => {
          processorHandler = handler
          return lease
        }
      )
      let releaseHandler!: () => void
      const handlerMayFinish = new Promise<void>((resolve) => {
        releaseHandler = resolve
      })
      const service = makeNatsail({
        runtime: runtimeStub(),
        sessions: createSessionRegistry(),
      })
      const processor = Effect.runFork(
        service.runJetStreamProcessor(
          {
            stream: 'ORDERS',
            consumer: { mode: 'ensure', name: 'effect-orders' },
            filter: 'jobs.orders',
            start: 'all',
            decode: () => 0,
          },
          () => Effect.promise(() => handlerMayFinish).pipe(Effect.as(disposition))
        )
      )

      await vi.waitFor(() => expect(jetStreamMocks.processJetStream).toHaveBeenCalledOnce())
      let accepted = false
      const processing = Promise.resolve(
        processorHandler(processingDelivery(42, 1), { signal: new AbortController().signal })
      ).then((result) => {
        accepted = true
        return result
      })
      await new Promise((resolve) => setTimeout(resolve, 10))
      expect(accepted).toBe(false)

      releaseHandler()
      expect(await processing).toEqual(disposition)
      expect(accepted).toBe(true)
      closed.resolve()
      await Effect.runPromise(Fiber.join(processor))
      expect(close).toHaveBeenCalledOnce()
    }
  )

  it('preserves a processor Effect typed failure', async () => {
    let processorHandler!: JetStreamProcessorHandler<number>
    const closed = deferred<void>()
    const close = vi.fn(async () => closed.resolve())
    const lease: SubscriptionLease = {
      ready: Promise.resolve(),
      closed: closed.promise,
      close,
    }
    jetStreamMocks.processJetStream.mockImplementation(
      (
        _runtime: NatsRuntime,
        _options: JetStreamProcessorOptions<number>,
        handler: JetStreamProcessorHandler<number>
      ) => {
        processorHandler = handler
        return lease
      }
    )
    const service = makeNatsail({
      runtime: runtimeStub(),
      sessions: createSessionRegistry(),
    })
    const applicationError = { _tag: 'RejectedOrder' as const, orderId: 42 }
    const processor = Effect.runFork(
      service.runJetStreamProcessor(
        {
          stream: 'ORDERS',
          consumer: { mode: 'ensure', name: 'effect-orders' },
          filter: 'jobs.orders',
          start: 'all',
          decode: () => 0,
        },
        () => Effect.fail(applicationError)
      )
    )

    await vi.waitFor(() => expect(jetStreamMocks.processJetStream).toHaveBeenCalledOnce())
    const rejected = processorHandler(processingDelivery(42, 1), {
      signal: new AbortController().signal,
    })
    await expect(rejected).rejects.toBeDefined()
    try {
      await rejected
    } catch (cause) {
      closed.reject(cause)
    }

    expect(await Effect.runPromise(Fiber.join(processor).pipe(Effect.flip))).toBe(applicationError)
    expect(close).toHaveBeenCalledOnce()
  })

  it('maps processor infrastructure failures without hiding the stage', async () => {
    const cause = new Error('consumer configuration rejected')
    jetStreamMocks.processJetStream.mockImplementation(() => {
      throw cause
    })
    const service = makeNatsail({
      runtime: runtimeStub(),
      sessions: createSessionRegistry(),
    })

    const error = await Effect.runPromise(
      service
        .runJetStreamProcessor(
          {
            stream: 'ORDERS',
            consumer: { mode: 'bind', name: 'orders' },
            filter: 'jobs.orders',
            start: 'all',
            decode: () => 0,
          },
          () => Effect.void
        )
        .pipe(Effect.flip)
    )

    expect(error).toBeInstanceOf(NatsailJetStreamError)
    expect(error).toMatchObject({ stream: 'ORDERS', stage: 'processor', cause })
  })

  it('interrupts a processor without waiting for the in-flight handler to finish', async () => {
    let processorHandler!: JetStreamProcessorHandler<number>
    const inFlight = new Set<Promise<unknown>>()
    const closed = deferred<void>()
    const close = vi.fn(async () => {
      await Promise.allSettled(inFlight)
      closed.resolve()
    })
    jetStreamMocks.processJetStream.mockImplementation(
      (
        _runtime: NatsRuntime,
        _options: JetStreamProcessorOptions<number>,
        handler: JetStreamProcessorHandler<number>
      ) => {
        processorHandler = handler
        return { ready: Promise.resolve(), closed: closed.promise, close } satisfies SubscriptionLease
      }
    )
    const service = makeNatsail({ runtime: runtimeStub(), sessions: createSessionRegistry() })
    const processor = Effect.runFork(
      service.runJetStreamProcessor(
        {
          stream: 'ORDERS',
          consumer: { mode: 'ensure', name: 'effect-orders' },
          filter: 'jobs.orders',
          start: 'all',
          decode: () => 0,
        },
        () => Effect.never
      )
    )

    await vi.waitFor(() => expect(jetStreamMocks.processJetStream).toHaveBeenCalledOnce())
    const handling = Promise.resolve(
      processorHandler(processingDelivery(42, 1), { signal: new AbortController().signal })
    ).catch(() => undefined)
    inFlight.add(handling)

    await Effect.runPromise(Fiber.interrupt(processor))

    expect(close).toHaveBeenCalledOnce()
  })

  describe('processor delivery spans', () => {
    async function runDeliveryUnderParentSpan(headers?: MsgHdrs) {
      let processorHandler!: JetStreamProcessorHandler<number>
      const closed = deferred<void>()
      jetStreamMocks.processJetStream.mockImplementation(
        (
          _runtime: NatsRuntime,
          _options: JetStreamProcessorOptions<number>,
          handler: JetStreamProcessorHandler<number>
        ) => {
          processorHandler = handler
          return {
            ready: Promise.resolve(),
            closed: closed.promise,
            close: async () => closed.resolve(),
          } satisfies SubscriptionLease
        }
      )
      const spans: Tracer.NativeSpan[] = []
      const tracer = Tracer.make({
        span(options) {
          const span = new Tracer.NativeSpan(options)
          spans.push(span)
          return span
        },
      })
      const service = makeNatsail({ runtime: runtimeStub(), sessions: createSessionRegistry() })
      const processor = Effect.runFork(
        service
          .runJetStreamProcessor(
            {
              stream: 'ORDERS',
              consumer: { mode: 'ensure', name: 'effect-orders' },
              filter: 'jobs.orders',
              start: 'all',
              decode: () => 0,
            },
            () => Effect.void
          )
          .pipe(Effect.withSpan('processor-lifetime'), Effect.provideService(Tracer.Tracer, tracer))
      )

      await vi.waitFor(() => expect(jetStreamMocks.processJetStream).toHaveBeenCalledOnce())
      await processorHandler(
        { ...processingDelivery(42, 7), ...(headers ? { headers } : {}) },
        { signal: new AbortController().signal }
      )
      closed.resolve()
      await Effect.runPromise(Fiber.join(processor))

      return spans.find((candidate) => candidate.name === 'process ORDERS')
    }

    it('starts a root consumer span with messaging attributes and no link', async () => {
      const span = await runDeliveryUnderParentSpan()

      expect(span?.kind).toBe('consumer')
      expect(Option.isNone(span!.parent)).toBe(true)
      expect(span?.links).toEqual([])
      expect(Object.fromEntries(span?.attributes ?? [])).toMatchObject({
        'messaging.system': 'nats',
        'messaging.destination.name': 'jobs.orders',
        'messaging.operation.type': 'process',
        'messaging.operation.name': 'process',
        'messaging.consumer.group.name': 'effect-orders',
        'natsail.jetstream.sequence': 7,
        'natsail.delivery.attempt': 1,
      })
    })

    it('links the span to the producer trace carried in the traceparent header', async () => {
      const incoming = natsHeaders()
      incoming.set('traceparent', '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01')

      const span = await runDeliveryUnderParentSpan(incoming)

      expect(Option.isNone(span!.parent)).toBe(true)
      expect(span?.links).toHaveLength(1)
      expect(span?.links[0]?.span).toMatchObject({
        traceId: '4bf92f3577b34da6a3ce929d0e0e4736',
        spanId: '00f067aa0ba902b7',
      })
    })
  })
})
