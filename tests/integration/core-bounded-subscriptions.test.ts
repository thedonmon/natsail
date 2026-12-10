import { setFlagsFromString } from 'node:v8'
import { runInNewContext } from 'node:vm'

import { afterEach, describe, expect, it } from 'vitest'

import {
  createNatsRuntime,
  defineSubject,
  natsCodecs,
  NatsRuntimeLimitError,
  NatsRuntimeShutdownTimeoutError,
  NatsSubscriptionOverflowError,
  type NatsailTelemetryEvent,
  type NatsRuntimeEvent,
} from '@natsail/core'

import { connectToTestNats, uniqueSubject } from './helpers.js'

// Exposes V8's collector to this test file without changing how vitest starts Node.
setFlagsFromString('--expose-gc')
const collectGarbage = runInNewContext('gc') as () => void

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((done, fail) => {
    resolve = done
    reject = fail
  })
  return { promise, resolve, reject }
}

describe('Core NATS bounded subscriptions', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  it('keeps newest messages in order under drop-oldest, reports one diagnostic per episode, and never exceeds maxPending', async () => {
    const connection = await connectToTestNats()
    const telemetryEvents: NatsailTelemetryEvent[] = []
    const runtime = createNatsRuntime({
      connect: async () => connection,
      telemetry: { record: (event) => telemetryEvents.push(event) },
    })
    closeAfterTest.push(() => runtime.close())

    const events: NatsRuntimeEvent[] = []
    void (async () => {
      for await (const event of runtime.events) events.push(event)
    })()

    const subject = uniqueSubject('core.bounded.drop-oldest')
    const firstStarted = deferred()
    const releaseFirst = deferred()
    const sixthStarted = deferred()
    const releaseSixth = deferred()
    const received: string[] = []
    let maxObservedPending = 0

    const lease = runtime.subscribe(
      {
        subject,
        codec: natsCodecs.text,
        maxPending: 2,
        overflow: 'drop-oldest',
      },
      async (value, _message, context) => {
        expect(context.signal).toBeInstanceOf(AbortSignal)
        expect(context.signal.aborted).toBe(false)
        maxObservedPending = Math.max(maxObservedPending, lease.inspect().pending)
        received.push(value)
        if (value === 'm1') {
          firstStarted.resolve()
          await releaseFirst.promise
        } else if (value === 'm6') {
          sixthStarted.resolve()
          await releaseSixth.promise
        }
      }
    )

    await lease.ready
    await connection.flush()

    // First episode: m1 blocks handler; m2..m5 fill capacity=2 and drop m2, m3.
    await runtime.publish(subject, 'm1')
    await firstStarted.promise

    for (const item of ['m2', 'm3', 'm4', 'm5']) {
      await runtime.publish(subject, item)
    }
    await connection.flush()

    await expect.poll(() => lease.inspect()).toEqual({ pending: 2, dropped: 2 })
    expect(maxObservedPending).toBeLessThanOrEqual(2)

    releaseFirst.resolve()
    await expect.poll(() => received).toEqual(['m1', 'm4', 'm5'])
    expect(lease.inspect()).toEqual({ pending: 0, dropped: 2 })

    // Second episode after draining below capacity: diagnostic fires once more.
    await runtime.publish(subject, 'm6')
    await sixthStarted.promise
    for (const item of ['m7', 'm8', 'm9']) {
      await runtime.publish(subject, item)
    }
    await connection.flush()

    await expect.poll(() => lease.inspect()).toEqual({ pending: 2, dropped: 3 })
    releaseSixth.resolve()

    await expect.poll(() => received).toEqual(['m1', 'm4', 'm5', 'm6', 'm8', 'm9'])
    expect(maxObservedPending).toBeLessThanOrEqual(2)
    expect(lease.inspect()).toEqual({ pending: 0, dropped: 3 })

    await expect
      .poll(() =>
        events.filter(
          (event) => event.type === 'diagnostic' && event.code === 'core-subscription-overflow'
        )
      )
      .toHaveLength(2)

    const overflowDiagnostics = events.filter(
      (event) => event.type === 'diagnostic' && event.code === 'core-subscription-overflow'
    )
    expect(overflowDiagnostics[0]).toMatchObject({
      type: 'diagnostic',
      source: 'runtime',
      code: 'core-subscription-overflow',
      level: 'warning',
      details: { subject, maxPending: 2, overflow: 'drop-oldest', dropped: 1 },
    })
    expect(overflowDiagnostics[1]).toMatchObject({
      type: 'diagnostic',
      source: 'runtime',
      code: 'core-subscription-overflow',
      level: 'warning',
      details: { subject, maxPending: 2, overflow: 'drop-oldest', dropped: 3 },
    })

    const overflowTelemetry = telemetryEvents.filter(
      (event) =>
        event.type === 'counter' &&
        event.name === 'natsail.buffer.signals' &&
        event.attributes?.signal === 'overflow'
    )
    expect(overflowTelemetry).toHaveLength(3)
    expect(overflowTelemetry[0]?.attributes).toEqual({ source: 'core', signal: 'overflow' })

    await lease.close()
    expect(runtime.inspect()).toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
  })

  it('fails with NatsSubscriptionOverflowError, counts every discarded message, and releases its reservation under overflow=close', async () => {
      const connection = await connectToTestNats()
      const telemetryEvents: NatsailTelemetryEvent[] = []
      const runtime = createNatsRuntime({
        connect: async () => connection,
        telemetry: { record: (event) => telemetryEvents.push(event) },
      })
      closeAfterTest.push(() => runtime.close())

      const events: NatsRuntimeEvent[] = []
      void (async () => {
        for await (const event of runtime.events) events.push(event)
      })()

      const subject = uniqueSubject('core.bounded.close')
      const firstStarted = deferred()
      const releaseFirst = deferred()
      const received: string[] = []
      let maxObservedPending = 0

      const lease = runtime.subscribe(
        {
          subject,
          codec: natsCodecs.text,
          maxPending: 3,
          overflow: 'close',
        },
        async (value) => {
          maxObservedPending = Math.max(maxObservedPending, lease.inspect().pending)
          received.push(value)
          firstStarted.resolve()
          await releaseFirst.promise
        }
      )

      await lease.ready
      await connection.flush()

      await runtime.publish(subject, 'm1')
      await firstStarted.promise
      for (let index = 2; index <= 11; index += 1) {
        await runtime.publish(subject, `m${index}`)
      }
      await connection.flush()

      // m2..m4 fill the queue, m5 overflows: m5 and the three cleared messages are dropped.
      // The subscription is gone after m5, so nats.js never hands m6..m11 to it.
      await expect.poll(() => lease.inspect()).toEqual({ pending: 0, dropped: 4 })
      expect(maxObservedPending).toBeLessThanOrEqual(3)

      releaseFirst.resolve()

      let rejection: unknown
      try {
        await lease.closed
      } catch (error) {
        rejection = error
      }
      expect(rejection).toBeInstanceOf(NatsSubscriptionOverflowError)
      expect(rejection).toMatchObject({
        name: 'NatsSubscriptionOverflowError',
        code: 'core-subscription-overflow',
        subject,
        maxPending: 3,
      })
      expect(received).toEqual(['m1'])
      expect(lease.inspect()).toEqual({ pending: 0, dropped: 4 })

      await expect
        .poll(() => runtime.inspect())
        .toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })

      await expect
        .poll(() => events)
        .toContainEqual(
          expect.objectContaining({
            type: 'diagnostic',
            source: 'runtime',
            code: 'core-subscription-overflow',
            level: 'error',
            error: rejection,
            details: { subject, maxPending: 3, overflow: 'close', dropped: 4 },
          })
        )

      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'counter',
          name: 'natsail.buffer.signals',
          value: 1,
          attributes: { source: 'core', signal: 'overflow' },
        })
      )
  })

  it('reports one drop-oldest diagnostic for sustained overload until the queue drains', async () => {
    const connection = await connectToTestNats()
    const telemetryEvents: NatsailTelemetryEvent[] = []
    const runtime = createNatsRuntime({
      connect: async () => connection,
      telemetry: { record: (event) => telemetryEvents.push(event) },
    })
    closeAfterTest.push(() => runtime.close())

    const events: NatsRuntimeEvent[] = []
    void (async () => {
      for await (const event of runtime.events) events.push(event)
    })()

    const subject = uniqueSubject('core.bounded.sustained')
    const received: string[] = []
    let started = deferred<string>()
    let release: (() => void) | undefined
    const lease = runtime.subscribe(
      { subject, codec: natsCodecs.text, maxPending: 2, overflow: 'drop-oldest' },
      async (value) => {
        received.push(value)
        const current = started
        started = deferred<string>()
        await new Promise<void>((resolve) => {
          release = resolve
          current.resolve(value)
        })
      }
    )
    await lease.ready
    await connection.flush()

    let next = started.promise
    await runtime.publish(subject, 'm0')
    await expect(next).resolves.toBe('m0')

    // Each round frees one slot, then publishes two messages, so the queue overflows again
    // without ever draining to zero.
    let sequence = 1
    for (let round = 0; round < 4; round += 1) {
      if (round > 0) {
        next = started.promise
        release!()
        await next
      }
      const count = round === 0 ? 3 : 2
      for (let index = 0; index < count; index += 1) {
        await runtime.publish(subject, `m${sequence}`)
        sequence += 1
      }
      await connection.flush()
      await expect.poll(() => lease.inspect()).toEqual({ pending: 2, dropped: round + 1 })
    }

    // Drain completely, then overflow once more: that is a new episode.
    let drained = received.length + 2
    while (received.length < drained) {
      next = started.promise
      release!()
      await next
    }
    expect(lease.inspect().pending).toBe(0)
    for (let index = 0; index < 3; index += 1) {
      await runtime.publish(subject, `m${sequence}`)
      sequence += 1
    }
    await connection.flush()
    await expect.poll(() => lease.inspect()).toEqual({ pending: 2, dropped: 5 })

    const overflowTelemetry = telemetryEvents.filter(
      (event) => event.type === 'counter' && event.name === 'natsail.buffer.signals'
    )
    expect(overflowTelemetry).toHaveLength(5)
    await expect
      .poll(() =>
        events.filter(
          (event) => event.type === 'diagnostic' && event.code === 'core-subscription-overflow'
        )
      )
      .toHaveLength(2)

    drained = received.length + 2
    while (received.length < drained) {
      next = started.promise
      release!()
      await next
    }
    release!()
    await lease.close()
    expect(
      events.filter(
        (event) => event.type === 'diagnostic' && event.code === 'core-subscription-overflow'
      )
    ).toHaveLength(2)
  })

  it('releases consumed messages instead of keeping them in the queue', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({ connect: async () => connection })
    closeAfterTest.push(() => runtime.close())

    const subject = uniqueSubject('core.bounded.release-consumed')
    const firstStarted = deferred()
    const releaseFirst = deferred()
    const thirdStarted = deferred()
    const releaseThird = deferred()
    let consumed: WeakRef<object> | undefined

    const lease = runtime.subscribe(
      { subject, codec: natsCodecs.text, maxPending: 100, overflow: 'close' },
      async (value, message) => {
        if (value === 'm1') {
          firstStarted.resolve()
          await releaseFirst.promise
        } else if (value === 'm2') {
          consumed = new WeakRef(message)
        } else if (value === 'm3') {
          thirdStarted.resolve()
          await releaseThird.promise
        }
      }
    )
    await lease.ready
    await connection.flush()

    await runtime.publish(subject, 'm1')
    await firstStarted.promise
    for (let index = 2; index <= 10; index += 1) await runtime.publish(subject, `m${index}`)
    await connection.flush()
    await expect.poll(() => lease.inspect().pending).toBe(9)

    // m2 is handled and m3 blocks, so seven unread messages sit behind the consumed m2.
    releaseFirst.resolve()
    await thirdStarted.promise
    expect(lease.inspect().pending).toBe(7)
    try {
      for (let round = 0; round < 5; round += 1) {
        await new Promise((resolve) => setImmediate(resolve))
        collectGarbage()
      }
      expect(consumed?.deref()).toBeUndefined()
    } finally {
      releaseThird.resolve()
      await lease.close()
    }
  })

  it('allocates the queue lazily and keeps order while it grows and compacts', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({ connect: async () => connection })
    closeAfterTest.push(() => runtime.close())

    const subject = uniqueSubject('core.bounded.lazy-queue')
    const received: string[] = []
    const blockAt = new Map([
      ['m1', deferred()],
      ['m6', deferred()],
    ])
    const startedAt = new Map([
      ['m1', deferred()],
      ['m6', deferred()],
    ])

    const heapBefore = process.memoryUsage().heapUsed
    const lease = runtime.subscribe(
      { subject, codec: natsCodecs.text, maxPending: 10_000_000, overflow: 'close' },
      async (value) => {
        received.push(value)
        startedAt.get(value)?.resolve()
        await blockAt.get(value)?.promise
      }
    )
    await lease.ready
    // An eager buffer of 10M slots costs about 80MB before any message arrives.
    expect(process.memoryUsage().heapUsed - heapBefore).toBeLessThan(20_000_000)
    await connection.flush()

    const expected = Array.from({ length: 80 }, (_, index) => `m${index + 1}`)
    await runtime.publish(subject, 'm1')
    await startedAt.get('m1')!.promise
    for (const value of expected.slice(1, 11)) await runtime.publish(subject, value)
    await connection.flush()
    await expect.poll(() => lease.inspect().pending).toBe(10)

    // Consume part of the queue before it grows again, so later pushes follow a compaction.
    blockAt.get('m1')!.resolve()
    await startedAt.get('m6')!.promise
    expect(lease.inspect().pending).toBe(5)
    for (const value of expected.slice(11)) await runtime.publish(subject, value)
    await connection.flush()
    await expect.poll(() => lease.inspect().pending).toBe(74)

    blockAt.get('m6')!.resolve()
    await expect.poll(() => received).toEqual(expected)
    expect(lease.inspect()).toEqual({ pending: 0, dropped: 0 })
    await lease.close()
  })

  it('accounts maxPending against limits.maxBufferedMessages and releases capacity on close', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({
      connect: async () => connection,
      limits: { maxBufferedMessages: 5 },
    })
    closeAfterTest.push(() => runtime.close())

    const events: NatsRuntimeEvent[] = []
    void (async () => {
      for await (const event of runtime.events) events.push(event)
    })()

    const template = defineSubject(`${uniqueSubject('core.bounded.limit')}.{topic}`, natsCodecs.text)
    const first = runtime.subscribe(
      template.subscribe({ topic: 'a' }, { maxPending: 3, overflow: 'drop-oldest' }),
      () => undefined
    )
    await first.ready

    expect(runtime.inspect()).toMatchObject({
      activeResources: 1,
      usedBufferedMessages: 3,
      limits: { maxBufferedMessages: 5 },
    })

    let limitError: unknown
    try {
      runtime.subscribe(
        template.subscribe({ topic: 'b' }, { maxPending: 3, overflow: 'close' }),
        () => undefined
      )
    } catch (error) {
      limitError = error
    }
    expect(limitError).toBeInstanceOf(NatsRuntimeLimitError)
    expect(limitError).toMatchObject({
      code: 'buffered-messages',
      limit: 5,
      used: 3,
      requested: 3,
    })
    expect(runtime.inspect()).toMatchObject({ activeResources: 1, usedBufferedMessages: 3 })

    await expect
      .poll(() => events)
      .toContainEqual(
        expect.objectContaining({
          type: 'diagnostic',
          source: 'runtime',
          code: 'resource-limit-exceeded',
          level: 'warning',
          details: { resource: 'buffered-messages', limit: 5, used: 3, requested: 3 },
        })
      )

    await first.close()
    await expect
      .poll(() => runtime.inspect())
      .toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })

    const second = runtime.subscribe(
      template.subscribe({ topic: 'c' }, { maxPending: 5, overflow: 'close' }),
      () => undefined
    )
    await second.ready
    expect(runtime.inspect()).toMatchObject({ activeResources: 1, usedBufferedMessages: 5 })
    await second.close()
    expect(runtime.inspect()).toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
  })

  it.each(['sync', 'async'] as const)(
    'clears the queue and releases reservation when %s handler throws',
    async (kind) => {
      const connection = await connectToTestNats()
      const runtime = createNatsRuntime({
        connect: async () => connection,
        limits: { maxBufferedMessages: 4 },
      })
      closeAfterTest.push(() => runtime.close())

      const subject = uniqueSubject(`core.bounded.throw.${kind}`)
      const firstStarted = deferred()
      const releaseFirst = deferred()
      const failure = new Error(`handler failed (${kind})`)
      const delivered: string[] = []

      const lease = runtime.subscribe(
        { subject, codec: natsCodecs.text, maxPending: 4, overflow: 'drop-oldest' },
        (value) => {
          delivered.push(value)
          if (value === 'm1') {
            firstStarted.resolve()
            return releaseFirst.promise
          }
          if (value === 'm2') {
            if (kind === 'sync') throw failure
            return Promise.reject(failure)
          }
          return undefined
        }
      )

      await lease.ready
      await connection.flush()

      await runtime.publish(subject, 'm1')
      await firstStarted.promise
      await runtime.publish(subject, 'm2')
      await runtime.publish(subject, 'm3')
      await runtime.publish(subject, 'm4')
      await connection.flush()

      await expect.poll(() => lease.inspect().pending).toBe(3)
      releaseFirst.resolve()

      await expect(lease.closed).rejects.toBe(failure)
      expect(delivered).toEqual(['m1', 'm2'])
      // m3 and m4 were queued behind the failing handler and never delivered.
      expect(lease.inspect()).toEqual({ pending: 0, dropped: 2 })
      await expect
        .poll(() => runtime.inspect())
        .toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
    }
  )

  it('drains a full queue on graceful runtime.close() and resets reservations', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({
      connect: async () => connection,
      limits: { maxBufferedMessages: 3 },
      shutdownTimeoutMs: 5_000,
    })
    closeAfterTest.push(() => runtime.close())

    const subject = uniqueSubject('core.bounded.graceful-close')
    const firstStarted = deferred()
    const releaseFirst = deferred()
    const processed: string[] = []

    const lease = runtime.subscribe(
      { subject, codec: natsCodecs.text, maxPending: 3, overflow: 'drop-oldest' },
      async (value) => {
        processed.push(value)
        if (value === 'm1') {
          firstStarted.resolve()
          await releaseFirst.promise
        }
      }
    )

    await lease.ready
    await connection.flush()

    await runtime.publish(subject, 'm1')
    await firstStarted.promise
    await runtime.publish(subject, 'm2')
    await runtime.publish(subject, 'm3')
    await runtime.publish(subject, 'm4')
    await connection.flush()
    await expect.poll(() => lease.inspect().pending).toBe(3)

    const closing = runtime.close()
    releaseFirst.resolve()
    await expect(closing).resolves.toBeUndefined()
    await expect(lease.closed).resolves.toBeUndefined()
    expect(processed).toEqual(['m1', 'm2', 'm3', 'm4'])
    expect(lease.inspect()).toEqual({ pending: 0, dropped: 0 })
    expect(runtime.inspect()).toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
  })

  it('aborts a blocked handler with full queue on shutdownTimeoutMs expiry and releases reservations', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({
      connect: async () => connection,
      limits: { maxBufferedMessages: 2 },
      shutdownTimeoutMs: 40,
    })
    closeAfterTest.push(() => connection.close())

    const subject = uniqueSubject('core.bounded.timeout-close')
    const started = deferred()
    let handlerSignal: AbortSignal | undefined

    const lease = runtime.subscribe(
      { subject, codec: natsCodecs.text, maxPending: 2, overflow: 'drop-oldest' },
      async (_value, _message, context) => {
        handlerSignal = context.signal
        started.resolve()
        await new Promise<void>((resolve) => {
          if (context.signal.aborted) {
            resolve()
            return
          }
          context.signal.addEventListener('abort', () => resolve(), { once: true })
        })
      }
    )

    await lease.ready
    await connection.flush()

    await runtime.publish(subject, 'm1')
    await started.promise
    await runtime.publish(subject, 'm2')
    await runtime.publish(subject, 'm3')
    await connection.flush()
    await expect.poll(() => lease.inspect().pending).toBe(2)

    await expect(runtime.close()).rejects.toBeInstanceOf(NatsRuntimeShutdownTimeoutError)
    expect(handlerSignal?.aborted).toBe(true)
    await expect(lease.closed).rejects.toBeInstanceOf(NatsRuntimeShutdownTimeoutError)
    expect(lease.inspect()).toEqual({ pending: 0, dropped: 2 })
    await expect
      .poll(() => runtime.inspect())
      .toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
  })

  it('drains queued messages on lease.close() and cancels buffered delivery on signal.abort()', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({
      connect: async () => connection,
      limits: { maxBufferedMessages: 4 },
    })
    closeAfterTest.push(() => runtime.close())

    // 1. lease.close() while handler in flight drains remaining ring buffer messages.
    const drainSubject = uniqueSubject('core.bounded.lease-close')
    const drainStarted = deferred()
    const releaseDrain = deferred()
    const drainedValues: string[] = []
    const drainLease = runtime.subscribe(
      { subject: drainSubject, codec: natsCodecs.text, maxPending: 2, overflow: 'drop-oldest' },
      async (value) => {
        drainedValues.push(value)
        if (value === 'd1') {
          drainStarted.resolve()
          await releaseDrain.promise
        }
      }
    )

    await drainLease.ready
    await connection.flush()
    await runtime.publish(drainSubject, 'd1')
    await drainStarted.promise
    await runtime.publish(drainSubject, 'd2')
    await runtime.publish(drainSubject, 'd3')
    await connection.flush()
    await expect.poll(() => drainLease.inspect().pending).toBe(2)

    const closingLease = drainLease.close()
    releaseDrain.resolve()
    await closingLease
    expect(drainedValues).toEqual(['d1', 'd2', 'd3'])
    expect(runtime.inspect()).toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })

    // 2. options.signal.abort() while handler in flight discards queued messages and rejects closed.
    const abortSubject = uniqueSubject('core.bounded.signal-abort')
    const controller = new AbortController()
    const abortReason = new Error('caller cancelled bounded subscription')
    const abortStarted = deferred()
    const releaseAbort = deferred()
    const abortedValues: string[] = []

    const abortLease = runtime.subscribe(
      {
        subject: abortSubject,
        codec: natsCodecs.text,
        maxPending: 2,
        overflow: 'drop-oldest',
        signal: controller.signal,
      },
      async (value) => {
        abortedValues.push(value)
        abortStarted.resolve()
        await releaseAbort.promise
      }
    )

    await abortLease.ready
    await connection.flush()
    await runtime.publish(abortSubject, 'a1')
    await abortStarted.promise
    await runtime.publish(abortSubject, 'a2')
    await runtime.publish(abortSubject, 'a3')
    await connection.flush()
    await expect.poll(() => abortLease.inspect().pending).toBe(2)

    controller.abort(abortReason)
    releaseAbort.resolve()
    await expect(abortLease.closed).rejects.toBe(abortReason)
    expect(abortedValues).toEqual(['a1'])
    expect(abortLease.inspect()).toEqual({ pending: 0, dropped: 2 })
    await expect
      .poll(() => runtime.inspect())
      .toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
  })

  it('rejects invalid maxPending and overflow options synchronously without reserving capacity', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({
      connect: async () => connection,
      limits: { maxBufferedMessages: 10 },
    })
    closeAfterTest.push(() => runtime.close())

    const subject = uniqueSubject('core.bounded.invalid')
    for (const maxPending of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() =>
        runtime.subscribe({ subject, codec: natsCodecs.text, maxPending }, () => undefined)
      ).toThrow(RangeError)
    }

    expect(() =>
      runtime.subscribe(
        { subject, codec: natsCodecs.text, overflow: 'drop-oldest' },
        () => undefined
      )
    ).toThrow(TypeError)

    expect(() =>
      runtime.subscribe({ subject, codec: natsCodecs.text, maxPending: 2 }, () => undefined)
    ).toThrow('NATS subscription maxPending and overflow must be set together')

    expect(() =>
      runtime.subscribe(
        {
          subject,
          codec: natsCodecs.text,
          maxPending: 2,
          overflow: 'drop-newest' as never,
        },
        () => undefined
      )
    ).toThrow(TypeError)

    expect(runtime.inspect()).toMatchObject({ activeResources: 0, usedBufferedMessages: 0 })
  })
})
