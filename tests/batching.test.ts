import { describe, expect, it, vi } from 'vitest'

import {
  createNatsailBatcher,
  createNatsailBatchWindow,
  createNatsailTelemetryReporter,
  createNatsailWorkController,
  NatsailBatchItemTooLargeError,
  type NatsailBatchPolicy,
  type NatsailScheduler,
  type NatsailTelemetryEvent,
} from '@natsail/core'

import { ManualScheduler } from './fixtures/fakes'

describe('shared batching and cooperative work', () => {
  it('flushes by count and preserves serial application order', async () => {
    const applied: number[][] = []
    const batcher = createNatsailBatcher<number>({ maxItems: 2 }, async (values) => {
      applied.push([...values])
    })
    const first = batcher.add(1)
    const second = batcher.add(2)
    const third = batcher.add(3)
    await Promise.all([first, second])
    await batcher.complete()
    await third
    expect(applied).toEqual([[1, 2], [3]])
  })

  it('flushes by bytes and rejects invalid or oversized measurements', async () => {
    const applied: string[][] = []
    const batcher = createNatsailBatcher(
      { maxBytes: 4, sizeOf: (value: string) => value.length },
      (values) => {
        applied.push([...values])
      }
    )
    const first = batcher.add('aa')
    const second = batcher.add('bb')
    await Promise.all([first, second])
    expect(applied).toEqual([['aa', 'bb']])
    await expect(batcher.add('12345')).rejects.toMatchObject({
      name: 'NatsailBatchItemTooLargeError',
    })

    const invalid = createNatsailBatcher({ maxBytes: 4, sizeOf: () => Number.NaN }, () => undefined)
    await expect(invalid.add('x')).rejects.toThrow('finite non-negative')
    const thrown = createNatsailBatcher(
      {
        maxBytes: 4,
        sizeOf: () => {
          throw new Error('measure failed')
        },
      },
      () => undefined
    )
    await expect(thrown.add('x')).rejects.toThrow('measure failed')
  })

  it('flushes by time and completion without racing the cancelled timer', async () => {
    const scheduler = new ManualScheduler()
    const applied: number[][] = []
    const batcher = createNatsailBatcher<number>(
      { maxItems: 10, maxWaitMs: 5 },
      (values) => {
        applied.push([...values])
      },
      { scheduler }
    )
    const first = batcher.add(1)
    scheduler.advance(5)
    await first
    const second = batcher.add(2)
    await batcher.complete()
    scheduler.advance(5)
    await second
    expect(applied).toEqual([[1], [2]])
  })

  it('keeps time flushes working when a custom scheduler runs its task synchronously', async () => {
    const applied: number[][] = []
    const scheduler: NatsailScheduler = {
      now: () => 0,
      schedule: (task) => {
        task()
        return { cancel: () => undefined }
      },
      yield: async () => undefined,
    }
    const batcher = createNatsailBatcher<number>(
      { maxItems: 10, maxWaitMs: 5 },
      (values) => {
        applied.push([...values])
      },
      { scheduler }
    )
    const settledWithin = (promise: Promise<void>) =>
      Promise.race([
        promise.then(() => 'applied'),
        new Promise((resolve) => setTimeout(() => resolve('stuck'), 50)),
      ])

    expect(await settledWithin(batcher.add(1))).toBe('applied')
    expect(await settledWithin(batcher.add(2))).toBe('applied')
    expect(applied).toEqual([[1], [2]])
  })

  it('drops a pending partial batch on cancellation', async () => {
    const apply = vi.fn()
    const batcher = createNatsailBatcher({ maxItems: 2 }, apply)
    const pending = batcher.add(1)
    batcher.cancel()
    await expect(pending).rejects.toMatchObject({ name: 'NatsailBatchCancelledError' })
    expect(apply).not.toHaveBeenCalled()
  })

  it('yields only after the configured time slice', async () => {
    const scheduler = new ManualScheduler()
    const work = createNatsailWorkController({ yieldAfterMs: 4, scheduler })
    scheduler.advance(100)
    work.reset()
    await work.checkpoint()
    expect(scheduler.yields).toBe(0)
    scheduler.advance(4)
    await work.checkpoint()
    await work.checkpoint()
    expect(scheduler.yields).toBe(1)
    scheduler.advance(4)
    await work.checkpoint()
    expect(scheduler.yields).toBe(2)
  })

  it('reports closed low-cardinality flush and yield signals', async () => {
    const events: NatsailTelemetryEvent[] = []
    const telemetry = createNatsailTelemetryReporter({
      sink: { record: (event) => events.push(event) },
    })
    const scheduler = new ManualScheduler()
    const batcher = createNatsailBatcher({ maxItems: 1 }, () => undefined, {
      scheduler,
      telemetry,
      source: 'session',
    })
    await batcher.add('private-payload')
    const work = createNatsailWorkController({ yieldAfterMs: 1, scheduler }, telemetry, 'session')
    scheduler.advance(1)
    await work.checkpoint()

    expect(events.map((event) => event.name)).toEqual([
      'natsail.batch.flushes',
      'natsail.work.yields',
    ])
    expect(JSON.stringify(events)).not.toContain('private-payload')
  })
})

describe('batch window', () => {
  const sizeOf = (value: string) => value.length

  it('admits values up to exactly maxBytes and reports the byte bound', () => {
    const window = createNatsailBatchWindow({ maxBytes: 4, sizeOf })
    expect(window.admit('abcd')).toBe('append')
    expect(window.full()).toBe('bytes')

    window.reset()
    expect(window.admit('aa')).toBe('append')
    expect(window.full()).toBeUndefined()
    expect(window.admit('bb')).toBe('append')
    expect(window.full()).toBe('bytes')
    expect(window.pending()).toBe(2)
  })

  it('asks for a flush before an overflowing value and keeps that value after the reset', () => {
    const window = createNatsailBatchWindow({ maxBytes: 4, sizeOf })
    window.admit('aa')
    expect(window.admit('bbb')).toBe('flush-then-append')
    expect(window.pending()).toBe(1)

    window.reset()
    expect(window.pending()).toBe(1)
    expect(window.admit('c')).toBe('append')
    expect(window.full()).toBe('bytes')

    window.reset()
    expect(window.pending()).toBe(0)
    expect(window.full()).toBeUndefined()
  })

  it('clears a value waiting on flush-then-append', () => {
    const window = createNatsailBatchWindow({ maxBytes: 4, sizeOf })
    window.admit('aa')
    expect(window.admit('bbb')).toBe('flush-then-append')

    window.clear()
    expect(window.pending()).toBe(0)
    expect(window.admit('cccc')).toBe('append')
    expect(window.full()).toBe('bytes')
    window.clear()
    window.reset()
    expect(window.pending()).toBe(0)
  })

  it('rejects an oversized value or an invalid size without counting it', () => {
    const window = createNatsailBatchWindow({ maxBytes: 4, sizeOf })
    window.admit('aa')
    let oversized: unknown
    try {
      window.admit('12345')
    } catch (error) {
      oversized = error
    }
    expect(oversized).toBeInstanceOf(NatsailBatchItemTooLargeError)
    expect(oversized).toMatchObject({ size: 5, limit: 4 })
    expect(window.pending()).toBe(1)
    expect(window.admit('bb')).toBe('append')
    expect(window.full()).toBe('bytes')

    for (const size of [Number.NaN, -1, Number.POSITIVE_INFINITY]) {
      const invalid = createNatsailBatchWindow({ maxBytes: 4, sizeOf: () => size })
      expect(() => invalid.admit('x')).toThrow('finite non-negative')
      expect(invalid.pending()).toBe(0)
    }
  })

  it('counts items and starts a new count after reset', () => {
    const window = createNatsailBatchWindow<string>({ maxItems: 2, maxWaitMs: 10 })
    window.admit('a')
    expect(window.full()).toBeUndefined()
    window.admit('b')
    expect(window.full()).toBe('count')

    window.reset()
    expect(window.pending()).toBe(0)
    window.admit('c')
    expect(window.full()).toBeUndefined()
  })

  it.each<[string, NatsailBatchPolicy<string>, string]>([
    ['no bound', {}, 'at least one bound'],
    ['zero maxItems', { maxItems: 0 }, 'positive safe integer'],
    ['fractional maxItems', { maxItems: 1.5 }, 'positive safe integer'],
    ['zero maxBytes', { maxBytes: 0, sizeOf }, 'positive safe integer'],
    ['negative maxBytes', { maxBytes: -1, sizeOf }, 'positive safe integer'],
    ['maxBytes without sizeOf', { maxBytes: 10 }, 'requires sizeOf'],
    ['zero maxWaitMs', { maxWaitMs: 0 }, 'positive finite'],
    ['NaN maxWaitMs', { maxWaitMs: Number.NaN }, 'positive finite'],
  ])('rejects a policy with %s', (_case, policy, message) => {
    expect(() => createNatsailBatchWindow(policy)).toThrow(message)
  })
})
