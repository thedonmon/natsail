import { afterEach, describe, expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'

import { connectToTestNats, uniqueSubject } from './helpers.js'

// The `gc` vitest project starts this file's worker with --expose-gc.
const collectGarbage = (): void => {
  if (typeof globalThis.gc !== 'function') {
    throw new Error('Run *.gc.test.ts files through the vitest gc project (--expose-gc)')
  }
  globalThis.gc()
}

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  const promise = new Promise<T>((done) => {
    resolve = done
  })
  return { promise, resolve }
}

describe('Core NATS bounded subscription memory', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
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
      expect(consumed).toBeDefined()
      expect(consumed!.deref()).toBeUndefined()
    } finally {
      releaseThird.resolve()
      await lease.close()
    }
  })
})
