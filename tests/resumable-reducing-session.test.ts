import { expect, it } from 'vitest'

import {
  createResumableReducingSessionSource,
  type ResumableReducedState,
  type SessionSourceStart,
} from '@natsail/session'

class CursorLostError extends Error {}

interface Delivery {
  readonly sequence: number
}

/** Each lease records where it started; the test delivers to, readies, or fails the newest one. */
function resumableSource() {
  const leases: Array<{
    start: SessionSourceStart<number>
    accept: (value: Delivery) => Promise<void>
    ready(): void
    fail(error: unknown): void
  }> = []
  const source = (accept: (value: Delivery) => Promise<void>, start: SessionSourceStart<number>) => {
    let ready!: () => void
    let failReady!: (error: unknown) => void
    let failClosed!: (error: unknown) => void
    const readyPromise = new Promise<void>((resolve, reject) => {
      ready = resolve
      failReady = reject
    })
    const closed = new Promise<void>((_, reject) => {
      failClosed = reject
    })
    void readyPromise.catch(() => undefined)
    void closed.catch(() => undefined)
    leases.push({
      start,
      accept,
      ready,
      fail: (error) => {
        failReady(error)
        failClosed(error)
      },
    })
    return { ready: readyPromise, closed, close: async () => undefined }
  }
  const newest = () => leases.at(-1)!
  const deliver = async (...sequences: number[]) => {
    for (const sequence of sequences) await newest().accept({ sequence })
  }
  return { source, leases, newest, deliver }
}

function sequences() {
  const upstream = resumableSource()
  const reduced = createResumableReducingSessionSource(upstream.source, {
    initial: (): readonly number[] => [],
    reduce: (state, delivery: Delivery) => [...state, delivery.sequence],
    cursor: (delivery) => delivery.sequence,
    cursorLost: (error) => error instanceof CursorLostError,
  })
  const open = () => {
    const published: ResumableReducedState<readonly number[], number>[] = []
    const lease = reduced(async (value) => void published.push(value))
    return { lease, published }
  }
  return { upstream, open }
}

it('resumes a later lease from the paired state after the paired cursor', async () => {
  const { upstream, open } = sequences()
  const first = open()
  upstream.newest().ready()
  await first.lease.ready
  await upstream.deliver(1, 2, 3)
  await first.lease.close()

  const second = open()
  expect(upstream.newest().start).toEqual({ after: 3 })
  upstream.newest().ready()
  await second.lease.ready
  await upstream.deliver(4)

  expect(upstream.leases.map((lease) => lease.start)).toEqual(['start', { after: 3 }])
  expect(second.published.map(({ phase, data }) => ({ phase, data }))).toEqual([
    { phase: 'replaying', data: [1, 2, 3] },
    { phase: 'live', data: [1, 2, 3] },
    { phase: 'live', data: [1, 2, 3, 4] },
  ])
})

it('rebuilds from the initial state with a full replay when the resumed cursor is lost', async () => {
  const { upstream, open } = sequences()
  const first = open()
  upstream.newest().ready()
  await first.lease.ready
  await upstream.deliver(1, 2)
  await first.lease.close()

  const second = open()
  upstream.newest().fail(new CursorLostError())
  await expect.poll(() => upstream.leases.length).toBe(3)
  expect(upstream.newest().start).toBe('start')
  await upstream.deliver(5, 6)
  upstream.newest().ready()
  await second.lease.ready

  expect(second.published.map(({ phase, data }) => ({ phase, data }))).toEqual([
    { phase: 'replaying', data: [1, 2] },
    { phase: 'replaying', data: [] },
    { phase: 'live', data: [5, 6] },
  ])
  // The rebuilt pair is what the next lease resumes from.
  await second.lease.close()
  open()
  expect(upstream.newest().start).toEqual({ after: 6 })
})

it('fails instead of rebuilding again when a full replay loses its cursor', async () => {
  const { upstream, open } = sequences()
  const first = open()
  upstream.newest().ready()
  await first.lease.ready
  await upstream.deliver(1)
  await first.lease.close()

  const second = open()
  upstream.newest().fail(new CursorLostError())
  await expect.poll(() => upstream.leases.length).toBe(3)
  const lost = new CursorLostError()
  upstream.newest().fail(lost)

  await expect(second.lease.ready).rejects.toBe(lost)
  await expect(second.lease.closed).rejects.toBe(lost)
  expect(upstream.leases).toHaveLength(3)
})
