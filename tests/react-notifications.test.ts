/** @vitest-environment jsdom */

import { act, createElement } from 'react'
import { expect, it, vi } from 'vitest'

import type { NatsailBatchPolicy } from '@natsail/core'
import type { JetStreamStateSnapshot } from '@natsail/jetstream'
import { useNatsJetStreamReducer } from '@natsail/react'
import { defineSession } from '@natsail/session'

import { controllableSource, renderInProvider } from './fixtures/fakes'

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
