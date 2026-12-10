import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { IDBFactory } from 'fake-indexeddb'
// @ts-expect-error jsdom ships without type declarations and the workspace does not add them.
import { JSDOM as UntypedJSDOM } from 'jsdom'
import { createElement } from 'react'
import { afterEach, expect, it, vi } from 'vitest'

import { createIndexedDbCheckpointStore } from '@natsail/checkpoints'
import { createNatsRuntime, natsCodecs } from '@natsail/core'
import {
  createJetStreamSessionSource,
  defineReducingJetStreamSession,
  type JetStreamDelivery,
} from '@natsail/jetstream'
import { useNatsJetStreamReducer, useNatsSession } from '@natsail/react'
import { createSessionRegistry, type SessionSource } from '@natsail/session'

import { renderInProvider, setPageVisibility } from '../fixtures/fakes'
import { connectToTestNats, uniqueSubject } from './helpers.js'

// The jsdom test environment swaps typed-array globals that nats.js JetStream API calls check,
// so this file runs in Node and installs only the DOM that React and visibility need.
const JSDOM = UntypedJSDOM as new (html: string) => { window: Window & typeof globalThis }
const dom = new JSDOM('<!doctype html><html><body></body></html>')
const domGlobals = ['window', 'document', 'navigator', 'Node', 'HTMLElement', 'HTMLIFrameElement', 'Event'] as const
for (const name of domGlobals) {
  Object.defineProperty(globalThis, name, {
    configurable: true,
    writable: true,
    value: dom.window[name],
  })
}

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true })
  await Promise.allSettled(cleanups.splice(0).map((cleanup) => cleanup()))
  setPageVisibility('visible')
  vi.unstubAllGlobals()
})

async function streamFixture(prefix: string) {
  const admin = await connectToTestNats()
  const manager = await jetstreamManager(admin)
  const client = jetstream(admin)
  const stream = `VISIBILITY_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
  const subject = uniqueSubject(prefix)
  await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
  const runtime = createNatsRuntime({ connect: () => connectToTestNats() })
  const sessions = createSessionRegistry()
  cleanups.push(async () => {
    await sessions.close().catch(() => undefined)
    await runtime.close().catch(() => undefined)
    await manager.streams.delete(stream).catch(() => undefined)
    await admin.drain()
  })
  const publish = async (...values: string[]) => {
    for (const value of values) await client.publish(subject, value)
  }
  return { publish, runtime, sessions, stream, subject }
}

async function hideLongerThan(afterMs: number) {
  setPageVisibility('hidden')
  await new Promise((resolve) => setTimeout(resolve, afterMs + 50))
}

it('resumes a checkpointed JetStream session after a hidden page without a gap or a repeat', async () => {
  vi.stubGlobal('indexedDB', new IDBFactory())
  const { publish, runtime, sessions, stream, subject } = await streamFixture('react.hidden.resume')
  const store = createIndexedDbCheckpointStore({ databaseName: `natsail-${crypto.randomUUID()}` })
  const jetStreamSource = createJetStreamSessionSource(runtime, {
    stream,
    filter: subject,
    start: 'all',
    codec: natsCodecs.text,
    resume: { key: 'conversation', store },
  })
  // Every delivery the registry session accepts, across every physical source it opens.
  const accepted: number[] = []
  const source: SessionSource<JetStreamDelivery<string>> = (accept) =>
    jetStreamSource(async (delivery) => {
      accepted.push(delivery.cursor.sequence)
      await accept(delivery)
    })

  function Conversation() {
    const snapshot = useNatsSession('conversation', source)
    return createElement('output', null, `${snapshot.phase}:${snapshot.value?.value ?? ''}`)
  }

  const view = await renderInProvider(createElement(Conversation), {
    runtime,
    sessions,
    pauseWhenHidden: { afterMs: 50 },
  })
  cleanups.unshift(() => view.unmount())
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: false })

  await publish('m1', 'm2', 'm3')
  await expect.poll(() => view.container.textContent).toBe('live:m3')

  await hideLongerThan(50)
  // The released handle was the only reference, so the physical consumer closed.
  expect(sessions.inspect().activeSessions).toBe(0)
  await publish('m4', 'm5', 'm6')
  await new Promise((resolve) => setTimeout(resolve, 100))
  expect(view.container.textContent).toBe('live:m3')
  expect(accepted).toEqual([1, 2, 3])

  setPageVisibility('visible')
  await expect.poll(() => view.container.textContent).toBe('live:m6')
  expect(accepted).toEqual([1, 2, 3, 4, 5, 6])
})

it('keeps a reducer state on screen while hidden and returns with every delivery reduced once', async () => {
  const { publish, runtime, sessions, stream, subject } = await streamFixture('react.hidden.reducer')
  const definition = defineReducingJetStreamSession(
    runtime,
    'conversation-state',
    { stream, filter: subject, start: 'all', codec: natsCodecs.text },
    {
      scope: 'messages:v1',
      initial: (): readonly string[] => [],
      reduce: (state, delivery) => [...state, delivery.value],
    }
  )
  const rendered: string[] = []

  function Conversation() {
    const snapshot = useNatsJetStreamReducer(definition, { notifications: 'immediate' })
    const text = `${snapshot.value?.phase ?? ''}:${snapshot.value?.data.join(',') ?? ''}`
    rendered.push(text)
    return createElement('output', null, text)
  }

  await publish('m1', 'm2')
  const view = await renderInProvider(createElement(Conversation), {
    runtime,
    sessions,
    pauseWhenHidden: { afterMs: 50 },
  })
  cleanups.unshift(() => view.unmount())
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: false })
  await expect.poll(() => view.container.textContent).toBe('live:m1,m2')

  await hideLongerThan(50)
  expect(sessions.inspect().activeSessions).toBe(0)
  await publish('m3')
  rendered.length = 0

  setPageVisibility('visible')
  await expect.poll(() => view.container.textContent).toBe('live:m1,m2,m3')
  // The rebuilt session replays from the start into fresh state; the old state stays on screen
  // until it catches up, so the empty replaying state never renders.
  expect([...new Set(rendered)]).toEqual(['live:m1,m2', 'live:m1,m2,m3'])
})
