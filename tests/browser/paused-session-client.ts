import { createElement } from 'react'
import { createRoot } from 'react-dom/client'

import {
  BrowserBrokerResumeRequiredError,
  createBrowserBrokerClient,
  createSharedWorkerConnector,
  type BrowserBrokerCursor,
  type BrowserBrokerDelivery,
  type BrowserBrokerStats,
} from '@natsail/browser-broker'
import { createNatsRuntime } from '@natsail/core'
import { NatsProvider, useNatsSession } from '@natsail/react'
import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  defineSession,
  type CursorSessionSource,
  type ResumableReducedState,
} from '@natsail/session'
import workerUrl from './nats-shared-worker.ts?sharedworker&url'

const encoder = new TextEncoder()
const decoder = new TextDecoder()
let hidden = false
// Playwright cannot hide one tab of a visible window, so the page reports the state a tab switch would.
Object.defineProperty(document, 'visibilityState', {
  configurable: true,
  get: () => (hidden ? 'hidden' : 'visible'),
})

type Chat = ResumableReducedState<string[], BrowserBrokerCursor>

void (async () => {
  const client = await createBrowserBrokerClient({
    identity: { tenant: 'browser-acceptance', authenticationContext: 'anonymous-v1' },
    credentials: () => ({ revision: 1, bytes: new Uint8Array(0) }),
    connect: createSharedWorkerConnector(workerUrl, {
      name: 'natsail-browser-broker-acceptance',
    }),
    strict: true,
    heartbeatIntervalMs: 250,
    requestTimeoutMs: 2_000,
  })
  // Tabs reach NATS only through the broker; the provider runtime is never connected.
  const runtime = createNatsRuntime({
    connect: () => Promise.reject(new Error('This tab reaches NATS through the browser broker')),
  })
  // `?stream=<name>` shows a chat folded from a JetStream source, kept while hidden or unmounted.
  const stream = new URLSearchParams(location.search).get('stream')
  const sessions = createSessionRegistry(stream ? { retain: {} } : {})

  const coreSource = client.createSource({ key: 'acceptance-events', contract: 'core-text:v1' })
  function CoreEvents() {
    const snapshot = useNatsSession('acceptance-events', coreSource, { notifications: 'immediate' })
    const value = snapshot.value ? decoder.decode(snapshot.value.data) : ''
    return createElement('output', null, `${snapshot.phase}:${value}`)
  }

  const starts: Array<'start' | number> = []
  const published: Array<{ phase: Chat['phase']; data: string[] }> = []
  const key = `jetstream:${stream}`
  const brokered = client.createSource({ key, contract: 'jetstream-text:v1' })
  const recordedStarts: CursorSessionSource<BrowserBrokerDelivery, BrowserBrokerCursor> = (
    accept,
    start
  ) => {
    starts.push(start === 'start' ? 'start' : start.after.sequence)
    return brokered(accept, start)
  }
  const reduced = createResumableReducingSessionSource(recordedStarts, {
    initial: () => [] as string[],
    reduce: (state, delivery) => [...state, decoder.decode(delivery.data)],
    cursor: (delivery) => delivery.cursor,
    cursorLost: (error) => error instanceof BrowserBrokerResumeRequiredError,
  })
  const recordedValues: typeof reduced = (accept, checkpoint) =>
    reduced(async (value) => {
      published.push({ phase: value.phase, data: value.data })
      await accept(value)
    }, checkpoint)
  const chat = defineSession({ key, contract: 'jetstream-chat:v1', source: recordedValues })

  function ChatEvents() {
    const snapshot = useNatsSession(chat, { notifications: 'immediate' })
    const value = snapshot.value ? `${snapshot.value.phase}:${snapshot.value.data.join(',')}` : ''
    return createElement('output', null, `${snapshot.phase}:${value}`)
  }

  const root = createRoot(document.getElementById('root')!)
  const render = (mounted: boolean) =>
    root.render(
      createElement(
        NatsProvider,
        { runtime, sessions, pauseWhenHidden: { afterMs: 100 } },
        mounted ? createElement(stream ? ChatEvents : CoreEvents) : null
      )
    )
  render(true)

  window.natsailPausedSession = {
    setHidden: (next) => {
      hidden = next
      document.dispatchEvent(new Event('visibilitychange'))
    },
    setMounted: render,
    publish: (value) => client.publish('publish-acceptance-event', encoder.encode(value)),
    stats: () => client.stats(),
    sessionPhase: () => sessions.inspect().sessions[0]?.phase ?? 'released',
    starts: () => [...starts],
    published: () => [...published],
  }
  document.documentElement.dataset.natsailPausedSessionReady = 'true'
})()

declare global {
  interface Window {
    natsailPausedSession: {
      setHidden(hidden: boolean): void
      setMounted(mounted: boolean): void
      publish(value: string): Promise<void>
      stats(): Promise<BrowserBrokerStats>
      /** The tab registry's session phase; `live` once the worker source is ready. */
      sessionPhase(): string
      /** How each chat lease started: `'start'`, or the stream sequence it resumed after. */
      starts(): Array<'start' | number>
      /** Every chat value the session published, in order. */
      published(): Array<{ phase: 'replaying' | 'resuming' | 'live'; data: string[] }>
    }
  }
}
