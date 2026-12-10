import { createElement } from 'react'
import { createRoot } from 'react-dom/client'

import {
  BrowserBrokerError,
  createBrowserBrokerClient,
  createSharedWorkerConnector,
  type BrowserBrokerDelivery,
  type BrowserBrokerStats,
} from '@natsail/browser-broker'
import { createNatsRuntime } from '@natsail/core'
import { NatsProvider, useNatsSession } from '@natsail/react'
import { createSessionRegistry, type SessionSource } from '@natsail/session'
import workerUrl from './nats-shared-worker.ts?sharedworker&url'

const encoder = new TextEncoder()
const decoder = new TextDecoder()
let hidden = false
// Playwright cannot hide one tab of a visible window, so the page reports the state a tab switch would.
Object.defineProperty(document, 'visibilityState', {
  configurable: true,
  get: () => (hidden ? 'hidden' : 'visible'),
})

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
  const key = new URLSearchParams(location.search).get('source') ?? 'acceptance-events'
  const brokerSource = client.createSource({
    key,
    contract: key.startsWith('jetstream:') ? 'jetstream-text:v1' : 'core-text:v1',
  })
  // Every delivery this tab's sessions applied, across every lease.
  const delivered: string[] = []
  const source: SessionSource<BrowserBrokerDelivery> = (accept) =>
    brokerSource(async (delivery) => {
      delivered.push(decoder.decode(delivery.data))
      await accept(delivery)
    })
  // Tabs reach NATS only through the broker; the provider runtime is never connected.
  const runtime = createNatsRuntime({
    connect: () => Promise.reject(new Error('This tab reaches NATS through the browser broker')),
  })

  function Events() {
    const snapshot = useNatsSession(key, source, { notifications: 'immediate' })
    const value =
      snapshot.error instanceof BrowserBrokerError
        ? snapshot.error.code
        : snapshot.value
          ? decoder.decode(snapshot.value.data)
          : ''
    return createElement('output', null, `${snapshot.phase}:${value}`)
  }

  const sessions = createSessionRegistry()
  createRoot(document.getElementById('root')!).render(
    createElement(
      NatsProvider,
      { runtime, sessions, pauseWhenHidden: { afterMs: 100 } },
      createElement(Events)
    )
  )

  window.natsailPausedSession = {
    setHidden: (next) => {
      hidden = next
      document.dispatchEvent(new Event('visibilitychange'))
    },
    publish: (value) => client.publish('publish-acceptance-event', encoder.encode(value)),
    stats: () => client.stats(),
    sessionPhase: () => sessions.inspect().sessions[0]?.phase ?? 'released',
    delivered: () => [...delivered],
  }
  document.documentElement.dataset.natsailPausedSessionReady = 'true'
})()

declare global {
  interface Window {
    natsailPausedSession: {
      setHidden(hidden: boolean): void
      publish(value: string): Promise<void>
      stats(): Promise<BrowserBrokerStats>
      /** The tab registry's session phase; `live` once the worker source is ready. */
      sessionPhase(): string
      delivered(): string[]
    }
  }
}
