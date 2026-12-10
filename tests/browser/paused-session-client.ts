import { createElement } from 'react'
import { createRoot } from 'react-dom/client'

import {
  createBrowserBrokerClient,
  createSharedWorkerConnector,
  type BrowserBrokerStats,
} from '@natsail/browser-broker'
import { createNatsRuntime } from '@natsail/core'
import { NatsProvider, useNatsSession } from '@natsail/react'
import { createSessionRegistry } from '@natsail/session'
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
  const source = client.createSource({ key: 'acceptance-events', contract: 'core-text:v1' })
  // Tabs reach NATS only through the broker; the provider runtime is never connected.
  const runtime = createNatsRuntime({
    connect: () => Promise.reject(new Error('This tab reaches NATS through the browser broker')),
  })

  function Events() {
    const snapshot = useNatsSession('acceptance-events', source, { notifications: 'immediate' })
    const value = snapshot.value ? decoder.decode(snapshot.value.data) : ''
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
    }
  }
}
