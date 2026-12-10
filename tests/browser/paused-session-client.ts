import { createElement } from 'react'
import { createRoot } from 'react-dom/client'

import {
  BrowserBrokerError,
  BrowserBrokerResumeRequiredError,
  createBrowserBrokerClient,
  createSharedWorkerConnector,
  type BrowserBrokerDelivery,
  type BrowserBrokerStats,
} from '@natsail/browser-broker'
import { createNatsRuntime } from '@natsail/core'
import { NatsProvider, useNatsSession } from '@natsail/react'
import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  type SessionSource,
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
  const params = new URLSearchParams(location.search)
  const key = params.get('source') ?? 'acceptance-events'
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

  // `?reducer=1` folds every delivery into a list that survives leases with its cursor.
  const reduced = createResumableReducingSessionSource(brokerSource, {
    initial: (): readonly string[] => [],
    reduce: (state, delivery) => [...state, decoder.decode(delivery.data)],
    cursor: (delivery) => delivery.cursor,
    cursorLost: (error) => error instanceof BrowserBrokerResumeRequiredError,
  })
  let reducedState: readonly string[] = []
  const renderedPhases: string[] = []

  function ReducedEvents() {
    const snapshot = useNatsSession(key, reduced, { notifications: 'immediate' })
    const phase = snapshot.value?.phase ?? 'none'
    if (renderedPhases.at(-1) !== phase) renderedPhases.push(phase)
    reducedState = snapshot.value?.data ?? []
    return createElement('output', null, `${phase}:${reducedState.join(',')}`)
  }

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
      createElement(params.get('reducer') === '1' ? ReducedEvents : Events)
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
    reduced: () => [...reducedState],
    renderedPhases: () => [...renderedPhases],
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
      reduced(): string[]
      renderedPhases(): string[]
    }
  }
}
