# @natsail/browser-broker

`@natsail/browser-broker` lets same-origin tabs share physical NATSail `SessionSource` leases through a `SharedWorker`. It defines a versioned MessagePort protocol, per-tab delivery bounds, cursor acknowledgements, credential refresh, and explicit lag recovery.

## Worker host

Create the NATS runtime and session registry inside the SharedWorker. The source factory returns a normal NATSail `SessionSource`; two tabs that attach with the same tenant, authentication context, logical key, and contract therefore open one physical source.

```ts
/// <reference lib="webworker" />

import { createBrowserBrokerWorker } from '@natsail/browser-broker'
import { createSessionRegistry } from '@natsail/session'

const sessions = createSessionRegistry()
let runtime: NatsRuntime | undefined
const runtimeForWorker = () => (runtime ??= createRuntime())
const broker = createBrowserBrokerWorker({
  sessions,
  createSource: ({ identity, descriptor, credentials, resumeAfter }) =>
    createApplicationSessionSource({
      runtime: runtimeForWorker(),
      tenant: identity.tenant,
      source: descriptor.key,
      credentials,
      resumeAfter,
    }),
  publish: ({ identity, operation, data, credentials }) =>
    publishAllowedOperation(runtimeForWorker(), { identity, operation, data, credentials }),
  request: ({ identity, operation, data, credentials }) =>
    requestAllowedOperation(runtimeForWorker(), { identity, operation, data, credentials }),
  closeIdleResources: async () => {
    const active = runtime
    runtime = undefined
    await active?.close()
  },
  maxTabQueueItems: 256,
  maxTabQueueBytes: 1024 * 1024,
  maxRetainedItems: 1024,
  maxRetainedBytes: 4 * 1024 * 1024,
  idleTeardownMs: 250,
})

self.onconnect = (event) => broker.connect(event.ports[0]!)
```

Defaults: `maxTabQueueItems` 256, `maxTabQueueBytes` 1 MiB, `maxRetainedItems` 1,024, `maxRetainedBytes` 4 MiB, `maxBatchItems` 64, `maxBatchBytes` 256 KiB, `idleTeardownMs` 0, `clientTimeoutMs` 30 s, `sweepIntervalMs` 10 s. The client defaults to a 10 s `heartbeatIntervalMs` and a 5 s `requestTimeoutMs`.

`BrowserBrokerDelivery.data` is encoded bytes. A JetStream source should also supply its stream cursor. The broker retains a bounded source log and keeps at most one transferred batch in flight per tab subscription. It copies each tab's batch into transferable `ArrayBuffer` values, then waits for an acknowledgement before sending another batch.

## Tab client

Credentials originate in the tab. Load them from the application's authenticated bootstrap state, send them during `hello`, and call `refreshCredentials()` after rotating them. Do not put credentials in a worker URL, source key, local storage, telemetry attribute, or diagnostic string.

```ts
import { createBrowserBrokerClient, createSharedWorkerConnector } from '@natsail/browser-broker'

const client = await createBrowserBrokerClient({
  identity: {
    tenant: authenticatedTenantId,
    authenticationContext: 'interactive-user-v1',
  },
  credentials: () => credentialStore.current(),
  // Keep the constructor and static URL together so Vite and similar bundlers
  // compile the worker as a module entry.
  connect: () =>
    new SharedWorker(new URL('./nats-worker.ts', import.meta.url), {
      name: 'application-nats',
      type: 'module',
    }).port,
  strict: true,
})

const source = client.createSource({
  key: 'conversation-feed',
  contract: 'conversation-events:v1',
})

const handle = sessions.acquire({
  key: 'conversation-feed',
  contract: 'browser-broker:conversation-events:v1',
  source,
})

await client.publish('send-message', encodedMessage)
const reply = await client.request('lookup-message', encodedQuery)
```

Tenant and authentication context are immutable for a connected port and form part of physical source identity. Credentials do not: they have a monotonic revision and can be refreshed without changing logical identity. A conflicting contract for an active identity fails with `code: 'contract-mismatch'` instead of creating a second physical source.

`publish()` and `request()` accept application operation names and encoded bytes. Worker callbacks map those names to authorized NATS subjects or services for the supplied identity; don't pass arbitrary tab strings directly to NATS. Request replies return encoded `Uint8Array` values through a transferable buffer.

A timeout or worker replacement can reject a publish or request after the worker has started it. The client does not automatically replay these ambiguous operations. Use application idempotency keys or deduplication before retrying work that must run at most once.

## Lag and restart behavior

Queue limits apply independently to each tab and include its pending items plus its one in-flight batch. If either its item or encoded-byte limit is exceeded, only that tab receives `resume-required` with reason `lagged`; the broker never silently drops a reliable delivery. Recreate the application session from its last accepted cursor. Other tabs continue normally.

`client.reconnect()` opens a replacement worker port, repeats credential bootstrap, and reattaches every active source after the last cursor it applied. One source-specific reattach failure closes only that lease; transport/bootstrap failures close every lease because no replacement worker is usable. Message decoding or source failures remain explicit. The client also attempts this path after a MessagePort `messageerror`. The worker heartbeat sweep releases references for tabs that stop responding.

If source attachment or a tab's downstream handler fails, the client detaches that subscription instead of leaving an unacknowledged host reference behind. Credential updates notify every listener with a separate byte copy. If any listener rejects the revision, the broker invalidates only that tenant/auth identity and leaves other identities live.

SharedWorker is not available in every browser or embedding mode. Non-strict applications can supply an explicit tab-local fallback that uses the same protocol and SessionSource contract:

```ts
const client = await createBrowserBrokerClient({
  identity,
  credentials,
  connect: createSharedWorkerConnector(workerUrl),
  fallback: createTabLocalBrokerConnector(() =>
    createBrowserBrokerWorker({ sessions: tabSessions, createSource: createTabSource })
  ),
})
```

Use `strict: true` when opening a separate per-tab runtime would violate connection, consumer, or cost limits.

## Leaving and returning

`client.createSource()` returns a `CursorSessionSource<BrowserBrokerDelivery, BrowserBrokerCursor>`. Each lease starts from the source's start, or after a cursor one of its deliveries carried: `source(accept, { after: cursor })`. Called with only `accept`, a lease starts from the start, so a plain `defineSession()` works as before. The source keeps no cursor between leases. Keep the cursor with the state built from the deliveries, in a session registry with `retain`, so a tab that hides or unmounts a chat continues from its own state when it returns:

```ts
import { BrowserBrokerResumeRequiredError } from '@natsail/browser-broker'
import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  defineSession,
} from '@natsail/session'

const sessions = createSessionRegistry({ retain: { maxEntries: 8 } })

const chat = defineSession({
  key: 'chat:123',
  contract: 'chat-messages:v1',
  source: createResumableReducingSessionSource(
    client.createSource({ key: 'chat:123', contract: 'chat-messages:v1' }),
    {
      initial: () => [] as ChatMessage[],
      reduce: (messages, delivery) => [...messages, decodeMessage(delivery.data)],
      cursor: (delivery) => delivery.cursor,
      cursorLost: (error) => error instanceof BrowserBrokerResumeRequiredError,
    }
  ),
})
```

When a lease attaches, the worker serves it from the physical source other tabs share if that source's retained log holds everything the lease needs: the entries after its cursor, or, for a lease from the start, every entry the source delivered since it opened from its own start. Otherwise the worker opens a private physical source for that lease alone, calling `createSource` with the cursor as `resumeAfter`, or without one for a lease from the start. No other tab can attach to a private source, and it closes when its lease detaches. When no physical source exists, the first lease opens the shared one with its `resumeAfter`. A source without cursors, such as a Core subscription, has nothing to reopen from, so a lease from the start joins it live when its log is incomplete.

A lease is ready, and `createResumableReducingSessionSource()` publishes `live`, only after the tab applied and acknowledged every batch the worker queued for it before the physical source was ready. A source should become ready once it has delivered its backlog. For a JetStream source, resolve `ready` with the lease's `caughtUp`.

When `createSource` cannot continue after `resumeAfter`, for example because stream retention removed that sequence, its source should fail with `BrowserBrokerResumeRequiredError`. The worker then sends `resume-required` to that source's tabs, each lease fails with `BrowserBrokerResumeRequiredError`, and the resumable reducer rebuilds once from the start:

```ts
createSource: ({ descriptor, resumeAfter }) => {
  const source = createJetStreamSessionSource(runtime, {
    ...streamOptionsFor(descriptor),
    start: 'all',
    // A store whose load() returns `resumeAfter` as the checkpoint.
    resume: { key: descriptor.key, store: checkpointFrom(resumeAfter) },
  })
  const resumeRequired = (error: unknown): never => {
    throw error instanceof JetStreamResumeError && error.code === 'retention-gap'
      ? new BrowserBrokerResumeRequiredError(resumeAfter)
      : error
  }
  return (accept) => {
    const lease = source((delivery) => accept({ data: delivery.value, cursor: delivery.cursor }))
    return {
      ready: lease.caughtUp.then(() => undefined, resumeRequired),
      closed: lease.closed.catch(resumeRequired),
      close: () => lease.close(),
    }
  }
}
```

A private source is a second physical subscription, and it replays everything after the cursor into the tab queue. Size `maxRetainedItems` so the shared log covers how long tabs usually stay hidden, and keep the tab queue limits above the backlog a returning tab can have.

## Protocol v1

Every message carries `protocol: 'natsail.browser-broker'` and `version: 1`. Tab commands are `hello`, `attach`, `detach`, `ack`, `refresh-credentials`, `publish`, `request`, `restart`, `stats`, `heartbeat`, and `close`. Each `attach` includes a required `reattach` boolean and an optional `resumeAfter` cursor. Every attach, including a reattach after worker replacement, is served from the retained log when it holds everything after `resumeAfter`, and from a private source otherwise. The worker sends the `live` state only after the tab acknowledged every batch queued before the source was ready. Worker messages are `result`, `state`, and `batch`. Both sides validate every message. The worker answers a malformed command with `invalid-command`, or `protocol-version` for another protocol version, and keeps serving the port; a command without a positive integer `requestId` gets no answer. The client fails every lease on its port with `invalid-state`, or `protocol-version`, when the worker sends a malformed message, rejects a malformed `stats()` result with `invalid-state`, and stays usable for new leases and requests.

The protocol is same-origin transport, not authorization. The worker source factory must still enforce the authenticated tenant's allowed source mapping. Never accept an arbitrary NATS subject, stream, or consumer name from an untrusted page.

## Telemetry

Pass a Core `NatsailTelemetrySink` as `telemetry` to the worker and the client. Without a sink the worker does no telemetry work. The package reports active tabs, physical sources, caller-reported upstream connections, aggregate queue item/byte depth, lag, fallback, source restart, connection reconnect, and worker replacement. Attributes contain only stable action/source dimensions; tenant IDs, auth contexts, credentials, source keys, contracts, stream names, and cursors are excluded.

Call `broker.reportConnection('opened' | 'reconnected' | 'closed')` from the upstream connection lifecycle to populate physical-connection telemetry accurately. Use `closeIdleResources` to close and reset the worker runtime after the final physical source or broker host closes; later work waits for cleanup before the application recreates it.

## Scope

This package is for same-origin browser tabs. It does not implement a remote gateway or Cloudflare Durable Object protocol.
