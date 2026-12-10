# @natsail/session

`@natsail/session` shares one managed source across keyed consumers. It owns source lifecycle, immutable snapshots, serial reducers, and idle cleanup.

```sh
pnpm add @natsail/core @natsail/session
```

React and RxJS adapters can use the same registry and key. This sharing prevents duplicate source subscriptions.

Prefer a validated definition when more than one caller can acquire a session. The registry rejects a key reused with a different delivery contract instead of silently sharing the wrong source:

```ts
import { defineSession } from '@natsail/session'

const conversation = defineSession({
  key: 'conversation:123',
  contract: 'conversation-events:v2',
  source,
})

const handle = sessions.acquire(conversation)
```

Call `handle.restart()` or `registry.restart(key)` to reopen a terminal source. The session keeps its handle and latest accepted value.

A restart rejects deliveries from the prior source generation. A restart does not occur automatically after an application handler fails.

Graceful session close accepts the draining source's final values until its lease finishes, then marks the snapshot closed. Use `await closeNatsResources({ runtime, sessions })` from `@natsail/session` when disposing both lifetimes. It starts both close operations even if one throws synchronously, so registry cleanup cannot postpone the runtime shutdown deadline. Both rejections are observed; the first failure rejects the helper. See the [lifecycle upgrade notes](https://github.com/thedonmon/natsail/blob/main/docs/UPGRADING-LIFECYCLE.md); explicit cancellation does not promise buffered delivery.

`registry.inspect()` reports active keys, contracts, phases, reference counts, revisions, and idle state. `registry.events` emits lifecycle and reference-count changes so applications can detect leaks and unexpected restarts without reaching into an adapter.

A snapshot listener that throws does not affect the session. The registry reports a `listener-failed` event with the thrown `error`, keeps notifying the other listeners, and still accepts the source delivery.

Each `registry.events` iterator buffers what its reader has not taken yet. Pending `updated` events for one key merge into the latest one, which moves to the newest position; every other event is kept in order, and an update never passes another event for its own key. The buffer holds at most `maxBufferedEvents` events (default 256). When it is full, the oldest event is dropped and the reader next receives an `overflow` event with the `dropped` count, before the retained events. Use `registry.inspect()` to recover current state. Close an abandoned iterator with `return()` or by leaving its `for await` loop. With no iterator open, the registry builds no events.

Pass `telemetry` to `createSessionRegistry()` to report active session and reference gauges plus open, retain, release, restart, and close counters. Session keys and contracts remain available through explicit inspection/events but are never included in default telemetry attributes:

```ts
const sessions = createSessionRegistry({
  idleCloseMs: 250,
  telemetry,
  telemetryAttributes: { service: 'orders-ui' },
})
```

The sink is synchronous and failure-isolated. It should enqueue measurements instead of performing blocking I/O. `telemetryClock` provides deterministic timestamps in tests.

`createReducingSessionSource()` accepts an optional `workBudget`. Reducer calls remain strictly serial and ordered across yields. A failed reducer value is not published; later calls continue from the last successfully applied state.

`createReducingSessionSource()` starts every lease from `initialState()`. Use it when each lease of the inner source delivers everything again. When the inner source can continue after a cursor, such as a browser broker source, use `createResumableReducingSessionSource()` instead:

```ts
const conversation = createResumableReducingSessionSource(brokerSource, {
  initial: () => [],
  reduce: (messages, delivery) => [...messages, decode(delivery.data)],
  cursor: (delivery) => delivery.cursor,
  cursorLost: (error) => error instanceof BrowserBrokerResumeRequiredError,
})
```

It keeps the newest state and the cursor of the newest delivery folded into it as one pair, updated together after each delivery. A later lease opens the inner source with `{ after: cursor }` and continues from that state, so nothing is lost or applied twice. Only that one state value is held. If a resumed lease fails because its cursor is gone, the source drops the pair and opens the inner source with `'start'`, a full replay from its configured start, into `initial()`. If that replay also loses its cursor, the lease fails with the error.

Each published value is `{ phase, data, cursor }`. `phase` is `replaying` from the start of a lease or rebuild until the inner lease is ready, then `live`.

See the [NATSail README](https://github.com/thedonmon/natsail#shared-session-adapters) for the registry model.

## License

Apache-2.0
