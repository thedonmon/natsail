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

## Keeping closed sessions to resume

An app with many chats releases a chat's session when it is not shown. By default the registry closes that session, and acquiring it again rebuilds it from the start. With `retain`, the registry keeps the last value and a checkpoint of a resumable session when it closes. The next acquire of the same key and contract shows the kept value at once and resumes after the checkpoint:

```ts
import {
  createResumableReducingSessionSource,
  createSessionRegistry,
  defineSession,
  type CursorSessionSource,
} from '@natsail/session'

const sessions = createSessionRegistry({ retain: { maxEntries: 8, maxAgeMs: 300_000 } })

// Any source that can start from the beginning or after a cursor it delivered.
const messages: CursorSessionSource<ChatMessage, number> = (accept, start) =>
  openMessages(start === 'start' ? 0 : start.after + 1, accept)

const chat = defineSession({
  key: 'chat:123',
  contract: 'chat-messages:v1',
  source: createResumableReducingSessionSource(messages, {
    initial: () => [] as ChatMessage[],
    reduce: (state, message) => [...state, message],
    cursor: (message) => message.sequence,
    cursorLost: (error) => error instanceof HistoryGoneError,
  }),
})
```

`retain` is off by default. `maxEntries` defaults to 8 and `maxAgeMs` to five minutes. The oldest kept session is evicted first. Only validated definitions are kept, because the contract is what proves a checkpoint belongs to the source that reads it. An acquire with another contract, or after `maxAgeMs`, discards the entry and starts from the beginning. A session that failed or whose source already closed keeps nothing. `registry.close()` drops every kept session.

While a resumed session is not ready yet, its kept value is published with phase `resuming`, so it never shows as live before the resume catches up.

A definition can opt out with `retain: false`. The registry then closes that session when its last handle releases and never resumes it from a kept checkpoint, for example a second panel's view of a conversation that should always start fresh. Every acquire of a key must agree on `retain`, as on the contract.

`registry.peek(key, contract)` returns the snapshot a new acquire would start from without acquiring anything: the active session's snapshot, or a kept one. It returns the same object until that changes, so a renderer can show a kept value on its very first render, before it holds a handle. The React hooks do this.

While the resumed source catches up, the session phase stays `connecting`, so adapters that keep their last snapshot keep working. If an acquire arrives while the same key is still closing, the new session waits for that close and then resumes from what it kept.

`createResumableReducingSessionSource()` publishes `{ phase, data, cursor }`. The phase is `replaying` (from the start) or `resuming` (from a kept checkpoint) until the source lease is ready, then `live`. When the lease is suspended, its last value is published again as `resuming`, so a kept value never claims to be live. It keeps the state and the cursor of the newest value folded into it as one pair. A delivery with no cursor is not applied. If a resumed lease fails and `cursorLost(error)` is true, it drops the pair once and rebuilds from `initial()` with `'start'`. If the rebuild also loses its cursor, the lease fails. Put any deduplication data the reducer needs, such as applied sequence numbers, in the state itself.

To make your own source resumable, implement `ResumableSessionSource<T, Checkpoint>`. It is called with the checkpoint as a second argument when there is one, and its lease adds `suspend()`. `suspend()` stops delivery, applies every value it already received, and resolves with a checkpoint that matches the last value it published, or with `undefined` when there is nothing to keep. A plain `SessionSource` is never passed a checkpoint and closes exactly as before.

`registry.inspect().checkpoints` lists the kept sessions. `registry.events` reports `checkpoint-kept`, `checkpoint-used` and `checkpoint-evicted`, the last with a `reason` of `capacity`, `expired` or `contract-mismatch`.

See the [NATSail README](https://github.com/thedonmon/natsail#shared-session-adapters) for the registry model.

## License

Apache-2.0
