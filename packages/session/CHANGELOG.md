# @natsail/session

## 0.8.0

### Minor Changes

- 70367d1: A definition can set `retain: false` so the registry closes its session on release and never resumes it from a kept checkpoint, even with `retain` on. Every acquire of a key must agree on it. A resumable reducing source now publishes `resuming` instead of `replaying` while it resumes from a checkpoint, and for the kept value it publishes on suspend.

## 0.7.0

### Minor Changes

- 6e13776: Adds resumable sessions. `createSessionRegistry({ retain: { maxEntries, maxAgeMs } })` keeps the last value and a checkpoint of a resumable session when it closes, so the next acquire of the same key and contract shows that value at once and resumes after the checkpoint instead of rebuilding from the start. `createResumableReducingSessionSource()` builds such a source from any `CursorSessionSource`. Sources implement `ResumableSessionSource` and a lease with `suspend()` to take part. `inspect()` lists kept sessions under `checkpoints`, and `events` reports `checkpoint-kept`, `checkpoint-used` and `checkpoint-evicted`. Plain sources and registries without `retain` behave as before.

  `registry.peek(key, contract)` returns the snapshot a new acquire would start from, without acquiring. The React session hooks use it on their first render, so a newly mounted component shows a kept value at once instead of an empty state.

  Breaking: `SessionRegistry` now requires `peek()`. Code that implements the registry itself, such as a test double, must add it.

## 0.6.0

### Minor Changes

- 8051016: Keep a shared session alive when one observer throws, and give every adapter the same batching and live-state rules.

  Breaking:

  - `@natsail/react` reducer hooks now render the first live state right away, like RxJS and Effect. Before, the first live state after mount waited for the next frame.
  - `@natsail/react` no longer throws from a session listener when `sizeOf` returns an invalid number or a live state is larger than `maxBytes`. That hook now returns an `error` snapshot with the `TypeError` or `NatsailBatchItemTooLargeError`, and keeps it until its key changes or it remounts. Other hooks on the same session keep rendering.
  - `@natsail/effect` materializers now die with `NatsailBatchItemTooLargeError` instead of a `RangeError` when one delivery is larger than `maxBytes`.

  Fixes:

  - `@natsail/session` catches a listener that throws, reports it as a `listener-failed` registry event with the error, and keeps notifying the other listeners. Before, the throw skipped later listeners and rejected the source delivery, which put a shared reducing JetStream session into `error` for every observer.
  - `@natsail/react` batching now starts counting `maxItems` and `maxBytes` again after each animation frame, microtask or 16ms timer flush. Before, counts carried over and later frames flushed early.
  - `@natsail/react` renders a session error, close or restart right away instead of waiting for the next frame, and a hook that failed on its batch policy stays on that error instead of failing again on every later delivery.
  - `@natsail/react` keeps scheduling when a custom `scheduler` runs its task synchronously.
  - `@natsail/react` selector hooks follow session phase changes their selection ignores, so live updates right after catch-up are coalesced instead of rendered at once.
  - `@natsail/core` `createNatsailBatcher` keeps flushing on `maxWaitMs` when a custom scheduler runs its task synchronously. Before, the first time flush left a stale timer and later partial batches waited for completion.
  - `@natsail/effect` materializers emit the live state when a chunk ends on a full batch, including `maxItems: 1` and an exact `maxBytes` fill. Before, those live updates were dropped.
  - `@natsail/effect` `jetStreamStates` now drops the pending coalesced live state when the session fails and only flushes it on normal completion, the same as RxJS.

  Additions:

  - `@natsail/core` exports `createNatsailBatchWindow`, the count and byte rule every adapter now uses, and `classifyStateNotification`, the rule for which state changes go out right away and which are coalesced.
  - `@natsail/rxjs` uses the shared core batch window and coalescing rule. Its behavior does not change.

- d1b63ba: Reducing JetStream sessions now save their in-memory cursor once per batch instead of after every delivery. Each consumer attempt still saves its last applied cursor before it ends, so recovery resumes right after the last applied message.

  A recovering JetStream session, including every reducing session, now restarts as soon as the server confirms its consumer was deleted. Before, it stalled for about 40 seconds until the client noticed missed heartbeats. A no-responders reply while the consumer still exists, or while the client is already recreating it, does not restart the session. Recovering sessions also request idle heartbeats every 5 seconds. A plain `consumeJetStream()` lease still relies on the client's own reset.

  A JetStream lease no longer notifies `subscribe()` listeners for every replayed message. Listeners run on phase and restart changes; replay progress is still available from `inspect()`.

  The session registry builds no events when no `registry.events` iterator is open. Each iterator now holds at most `maxBufferedEvents` events (default 256). When it is full, the oldest event is dropped and the reader receives an `overflow` event with the dropped count first, like `runtime.events`. Pending `updated` events for one key still merge, in constant time. The merged update now moves to the newest position, so an overflow drops older events first, and it never passes a later event for its own key. Calling `return()` on an iterator now discards what it had buffered.

  Concurrent `next()` calls on `registry.events` and `runtime.events` iterators now resolve in call order. Before, an earlier pending call was left unresolved forever. `return()` and close now end every pending call.

  Breaking:

  - `SessionRegistryEvent` is now `SessionLifecycleEvent | SessionRegistryOverflowEvent`. Check `event.type !== 'overflow'` before reading `key` or `phase`.
  - `listener-failed` events are no longer merged per key. A slow reader sees every one.
  - JetStream lease listeners that counted replay progress through `subscribe()` must poll `inspect()` instead.

- 4dc8c67: Give the telemetry reporter counter, gauge and duration methods and make JetStream deliveries cheaper to measure.

  Breaking:

  - `NatsailTelemetryReporter` no longer has `record(event)`. Adapter code calls `counter(name, value, attributes?)`, `gauge(name, value, attributes?)` or `duration(name, startedAt, attributes?)` instead. Each one does nothing without a sink, stamps `at` from the clock, and never throws.
  - Sinks now receive frozen attribute objects. A sink that changed the attributes it was given must copy them first.
  - Events now always have an `attributes` key. It is `undefined` when the event has no attributes.
  - `natsail.jetstream.replay.remaining` is now sampled. It is reported when the lease phase changes and after every 100th replayed delivery, instead of after every delivery.

  Changes:

  - The reporter caches merged attributes per frozen attributes object and skips merging when it has no attributes of its own. JetStream ordered and processor deliveries and Core publish and request now pass frozen constant attributes, so they no longer build attribute objects per message.
  - A duration that is negative, infinite or not a number is reported as 0.

### Patch Changes

- Updated dependencies [8051016]
- Updated dependencies [18eb356]
- Updated dependencies [3e3ad1d]
- Updated dependencies [c479b8c]
- Updated dependencies [d8211c9]
- Updated dependencies [d1b63ba]
- Updated dependencies [4dc8c67]
  - @natsail/core@0.7.0

## 0.5.1

### Patch Changes

- 28984b3: A session whose source closed or failed before it became ready now stays in the `closed` or `error` phase. Previously a late `ready` moved it back to `live`, hiding the failure from subscribers until the next restart.
- Updated dependencies [28984b3]
  - @natsail/core@0.6.0

## 0.5.0

### Minor Changes

- 4bca28d: Coordinate package connection lifecycle during startup, reconnect, and disposal.

  Core adds an opt-in `connect: { create(context) }` factory with a pending-attempt cancellation signal and attempt identifiers. Legacy function factories still receive no arguments. Concurrent explicit reconnect calls coalesce, startup reconnect still forces a fresh handshake, and disposal settles reconnect callers without starting another connection. Pending unopened Core leases terminate at deadline cancellation; queued transport status cannot announce a connection after disposal. Forced cleanup runs once.

  Session exports `closeNatsResources({ runtime, sessions })` to start both lifetimes' shutdown without letting registry cleanup postpone the runtime deadline. Managed React providers use this helper by default, retaining StrictMode safety and permitting replacement connections while prior resources drain. Custom providers can delegate to the same helper. Session close preserves values delivered during graceful lease drain.

  Existing events and telemetry now distinguish connection attempts, explicit reconnect outcomes, disposal outcomes, and discarded late connections. Failure diagnostics retain bounded categories while omitting raw errors. Runtime disposal from telemetry callbacks prevents subsequent factory invocation or connected status publication. See `docs/UPGRADING-LIFECYCLE.md` for cancellation limitations, shutdown failure handling, and compatibility notes.

### Patch Changes

- Updated dependencies [4bca28d]
  - @natsail/core@0.5.0

## 0.4.1

### Patch Changes

- Updated dependencies [ca0e5c3]
  - @natsail/core@0.4.0

## 0.4.0

### Minor Changes

- 8273c15: Add failure-isolated dependency-free runtime, session, JetStream, checkpoint, processor, and buffer telemetry with deterministic clocks, plus an optional OpenTelemetry metrics sink. Effect remains published on the `next` tag.
- 8273c15: Add shared count/byte/time batching and cooperative work budgets, atomic bounded JetStream reducer hydration with fresh retry batches, 16ms cumulative live coalescing, a public Effect event-stream materializer, and deterministic adapter scheduling while preserving legacy adapter batch options.

### Patch Changes

- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
  - @natsail/core@0.3.0

## 0.3.0

### Minor Changes

- 6a5d994: Add validated shared session definitions, replay catch-up metadata, atomic JetStream reducers, cursor-preserving consumer recovery, managed React ownership, coalesced reducer selectors, RxJS reducer adapters, and session lifecycle diagnostics.

  `runtime.reconnect()` now resolves after the forced disconnect completes instead of returning while the connection is still offline.

### Patch Changes

- Updated dependencies [6a5d994]
  - @natsail/core@0.2.1

## 0.2.0

### Minor Changes

- 1c07051: Add permanent connection recovery, explicit reconnect, runtime inspection, byte limits, and managed request/reply.

  Add source-scoped checkpoints, restartable sessions, and shared JetStream helpers for React and RxJS.

  Add validated named explicit-ack JetStream processors with bind, ensure, and owned lifecycles, redelivery controls, and a React processor hook.

  Add injectable text, JSON, and byte payload codecs across Core NATS and JetStream, accept strings directly when publishing, and expose delivery subjects without requiring raw-message decoders.

### Patch Changes

- Updated dependencies [1c07051]
  - @natsail/core@0.2.0

## 0.1.0

### Minor Changes

- 7a89d94: Prepare the first public NATSail package set with npm metadata, verified tarballs, Changesets versioning, bootstrap publication, and provenance-aware release automation.

### Patch Changes

- Updated dependencies [7a89d94]
  - @natsail/core@0.1.0
