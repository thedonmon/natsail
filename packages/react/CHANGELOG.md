# @natsail/react

## 0.10.1

### Patch Changes

- 70367d1: Hooks pass a definition's `retain: false` to the registry, and a kept value in the `resuming` phase shows as a value.
- Updated dependencies [70367d1]
- Updated dependencies [70367d1]
  - @natsail/jetstream@0.13.0
  - @natsail/session@0.8.0

## 0.10.0

### Minor Changes

- 92cd13b: New `useNatsJetStreamReplayProgress(definition)` returns `{ delivered, remaining }` while a reducing session defined with `replayProgressMs` builds state, and `undefined` otherwise. `useNatsJetStreamReducer()` and `useNatsJetStreamReducerSelector()` no longer re-render for a snapshot that changes only replay progress. A reacquired hook that keeps its last state on screen shows the new session's progress over it.

### Patch Changes

- Updated dependencies [92cd13b]
  - @natsail/jetstream@0.12.0

## 0.9.1

### Patch Changes

- Updated dependencies [9f95491]
- Updated dependencies [c632cf7]
  - @natsail/jetstream@0.11.0

## 0.9.0

### Minor Changes

- 6e13776: Adds resumable sessions. `createSessionRegistry({ retain: { maxEntries, maxAgeMs } })` keeps the last value and a checkpoint of a resumable session when it closes, so the next acquire of the same key and contract shows that value at once and resumes after the checkpoint instead of rebuilding from the start. `createResumableReducingSessionSource()` builds such a source from any `CursorSessionSource`. Sources implement `ResumableSessionSource` and a lease with `suspend()` to take part. `inspect()` lists kept sessions under `checkpoints`, and `events` reports `checkpoint-kept`, `checkpoint-used` and `checkpoint-evicted`. Plain sources and registries without `retain` behave as before.

  `registry.peek(key, contract)` returns the snapshot a new acquire would start from, without acquiring. The React session hooks use it on their first render, so a newly mounted component shows a kept value at once instead of an empty state.

  Breaking: `SessionRegistry` now requires `peek()`. Code that implements the registry itself, such as a test double, must add it.

### Patch Changes

- Updated dependencies [4c474df]
- Updated dependencies [67c5e36]
- Updated dependencies [6e13776]
  - @natsail/jetstream@0.10.0
  - @natsail/session@0.7.0

## 0.8.0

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

- 329a8a5: Add `pauseWhenHidden: { afterMs }` and `paused` so an app with many chats stops paying for sessions nobody is looking at. `pauseWhenHidden` releases sessions while the browser tab is hidden. `paused` releases one hook's session while the app says so, for example a chat panel that is mounted but not selected.

  Set it on `NatsProvider` or `NatsManagedProvider` as a default for every session hook, or per hook in the options argument, where `false` turns it off. Once the page has been hidden for `afterMs`, the hook releases its session handle and keeps returning its last snapshot. When the page is visible again it acquires the session again, and keeps the last snapshot on screen until the reacquired session has a value or fails. Showing the page again before `afterMs` cancels the release. The registry's reference count and `idleCloseMs` still decide when the physical source closes.

  A JetStream session with a `resume` checkpoint store continues after its saved cursor, so it receives only what it missed. A reducing JetStream session rebuilds its state from the stream. A Core subscription misses every message published while it was released, and so does a browser broker source.

  `paused` is a per-hook option on every session hook. While it is true the hook releases its handle and keeps its last snapshot, and when it turns false the hook acquires the session again.

  No breaking changes.

- 660558e: Render session and Core hooks once per animation frame by default, and stop re-rendering the processor hook on every delivery.

  Breaking:

  - `useNatsSession()`, `useNatsSessionSelector()`, `useNatsCoreSubscription()`, `useNatsCoreSubscriptionReducer()`, `useNatsCoreSubscriptionSelector()` and `useNatsJetStreamSubscription()` now coalesce live updates to one render per animation frame. Before, every message rendered at once. A frame always renders the latest snapshot. Session error, close and restart, and the first value after the session goes live, still render right away. Pass `{ notifications: 'immediate' }` as the last argument to keep the old behavior.

  Additions:

  - Those hooks take a last `NatsSessionOptions` argument with `notifications`, using the same `'immediate' | 'microtask' | 'animation-frame'` values as the JetStream reducer hooks.

  Fixes:

  - `useNatsJetStreamProcessor()` renders only when the phase, restart count or error changes. Before, it rendered twice for every message, once on delivery and once on acknowledgement.
  - Coalesced hooks keep rendering when `requestAnimationFrame` runs its callback synchronously. Before, rendering stopped after the first frame.
  - Session and Core hooks ignore a `phase` field inside message values. Before, a payload such as `{ id, phase: 'pending' }` was read as a state phase and every message rendered at once. Only the JetStream reducer hooks read the state phase.
  - Selector hooks compare new values with the current selector's result. Before, after a rerender changed only the selector, a later value equal to the old selector's result was skipped and the hook kept showing a stale value.

### Patch Changes

- Updated dependencies [8051016]
- Updated dependencies [18eb356]
- Updated dependencies [3e3ad1d]
- Updated dependencies [c479b8c]
- Updated dependencies [d8211c9]
- Updated dependencies [faddb09]
- Updated dependencies [c9f886a]
- Updated dependencies [6ae3eaf]
- Updated dependencies [faddb09]
- Updated dependencies [1c51ef7]
- Updated dependencies [ff4a30a]
- Updated dependencies [d1b63ba]
- Updated dependencies [4dc8c67]
- Updated dependencies [66d34f9]
  - @natsail/core@0.7.0
  - @natsail/session@0.6.0
  - @natsail/jetstream@0.9.0

## 0.7.1

### Patch Changes

- Updated dependencies [27beeff]
  - @natsail/jetstream@0.8.0

## 0.7.0

### Minor Changes

- 28984b3: Remove two public exports that had no consumers.

  `@natsail/react` no longer exports `useNatsJetStreamSubscriptionSelector`. Migrate by calling `useNatsSessionSelector(key, createJetStreamSessionSource(runtime, options), selector, isEqual)` with `runtime` from `useNatsRuntime()`, or use `useNatsJetStreamReducerSelector` when the state is a fold of deliveries.

  `@natsail/core` no longer exports `defineNatsailWorkBudget`. Work budgets are still validated when you pass `workBudget` options to the APIs that accept them; there is no need to pre-validate a budget.

### Patch Changes

- Updated dependencies [cb3e03c]
- Updated dependencies [28984b3]
- Updated dependencies [28984b3]
  - @natsail/jetstream@0.7.0
  - @natsail/core@0.6.0
  - @natsail/session@0.5.1

## 0.6.1

### Patch Changes

- 4bca28d: Coordinate package connection lifecycle during startup, reconnect, and disposal.

  Core adds an opt-in `connect: { create(context) }` factory with a pending-attempt cancellation signal and attempt identifiers. Legacy function factories still receive no arguments. Concurrent explicit reconnect calls coalesce, startup reconnect still forces a fresh handshake, and disposal settles reconnect callers without starting another connection. Pending unopened Core leases terminate at deadline cancellation; queued transport status cannot announce a connection after disposal. Forced cleanup runs once.

  Session exports `closeNatsResources({ runtime, sessions })` to start both lifetimes' shutdown without letting registry cleanup postpone the runtime deadline. Managed React providers use this helper by default, retaining StrictMode safety and permitting replacement connections while prior resources drain. Custom providers can delegate to the same helper. Session close preserves values delivered during graceful lease drain.

  Existing events and telemetry now distinguish connection attempts, explicit reconnect outcomes, disposal outcomes, and discarded late connections. Failure diagnostics retain bounded categories while omitting raw errors. Runtime disposal from telemetry callbacks prevents subsequent factory invocation or connected status publication. See `docs/UPGRADING-LIFECYCLE.md` for cancellation limitations, shutdown failure handling, and compatibility notes.

- Updated dependencies [4bca28d]
  - @natsail/core@0.5.0
  - @natsail/session@0.5.0
  - @natsail/jetstream@0.6.1

## 0.6.0

### Minor Changes

- ca0e5c3: Bound runtime shutdown and event buffering; add cooperative handler cancellation, optional processor progress heartbeats and confirmed acknowledgements, and explicit retry/terminal handler outcomes. Forward cancellation and outcomes through framework adapters.

  Runtime close now defaults to a 30-second grace period and rejects on timeout or resource cleanup failure. Slow event observers receive an overflow diagnostic after exceeding their configured capacity. Callback mocks that manually invoke Core or processor handlers must supply the new cancellation context. Default processor acknowledgement and thrown-handler-error behavior remain unchanged.

  Normal Core lease close drains buffered and already-in-flight messages before closing the subscription. Runtime shutdown waits for these handlers before draining the connection; explicit cancellation and deadline expiry stop further delivery instead.

### Patch Changes

- Updated dependencies [ca0e5c3]
  - @natsail/core@0.4.0
  - @natsail/jetstream@0.6.0
  - @natsail/session@0.4.1

## 0.5.0

### Minor Changes

- 8273c15: Add shared count/byte/time batching and cooperative work budgets, atomic bounded JetStream reducer hydration with fresh retry batches, 16ms cumulative live coalescing, a public Effect event-stream materializer, and deterministic adapter scheduling while preserving legacy adapter batch options.

### Patch Changes

- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
  - @natsail/jetstream@0.5.0
  - @natsail/core@0.3.0
  - @natsail/session@0.4.0

## 0.4.0

### Minor Changes

- 478ae86: Add package-owned recovery for named explicit-ack JetStream processors. Processor leases now expose lifecycle inspection and restart counts, React reports reconnecting processors without a remount and serializes lease replacement, and Effect processors can use the same recovery policy while preserving terminal application failures.

### Patch Changes

- Updated dependencies [478ae86]
  - @natsail/jetstream@0.4.0

## 0.3.0

### Minor Changes

- 6a5d994: Add validated shared session definitions, replay catch-up metadata, atomic JetStream reducers, cursor-preserving consumer recovery, managed React ownership, coalesced reducer selectors, RxJS reducer adapters, and session lifecycle diagnostics.

  `runtime.reconnect()` now resolves after the forced disconnect completes instead of returning while the connection is still offline.

### Patch Changes

- Updated dependencies [6a5d994]
  - @natsail/jetstream@0.3.0
  - @natsail/session@0.3.0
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
  - @natsail/jetstream@0.2.0
  - @natsail/session@0.2.0

## 0.1.0

### Minor Changes

- 7a89d94: Prepare the first public NATSail package set with npm metadata, verified tarballs, Changesets versioning, bootstrap publication, and provenance-aware release automation.

### Patch Changes

- Updated dependencies [7a89d94]
  - @natsail/core@0.1.0
  - @natsail/session@0.1.0
