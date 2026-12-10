# @natsail/rxjs

## 0.8.0

### Minor Changes

- 70367d1: `observeNatsJetStreamState()` drops `liveBatchMs` in favor of `batchPolicy` (16ms by default; `{ maxItems: 1 }` emits every state), and skips states that change only replay progress. New `observeNatsJetStreamReplayProgress()` emits `{ delivered, remaining }` while a session builds state.

### Patch Changes

- Updated dependencies [70367d1]
- Updated dependencies [70367d1]
  - @natsail/jetstream@0.13.0
  - @natsail/session@0.8.0

## 0.7.3

### Patch Changes

- Updated dependencies [92cd13b]
  - @natsail/jetstream@0.12.0

## 0.7.2

### Patch Changes

- Updated dependencies [9f95491]
- Updated dependencies [c632cf7]
  - @natsail/jetstream@0.11.0

## 0.7.1

### Patch Changes

- Updated dependencies [4c474df]
- Updated dependencies [67c5e36]
- Updated dependencies [6e13776]
  - @natsail/jetstream@0.10.0
  - @natsail/session@0.7.0

## 0.7.0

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

## 0.6.1

### Patch Changes

- Updated dependencies [27beeff]
  - @natsail/jetstream@0.8.0

## 0.6.0

### Minor Changes

- 96d99cf: Add `batchWithPolicy(policy, { scheduler? })`, an RxJS operator that batches by the shared `NatsailBatchPolicy` (count, bytes, time). The timer starts at the first value of a batch, so idle subscriptions schedule nothing and never emit empty arrays. `observeNatsJetStreamState` now shares the same bookkeeping; Breaking: an oversized live state now errors with `NatsailBatchItemTooLargeError` instead of a `RangeError`. Migration: check `instanceof NatsailBatchItemTooLargeError` from `@natsail/core`.

### Patch Changes

- Updated dependencies [cb3e03c]
- Updated dependencies [28984b3]
- Updated dependencies [28984b3]
  - @natsail/jetstream@0.7.0
  - @natsail/core@0.6.0
  - @natsail/session@0.5.1

## 0.5.2

### Patch Changes

- Updated dependencies [4bca28d]
  - @natsail/core@0.5.0
  - @natsail/session@0.5.0
  - @natsail/jetstream@0.6.1

## 0.5.1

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

## 0.4.1

### Patch Changes

- Updated dependencies [478ae86]
  - @natsail/jetstream@0.4.0

## 0.4.0

### Minor Changes

- 60fedb0: Add `observeNatsJetStreamState()` for cumulative reducer state with immediate atomic replay hydration, duplicate lifecycle suppression, and bounded live-state coalescing. Every delivery remains reducer-processed; only presentation notifications are batched for smoother UI rendering.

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
