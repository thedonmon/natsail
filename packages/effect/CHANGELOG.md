# @natsail/effect

## 0.8.4

### Patch Changes

- Updated dependencies [70367d1]
- Updated dependencies [70367d1]
  - @natsail/jetstream@0.13.0
  - @natsail/session@0.8.0

## 0.8.3

### Patch Changes

- Updated dependencies [92cd13b]
  - @natsail/jetstream@0.12.0

## 0.8.2

### Patch Changes

- Updated dependencies [9f95491]
- Updated dependencies [c632cf7]
  - @natsail/jetstream@0.11.0

## 0.8.1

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

- d8211c9: Require nats.js 3.5.0 and Effect 4.1.3, and recover a browser broker tab whose worker was relaunched.

  Breaking:

  - `@natsail/effect` now needs `effect` 4.1.3 or later. Before 4.1.3, `Effect.raceFirst` could drop what its losing side had already taken, so `jetStreamStates` could lose its last snapshot before going idle and show stale state.

  Fixes:

  - `@natsail/core` and `@natsail/jetstream` now need `@nats-io/nats-core` and `@nats-io/jetstream` 3.5.0 and declare Node 22, which nats.js 3.5.0 requires. On 3.4.0, an ordered consumer dropped `inactiveThresholdMs` after its first reset and fell back to 5 minutes.
  - `@natsail/browser-broker` says hello again and reattaches its leases when the worker answers `not-connected`. WebKit relaunches a SharedWorker when the tab hosting it closes and hands the other tabs' ports to the new worker, which then rejected every command until the app called `reconnect()`.

  Changes:

  - `@natsail/core` reports the new nats.js `authenticatorPending` status as an `authenticator-pending` diagnostic, and its README documents async authenticators and `waitOnFirstConnect` as a function.
  - `@natsail/effect` uses `Stream.callback` directly, since Effect now routes registration failures into the Stream.
  - `@natsail/jetstream` sends only the filter field it needs when a processor's filters change, since nats.js now replaces both.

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

- 53dc2ff: Fix Stream and processor hangs, and add Effect v4 tracing, layer statics and a Schema codec.

  Breaking:

  - `makeNatsailLayer` and `makeNatsailScopedLayer` are removed. Use `Natsail.layer(resource)` and `Natsail.layerScoped(acquire)`.
  - Invalid stream options now surface as a defect when the Stream runs, consistently through the service and the free functions. Previously `service.subscribe(options, { bufferSize: 0 })` threw at construction, so code that wrapped Stream construction in try/catch must handle the defect at run time (`Stream.catchCause` or `Effect.catchDefect`).

  Fixes:

  - Stopping a subject, JetStream or processor Stream early (`Stream.take`, interruption, Layer shutdown) while the buffer is full no longer hangs. The producer is stopped before the subscription closes, and a JetStream delivery that never reached the Stream now rejects so its resume checkpoint cannot advance past it.
  - `sessionSnapshots`, `sessionValues` and `jetStreamStates` now fail with the typed `NatsailSessionError` (`stage: 'acquire'`) when the session cannot be acquired, and a defect during stream setup now fails the Stream instead of hanging it.
  - Interrupting `runJetStreamProcessor` aborts the in-flight handler instead of waiting for it. The in-flight message is not acknowledged and redelivers after `ack_wait`, so handlers must be idempotent.
  - Layer shutdown closes the registry and runtime concurrently via `closeNatsResources`.

  Additions:

  - `Natsail.layer` and `Natsail.layerScoped`.
  - `natsSchemaCodec` from `@natsail/effect/schema`, a JSON payload codec backed by an Effect `Schema` (supports `Schema.Date`, `BigInt` and classes).
  - Spans for `publish`, `request` and other operations, and a root `process <stream>` consumer span per processor delivery that links to the producer trace from a W3C `traceparent` header. Spans carry the subject as `messaging.destination.name` and are exported only when a tracer is installed.

### Patch Changes

- Updated dependencies [cb3e03c]
- Updated dependencies [28984b3]
- Updated dependencies [28984b3]
  - @natsail/jetstream@0.7.0
  - @natsail/core@0.6.0
  - @natsail/session@0.5.1

## 0.6.0

### Minor Changes

- 75263c6: Support stable Effect v4 with an `effect@^4.0.0` peer dependency and publish the adapter under the default `latest` tag. Update the workspace, chat example, and package smoke check to Effect 4.0.0.

## 0.5.1

### Patch Changes

- Updated dependencies [4bca28d]
  - @natsail/core@0.5.0
  - @natsail/session@0.5.0
  - @natsail/jetstream@0.6.1

## 0.5.0

### Minor Changes

- ca0e5c3: Bound runtime shutdown and event buffering; add cooperative handler cancellation, optional processor progress heartbeats and confirmed acknowledgements, and explicit retry/terminal handler outcomes. Forward cancellation and outcomes through framework adapters.

  Runtime close now defaults to a 30-second grace period and rejects on timeout or resource cleanup failure. Slow event observers receive an overflow diagnostic after exceeding their configured capacity. Callback mocks that manually invoke Core or processor handlers must supply the new cancellation context. Default processor acknowledgement and thrown-handler-error behavior remain unchanged.

  Normal Core lease close drains buffered and already-in-flight messages before closing the subscription. Runtime shutdown waits for these handlers before draining the connection; explicit cancellation and deadline expiry stop further delivery instead.

### Patch Changes

- Updated dependencies [ca0e5c3]
  - @natsail/core@0.4.0
  - @natsail/jetstream@0.6.0
  - @natsail/session@0.4.1

## 0.4.0

### Minor Changes

- 8273c15: Add failure-isolated dependency-free runtime, session, JetStream, checkpoint, processor, and buffer telemetry with deterministic clocks, plus an optional OpenTelemetry metrics sink. Effect remains published on the `next` tag.
- 8273c15: Add shared count/byte/time batching and cooperative work budgets, atomic bounded JetStream reducer hydration with fresh retry batches, 16ms cumulative live coalescing, a public Effect event-stream materializer, and deterministic adapter scheduling while preserving legacy adapter batch options.

### Patch Changes

- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
  - @natsail/jetstream@0.5.0
  - @natsail/core@0.3.0
  - @natsail/session@0.4.0

## 0.3.0

### Minor Changes

- ceda618: Add `jetStreamStates()` for registry-shared reducing JetStream definitions with immediate replay and reconnect boundaries plus bounded cumulative live-state coalescing.

## 0.2.1

### Patch Changes

- 478ae86: Add package-owned recovery for named explicit-ack JetStream processors. Processor leases now expose lifecycle inspection and restart counts, React reports reconnecting processors without a remount and serializes lease replacement, and Effect processors can use the same recovery policy while preserving terminal application failures.
- Updated dependencies [478ae86]
  - @natsail/jetstream@0.4.0

## 0.2.0

### Minor Changes

- 0f8c6e1: Move the adapter to Effect v4 and add cold, scoped Core NATS and JetStream Streams. Core subjects support wildcard and queue-group subscriptions with typed lifecycle failures and explicit buffer policies. JetStream adds reliable bounded delivery, replay-to-live events, atomic batched state materialization, recovery-aware resumability, and named explicit-ack processors whose handlers are native Effects.

  This release is published under the `next` dist-tag while Effect v4 remains a release candidate.

## 0.1.0

### Minor Changes

- a644006: Add scoped Effect v3 services, typed operation and session failures, cancellable runtime and registry event Streams, and bounded shared-session snapshot and value Streams.

### Patch Changes

- Updated dependencies [6a5d994]
  - @natsail/session@0.3.0
  - @natsail/core@0.2.1
