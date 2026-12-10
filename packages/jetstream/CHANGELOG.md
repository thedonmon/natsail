# @natsail/jetstream

## 0.13.0

### Minor Changes

- 70367d1: - Brokered sessions no longer stall when a broker reuses a consumer name on a fresh deliver subject: a closed consumer is matched by deliver subject and name, and deliveries dropped from one are reported as a `brokered-retired-delivery` diagnostic.
  - `listen(subject, read, { kind: 'push-consumer' })` reads a side subject that is a push consumer itself, answering its flow control and stalled heartbeats in order with the session's other messages.
  - `decodeFailurePolicy: 'skip'` leaves out a payload the codec rejects, or a side message whose reader throws, and reports a `decode-skipped` diagnostic. The default stays `'error'`.
  - New phase `resuming`: a reducing session resumed from a kept checkpoint, and the kept value a registry shows, report `resuming` instead of `replaying` until they catch up.
  - A rebuild after catch-up now publishes the last live state as `reconnecting` instead of leaving it `live`. Windowed and KV sessions rebuild under the same guard as reducing sessions.
  - `defineReducingJetStreamSession()` accepts `retain: false`.
  - `liveBatchMs` is removed; use `batchPolicy.maxWaitMs`, or `batchPolicy: { maxItems: 1 }` to publish every live delivery.

### Patch Changes

- Updated dependencies [70367d1]
  - @natsail/session@0.8.0

## 0.12.0

### Minor Changes

- 92cd13b: A reducing session can publish replay progress with the new `replayProgressMs` option. While it builds state, it publishes at most once per interval a snapshot that keeps the last published `data` and `phase` and changes only `replay.delivered` and `replay.remaining`, so a selector on `data` does not re-render. A reducing session now also rebuilds from the start whenever the stream can no longer serve its cursor (`retention-gap`, or a recreated or different stream), not only when resuming a kept checkpoint, under the same guard as a broker restart.

## 0.11.0

### Minor Changes

- 9f95491: A brokered transport can end a session for good by rejecting `open` with the new `BrokeredJetStreamRefusedError(reason)`. The lease fails with that error and is never retried, so the UI can show a refusal apart from a broker that is only unavailable for now. The README also shows how a broker without a truncation flag can detect a lost cursor.
- c632cf7: A brokered transport can listen to side subjects for a session with `listen(subject, read)` in `open`. Each message can queue a side value in order with deliveries, which a reducer folds with the new optional `reduceSide` and a delivery-level source receives through the new `side` option, or it can refuse the session, restart it from the start, or reopen it after its cursor. A broker can also return a `handle` from `open`: the lease passes the newest one back to later opens and to `close`, which now gets a `reason` of `reopen`, `suspend`, or `close`, and a kept checkpoint carries it into the resumed lease. The close of a failed attempt's consumer now waits until the next attempt opens or the lease ends.

## 0.10.0

### Minor Changes

- 4c474df: Read a server-brokered JetStream push consumer when the client has no `$JS.API` permissions. Reducing sessions accept a `transport` with the application's `open` and `close` requests in place of `stream` and `filter`, and `createBrokeredJetStreamSessionSource()` returns a delivery source that can start after a saved stream sequence. NATSail answers flow control and stalled heartbeats, checks the delivery sequence, and reopens after the last applied sequence on a gap, missed heartbeats, a reconnect, or a failed open.
- 67c5e36: Reducing JetStream sessions, ordered or brokered, now resume through a session registry created with `retain`. A released session keeps its reduced state and the cursor folded into it, and the next acquire shows that state at once and opens its consumer after the kept cursor instead of replaying the stream. If the stream no longer holds the message after that cursor, or was recreated, the session rebuilds once from its configured start. A brokered transport reports a lost cursor by rejecting `open` with `JetStreamResumeError('retention-gap', ...)`. A brokered transport now requires a `scope` that names its view; it is part of the session contract, so a kept checkpoint is only resumed on the same view, and a delivery from a stream other than the kept cursor's rebuilds the session once. The new `JetStreamReducerCheckpoint` and `ResumableJetStreamLease` types describe the kept pair and the lease.

### Patch Changes

- Updated dependencies [6e13776]
  - @natsail/session@0.7.0

## 0.9.0

### Minor Changes

- faddb09: Add `defineKvSession()` and `createKvSessionSource()` for watching a JetStream KV bucket as a shared `ReadonlyMap<string, T>` session, and `start: 'last-per-subject'` for ordered consumers and sessions.

  KV sessions hydrate with `last-per-subject`, publish the hydrated map once at catch-up, and copy the map at most once per live batch so a published map never changes. Deletes, purges, and `Nats-Marker-Reason` TTL markers remove keys without decoding. A missing bucket fails at once with `JetStreamKvBucketNotFoundError`, and decode errors stay terminal. When recovery finds its cursor behind the stream's retained history, the session replays `last-per-subject` into a new map at once instead of failing, without using a recovery attempt or delay. A session that closes or fails while its catch-up waits to publish does not publish `live`. Overlapping `keys` patterns and `liveBatchMs: 0` are rejected when the session is defined.

  Ordered sessions now treat the server's overlapping filter subjects error as terminal instead of retrying it.

- c9f886a: Add `controller.reset({ after, signal? })` to `JetStreamProcessorController` for moving an owned durable JetStream consumer forward or backward so delivery resumes at `after + 1`.

  Reset needs NATS server 2.14 or later and rejects older servers with the new `unsupported-server` configuration error code. It checks ownership (`ownership-required`), start boundaries and `DeliverPolicy.New` (`reconciliation-rejected`), and the stream tail (`RangeError`) before any live processor pauses, and it allows `after` below a purged stream's `first_seq`. Resets and processor startup reconciliation take turns per runtime, stream, and consumer. Live `processJetStream()` leases on that consumer finish their in-flight handler, pause pulling, take the new recovery boundary, and resume without config or metadata drift. A reset that fails after a paused processor had been pulling resets the consumer to its acknowledgement floor so prefetched messages are redelivered, and operations queued on the same controller wait for that, even after an abort; and a recovering processor applies a reset made during its retry backoff to its next attempt.

- ff4a30a: Drive processor consumer administration from one table of consumer fields and one recovery boundary rule.

  Breaking:

  - `JetStreamProcessorReconciliationError` no longer picks a code from the first drifted field. The codes `ack-policy`, `push-consumer`, `filter-mismatch`, `start-mismatch`, `ack-wait-mismatch`, `max-deliver-mismatch`, `max-ack-pending-mismatch`, and `replay-policy-mismatch` are gone. A drift rejection now has code `reconciliation-rejected`. Read `error.result.editableDrift` and `error.result.immutableDrift` to see which fields differ.

  Fixes:

  - A processor that starts on an existing consumer with acknowledged work now records the acknowledgement floor as its recovery boundary, so recreating a deleted owned consumer does not replay work that was already acknowledged.
  - `refresh()` and `reconcile()` clear the controller's cached `active` and `state` when the consumer no longer exists, instead of showing the deleted consumer.
  - A recovering owned processor that reconnects to the consumer it recreated from its recovery boundary no longer reports `deliverPolicy` and `startSequence` drift. Before, `driftPolicy: 'error'` and `'update-editable'` failed the processor and `'recreate-owned'` recreated the consumer again. NATSail now records the boundary in the `natsail.io/processor-resume-after` metadata key and adopts a start sequence only when that marker proves it, so an operator-replaced or out-of-range owned consumer is reported as drift instead of being adopted. The key is reserved in `metadata`.
  - A consumer recreated from a boundary equal to the configured start uses the configured start, so a `start: 'all'` consumer recovered or recreated before any acknowledgement keeps `DeliverPolicy.All`.
  - Owned recreation and recovery use one boundary: the consumer's safe boundary, capped at the processor's recovery boundary so a moved consumer cannot skip unprocessed messages, and raised to the configured start so a lower boundary does not recreate the consumer on every reconcile.
  - A failed replacement rolls back to a consumer the original config accepts. The rollback is capped at the processor's recovery boundary, never moves before the original consumer's own start, and never applies the new configured start. It keeps the original config when its own start is the boundary, otherwise it writes a start sequence with the resume marker.
  - After `delete()`, or when the consumer is missing and no recovery boundary applies, the controller creates the consumer from the configured `start` again instead of an earlier adopted start sequence.
  - NATSail records the replacement boundary before it deletes an owned consumer for recreation, so a delete that removes the consumer but fails does not lose it.
  - If an owned consumer is deleted for recreation and both the replacement and the rollback fail, the controller clears its cached state and the next `reconcile()` recreates from the same boundary. A recovering processor carries that boundary into its next attempt instead of recreating a `start: 'new'` consumer at the current tail. The controller forgets that boundary once it sees a live consumer or deletes it.
  - `memoryStorage: false` no longer reports false drift, since the server omits `mem_storage` for file-backed consumers.
  - Owned recreation refuses a consumer whose delivery policy has no safe boundary (for example `last`) instead of replaying the whole stream.
  - The controller copies its options when created and `inspect()` returns copies, so mutating either no longer causes false drift.

  Changes:

  - The controller builds its normalized desired configuration once and rebuilds it only when its effective start changes, instead of on every `inspect()`.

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

- 66d34f9: Add `defineWindowedJetStreamSession()` and `createWindowedJetStreamSessionSource()`, whose state keeps only the newest `window` messages, so a long chat keeps bounded memory. The default `start: 'tail'` reads only those newest messages and then consumes from the stream's last sequence, with no gap and no duplicate. Add `loadEarlierJetStreamMessages()`, which reads one page of older messages for a filter through direct get, with a scan bound, and returns them oldest first with a cursor for the next page. A missing stream or one without `allow_direct` fails with `JetStreamDirectGetError`. The JetStream README has a chat panel recipe that joins the two.

### Patch Changes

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

- 6ae3eaf: Recovering sessions now close cleanly when their `signal` aborts, when the lease closes, or when the runtime closes. Before, an abort rejected `closed` with "The ordered JetStream consumer closed unexpectedly", an abort during a retry delay waited out the delay and opened another consumer, and `runtime.close()` without closing the lease ended the session in `error`. That last case hit every reducing session, because they recover by default. The runtime now owns the recovering session itself, so shutdown and its timeout reach it, and its consumer and buffer reservation stay held across retries. Invalid options for a recovering or reducing session now throw when the source opens, like `consumeJetStream`, instead of failing the lease. A reducing session also rejects invalid `recovery` options when it is created, and publishes no state when the runtime refuses its reservation.

  A processor delivery the handler retries no longer leaves `pendingAcknowledgements` raised after it is redelivered and acknowledged. Retries are counted in `natsail.jetstream.acknowledgements` with `operation: 'nak'`, and failed acknowledgements now carry their `operation` too.

  An ordered consumer lease now settles `closed` only after its server-side consumer is deleted. Closing or aborting any consumer lease while it is still starting its pull no longer leaves `closed` pending forever.

  A recovering lease reports only its own phase and error, so `inspect()` no longer shows a failed attempt's error after a clean close or a brief `closed` or `error` phase before `reconnecting`. `subscribe()` on a recovering processor now also fires when the active attempt's inspection changes. A `subscribe()` listener that throws on any JetStream lease is reported as a `listener-failed` diagnostic. It can no longer stop `closed` from settling, keep the runtime reservation, or break recovery. A `shouldRetry` or `delayMs` callback that aborts the signal now ends the lease cleanly without counting a restart.

- faddb09: - A reducing JetStream session no longer moves its cursor backward at catch-up. When a live batch was reduced while the replaying snapshot was still being accepted, the first live snapshot carried that batch's state with the older replay cursor.
  - Ordered consumers and sessions reject an unknown `start` string with a `TypeError` before connecting, instead of creating a consumer with an invalid start sequence.
- 1c51ef7: An owned `processJetStream()` lease now deletes only the consumer it reconciled or opened when it closes or fails. Before, it deleted any NATSail-owned consumer under the same name: a replacement that another controller created while the lease waited to recover, or a consumer the lease rejected for drift and never used. A lease whose consumer another controller already deleted now closes cleanly instead of rejecting with consumer not found.
- Updated dependencies [8051016]
- Updated dependencies [18eb356]
- Updated dependencies [3e3ad1d]
- Updated dependencies [c479b8c]
- Updated dependencies [d8211c9]
- Updated dependencies [d1b63ba]
- Updated dependencies [4dc8c67]
  - @natsail/core@0.7.0
  - @natsail/session@0.6.0

## 0.8.0

### Minor Changes

- 27beeff: Add `resume.coalesce` to `consumeJetStream` and JetStream sessions. It saves the checkpoint once per item or time window instead of after every delivery, which cuts IndexedDB writes on high-rate subjects such as streamed model tokens. The default still saves after every delivery.

## 0.7.0

### Minor Changes

- cb3e03c: Processors accept `onDecodeFailure`, which returns `retry` or `term` for a payload the codec rejects. Unset, a decode failure still stops the processor.

  Decode failures are now typed and terminal everywhere: they surface as `JetStreamDecodeError` (stream, sequence, subject, and original error type in the text; `subject`, `cursor`, `deliveryAttempt`, and `cause` as fields). On ordered consumers and reducing sessions a decode error is no longer retried by session `recovery`; before, a non-`TypeError` was retried against the same message. A processor's stop reason (`handlerFailure`, `closed` rejection) is now the `JetStreamDecodeError` wrapper, so check `error.cause` for the original error. `onDecodeFailure` still receives the raw error. Every JetStream delivery (ordered, processor, and reducing session) now carries `headers?: MsgHdrs`.

  Breaking: six helpers that were exported only for internal use are removed: `classifyJetStreamProcessorDrift`, `normalizeJetStreamProcessorActive`, `normalizeJetStreamProcessorDesired`, `jetStreamProcessorConsumerConfig`, `inspectJetStreamProcessorConsumerState`, and `validateJetStreamProcessorAdminOptions`. Migration: use `createJetStreamProcessorController(runtime, options)`, which validates options synchronously and throws `JetStreamProcessorConfigurationError`, and read `controller.reconcile()` or `controller.inspect()` for normalized configuration and drift.

  The README adds tested recipes for dead-lettering and for watching a KV bucket.

### Patch Changes

- Updated dependencies [28984b3]
- Updated dependencies [28984b3]
  - @natsail/core@0.6.0
  - @natsail/session@0.5.1

## 0.6.1

### Patch Changes

- Updated dependencies [4bca28d]
  - @natsail/core@0.5.0
  - @natsail/session@0.5.0

## 0.6.0

### Minor Changes

- ca0e5c3: Bound runtime shutdown and event buffering; add cooperative handler cancellation, optional processor progress heartbeats and confirmed acknowledgements, and explicit retry/terminal handler outcomes. Forward cancellation and outcomes through framework adapters.

  Runtime close now defaults to a 30-second grace period and rejects on timeout or resource cleanup failure. Slow event observers receive an overflow diagnostic after exceeding their configured capacity. Callback mocks that manually invoke Core or processor handlers must supply the new cancellation context. Default processor acknowledgement and thrown-handler-error behavior remain unchanged.

  Normal Core lease close drains buffered and already-in-flight messages before closing the subscription. Runtime shutdown waits for these handlers before draining the connection; explicit cancellation and deadline expiry stop further delivery instead.

### Patch Changes

- Updated dependencies [ca0e5c3]
  - @natsail/core@0.4.0
  - @natsail/session@0.4.1

## 0.5.0

### Minor Changes

- 8273c15: Add ownership-aware durable processor administration with discriminated operation results, connection-aware management, surfaced cleanup failures, validated public modes, normalized drift reconciliation, rich cached inspection, safe acknowledgement/start-boundary recreation and rollback, and advanced consumer configuration.
- 8273c15: Add failure-isolated dependency-free runtime, session, JetStream, checkpoint, processor, and buffer telemetry with deterministic clocks, plus an optional OpenTelemetry metrics sink. Effect remains published on the `next` tag.
- 8273c15: Add shared count/byte/time batching and cooperative work budgets, atomic bounded JetStream reducer hydration with fresh retry batches, 16ms cumulative live coalescing, a public Effect event-stream materializer, and deterministic adapter scheduling while preserving legacy adapter batch options.

### Patch Changes

- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
  - @natsail/core@0.3.0
  - @natsail/session@0.4.0

## 0.4.0

### Minor Changes

- 478ae86: Add package-owned recovery for named explicit-ack JetStream processors. Processor leases now expose lifecycle inspection and restart counts, React reports reconnecting processors without a remount and serializes lease replacement, and Effect processors can use the same recovery policy while preserving terminal application failures.

## 0.3.0

### Minor Changes

- 6a5d994: Add validated shared session definitions, replay catch-up metadata, atomic JetStream reducers, cursor-preserving consumer recovery, managed React ownership, coalesced reducer selectors, RxJS reducer adapters, and session lifecycle diagnostics.

  `runtime.reconnect()` now resolves after the forced disconnect completes instead of returning while the connection is still offline.

### Patch Changes

- Updated dependencies [6a5d994]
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
  - @natsail/checkpoints@0.2.0
  - @natsail/session@0.2.0

## 0.1.0

### Minor Changes

- 7a89d94: Prepare the first public NATSail package set with npm metadata, verified tarballs, Changesets versioning, bootstrap publication, and provenance-aware release automation.

### Patch Changes

- Updated dependencies [7a89d94]
  - @natsail/checkpoints@0.1.0
  - @natsail/core@0.1.0
