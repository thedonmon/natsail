# Delivery model and guarantees

This document describes where NATSail starts and stops. It also explains which delivery contract applies to each consumer type.

## Core NATS

Core NATS delivers live messages. It does not replay messages that arrive while a subscriber is offline.

The runtime uses one connection for Core subscriptions, publish, and request/reply. Each subscription handler runs serially. `runtime.subscribe()` returns a `CoreSubscriptionLease` whose `inspect()` method reports `{ pending, dropped }`. When `maxPending` is set, unread deliveries are buffered in a queue of at most `maxPending` messages, and `overflow` is required: `'close'` fails `closed` with `NatsSubscriptionOverflowError`, and `'drop-oldest'` keeps the newest `maxPending` messages. Both emit `'core-subscription-overflow'` diagnostics and `'natsail.buffer.signals'` telemetry.

`runtime.request()` supports a payload codec, timeout, headers, and an abort signal. NATSail never retries an ambiguous request after it can reach a responder, and fails immediately when there are no responders.

`requestMany(runtime, options)` from `@natsail/core` performs scatter-gather over the runtime's shared connection and returns a single-use `AsyncIterable<T>`; a second iteration throws `NatsRequestManyReuseError` instead of sending another request. It requires `maxResponses` and accepts `timeoutMs` (default 5 seconds), `stallMs` (strictly less than `timeoutMs`), `until(value, message)`, `headers`, and `signal`. It shares `runtime.request()`'s fail-on-no-responders semantics (`NoRespondersError`), aborts with `NatsRuntimeRequestAbortedError` (`code: 'request-aborted'`) on `signal` or `runtime.close()`, and stops the underlying nats.js iterator and mux subscription immediately on `until`, `maxResponses`, error, abort, `break`, or `return()`. `runtime.close()` also stops an iterator its consumer abandoned without calling `return()`.

Core subscriptions, requests, ordered consumers, and explicit-ack processors accept the same `NatsPayloadCodec<T>` interface. The built-in codecs support text, JSON, and bytes.

`defineSubject(template, codec)` in `@natsail/core` binds a validated literal subject pattern (`{paramName}` whole-token placeholders) to a `NatsPayloadCodec<T>` for `runtime.publish(...def.publish(params, value, options?))` and `runtime.subscribe(def.subscribe(params, options?), handler)`. Plain parameter values reject `.`, `*`, `>`, empty strings, whitespace, and Unicode control/format characters with `NatsSubjectTemplateError`. Concrete `subject()` and `publish()` calls reject wildcard templates and wildcard markers, while `subscribe()` opts into wildcards explicitly via `wildcard('*')` or trailing `wildcard('>')`.

## Ordered JetStream replay

`consumeJetStream()` uses one ordered pull consumer for replay and live delivery. Each delivery includes its stream cursor.

The consumer captures the initial pending count when it opens. Each delivery identifies initial replay or live traffic.

The `caughtUp` promise resolves after the consumer processes its captured replay. New messages can arrive during that replay without changing its boundary.

Ordered deliveries carry `headers`. A decode error on an ordered consumer is terminal: the lease ends with a `JetStreamDecodeError` (`cause` holds the original) and session `recovery` does not retry it. There is no per-message disposition because nothing is acknowledged, so decode defensively. Overlapping filter subjects are also terminal, because the server never accepts them. Ordered consumers and sessions also accept `start: 'last-per-subject'`, which replays only the latest message on each matching subject.

`defineKvSession()` and `createKvSessionSource()` watch a KV bucket over its `KV_<bucket>` stream; see [Watching a KV bucket](../packages/jetstream/README.md#watching-a-kv-bucket). They start with `last-per-subject`, remove keys on `DEL`, `PURGE`, and `Nats-Marker-Reason` markers without decoding them, and fail at once with `JetStreamKvBucketNotFoundError` when the stream is missing. Recovery resumes after the last committed batch. When retention has removed revisions behind that cursor, the session replays `last-per-subject` into a new map at once instead of failing with a `retention-gap` error. That rebuild does not use a `recovery.maxAttempts` retry or wait for `delayMs`.

Ordered consumers use `AckPolicy.None`. Their saved application cursor is not a durable server acknowledgement.

If a consumer has a resume configuration, NATSail saves its checkpoint after the handler succeeds. A failed handler does not advance the checkpoint.

With `resume.coalesce`, NATSail saves the newest handled cursor once per item or time window, at catch-up, and when the lease stops. Delivery is at-least-once with or without it; coalescing only widens the redelivery window after a crash from one delivery to a few. A handler that appends to saved state can store the last applied `cursor.sequence` and skip anything at or below it.

The checkpoint contains the stream name, stream epoch, sequence, and source scope. The epoch identifies a recreated stream.

The source scope includes normalized filters and an optional application version. A mismatched scope stops resume with a typed error.

Memory and IndexedDB stores reject sequence regressions. A stale writer cannot replace a newer checkpoint with an older sequence.

## Brokered push consumers

When the client has no `$JS.API` permissions, a trusted broker creates a push consumer for it. Reducing sessions and `createBrokeredJetStreamSessionSource()` accept a `transport` with the application's `open` and `close` requests in place of `stream`, `filter`, and `start`. NATSail reads the deliver subject with a Core subscription and runs the same batching, catch-up, and recovery as an ordered reducing session.

The broker must create a new `AckPolicy.None` consumer with flow control and idle heartbeats on every `open`. NATSail checks the consumer's delivery sequence on every message and on every heartbeat. A gap, a replacement consumer, two missed heartbeats, or a reconnect ends the attempt; recovery closes the old consumer and opens a new one after the last applied stream sequence, so nothing is skipped or applied twice. A late delivery from a consumer the session already closed is ignored. Flow control requests are answered once every earlier delivery has been read. A redelivery stops the session, because it means the consumer acknowledges. See [Server-brokered views](../packages/jetstream/README.md#server-brokered-views).

## Explicit-ack processing

`processJetStream()` uses a named pull consumer with `AckPolicy.Explicit`. It acknowledges a message after the handler succeeds.

Handlers may explicitly return a delayed `retry` or a terminal `term` disposition instead of success. Thrown errors still stop the processor. Optional progress heartbeats cover active handlers, and confirmed acknowledgements wait for the server before advancing the local acknowledgement position. See the [production guide](./PRODUCTION.md) for tuning, cancellation, and idempotency requirements.

An undecodable payload also stops the processor with a `JetStreamDecodeError` unless `onDecodeFailure` returns `retry` or `term` for it. Deliveries include `headers` when the message has any. `term` is not a dead-letter queue; see the [dead-letter recipe](../packages/jetstream/README.md#dead-letter-recipe) for persisting a failure first and for the max-deliveries advisory safety net. Do not rely on the advisory alone for `term` on `WorkQueue` or `Interest` streams, where the server can remove the original.

A failed handler leaves the message unacknowledged for server redelivery. The application can configure acknowledgement wait/backoff, maximum deliveries, maximum pending acknowledgements, metadata, acknowledgement sampling, replicas, memory storage, replay policy, and start position.

Consumer ownership has three modes:

- `bind` attaches to an administrator-managed consumer and never mutates it.
- `ensure` creates or reuses a retained consumer and may update editable settings.
- `owned` creates a durable consumer that the lease deletes when it closes and may safely recreate it. The lease deletes only the consumer it opened. A replacement that another controller created under the same name, even with the same ownership marker, is left in place.

`createJetStreamProcessorController()` exposes cached inspection plus authoritative refresh, reconciliation, pause, resume, owned consumer reset, and ownership-guarded delete. Operations are serialized. Reconciliation results distinguish unchanged, created, updated, recreated, and rejected outcomes and report normalized desired/active configuration plus editable and immutable drift. When processor startup is rejected, the `JetStreamProcessorReconciliationError` carries that rejected result as `error.result`. Pause, resume, reset, and delete return explicit `paused`, `resumed`, `reset`, or `deleted` status objects. `error`, `update-editable`, and `recreate-owned` policies cannot grant ownership that the consumer mode does not have.

Controller `reset({ after, signal? })` requires NATS server 2.14 or later (`unsupported-server` otherwise), `consumer.mode === 'owned'`, and runtime ownership metadata (`natsail.io/processor-owner`). It rejects `after` past the stream tail with `RangeError`, and `DeliverPolicy.New` or `after` below the configured or consumer start with `reconciliation-rejected`. All of these checks run before any processor stops pulling, so a rejected reset leaves live processors untouched. The ownership check reads the consumer and then resets it; NATS has no conditional reset, so a consumer replaced by another client in between is reset anyway. `delete()` has the same window.

Resets and processor startup reconciliation take turns per runtime, stream, and consumer. During a reset, live `processJetStream()` leases on that consumer finish their in-flight handler and stop pulling, the server consumer resets to `after + 1` without changing its config or metadata, the processors move their recovery boundary to `after`, and delivery resumes. Later `reconcile()` calls report `unchanged`. A processor acknowledgement sent before the pause is only known to have reached the server in `confirmed` acknowledgement mode; a default acknowledgement can land after the reset. A lease that is closing or has failed rejects the reset. A recovering processor applies a reset made while it waits to retry to its next attempt.

If a reset fails after processors paused (abort, a failed request), the prefetched messages of any processor that was pulling are still pending on the server. NATSail resets the consumer to its acknowledgement floor before the processors resume, which can redeliver messages whose default acknowledgement had not landed. A failed reset rejects only after that, and an aborted one rejects at once while operations queued on the same controller, before or after the abort, still wait for it. When no paused processor was pulling, the consumer is left as it was. If the floor reset fails too, each processor that was pulling keeps its recovery boundary where it was, so a later recreation replays the stranded messages instead of skipping them.

Coordination covers controllers and processors that share a runtime. A `recreate-owned` reconcile or a reset from another runtime or process is not coordinated with them.

Owned consumers follow three boundary rules. A consumer's safe boundary is its acknowledgement floor, its start sequence, or an undelivered `start: 'new'` consumer's creation tail. NATSail refuses to delete a consumer that has none, such as a delivered `start: 'new'` consumer with nothing acknowledged or a consumer with another delivery policy such as `last`.

- **Creation and recreation.** A missing consumer, or one recreated for immutable drift, starts after the safe boundary capped at the processor's recovery boundary and raised to the configured start. A moved consumer therefore cannot skip work the processor has not handled, and nothing before the configured start is replayed. When the result equals the configured start, the consumer uses that start; otherwise it is a start sequence with the boundary recorded in the reserved `natsail.io/processor-resume-after` metadata key.
- **Rollback.** If the replacement fails, the original consumer is restored after its safe boundary capped at the processor's recovery boundary, but never before the original consumer's own start. The new configured start does not apply, because the new config is what failed. The original config is kept unchanged when the boundary is its own start and that start is fixed (`all` or a start sequence). Otherwise, including an undelivered `start: 'new'` consumer, the original is restored as a start sequence after the boundary with the marker, so the rollback does not jump to the new stream tail. Controller inspection shows the restored consumer before the original error is returned. If the rollback fails too, the next attempt, including a recovering processor's next attempt, recreates from the same boundary.
- **Adoption.** A controller accepts an owned start sequence instead of reporting drift only when its marker matches the start sequence, the boundary is after the configured start, and, for a recovering processor, the boundary is not past its own recovery boundary. Any other owned start sequence is drift and follows the drift policy.

Set `recovery` to reopen the named consumer after an infrastructure failure. When that consumer is retained, recovery uses its server-side acknowledgement floor: acknowledged messages remain complete, and an interrupted unacknowledged message remains eligible for redelivery. A deleted owned `start: 'new'` consumer is recreated from the last safe acknowledgement boundary, so messages published during the deletion gap are not skipped. Handler, decoder, and consumer-contract failures stay terminal.

An `owned` recovering processor retains its named consumer between attempts and deletes it when the logical processor lease closes.

Processor `inspect()` is synchronous and cached. It includes phase, ownership, restart count, pending messages and acknowledgements, consumer and stream delivery/acknowledgement sequences, redeliveries, pause state, last handler failure, normalized desired/active configuration, and the last reconciliation. Controller `refresh()` performs the explicit management read.

## Duplicate and retention policy

An incoming sequence at or behind the application cursor is a duplicate. The default `duplicateDeliveryPolicy` is `drop`.

Use `deliver` to receive the event with `delivery.duplicate === true`. Use `error` to stop with `JetStreamDuplicateError`.

The NATS `redelivered` flag remains separate from application-cursor duplication.

NATSail stops with a `retention-gap` error when stream retention removes required messages. The `continue` policy starts from the first retained message instead.

## Replay reduction and rendering

`defineReducingJetStreamSession()` folds the initial replay without publishing partial application state. It publishes one complete snapshot at catch-up, then publishes serially reduced live state.

React selectors, RxJS state Observables, and Effect state Streams can coalesce live notifications. Every delivery still reaches the reducer in stream order. Phase changes and the first live state go out right away. RxJS and Effect drop a pending live state when the session fails and emit it when the session completes.

A shared session isolates its observers. A listener that throws is reported as a `listener-failed` registry event; it does not reject the source delivery or change the session phase for other observers.

Effect materialization reduces bounded replay batches and supports bounded live queues. Effect owns downstream demand and structured interruption.

A fresh reducing session rebuilds its state from the retained stream. Persisted reducer resume needs a state store that commits the materialized state and cursor together.

## Recovery

The runtime replaces a permanently closed connection by default. Its event stream remains active until `runtime.close()` completes.

Shared JetStream sources can use package-owned consumer recovery. Recovery starts after the last successfully processed cursor.

Named explicit-ack processors can also use package-owned recovery. They resume from the server acknowledgement floor instead of an application checkpoint.

Configuration, decode, retention-gap, duplicate-policy, and application-handler failures remain terminal by default.

Call `runtime.reconnect()` after an authenticator receives new credentials. It can interrupt in-flight messages and requests. See [rotating credentials](../packages/core/README.md#rotating-credentials) for the pattern and semantics.

## Resource limits and buffering

Runtime event iterators have a bounded oldest-drop queue (256 events by default), with an explicit overflow diagnostic. Runtime shutdown has a 30-second default grace period and reports unfinished work when it expires. These are independent of JetStream pull capacity; see the [shutdown contract](./PRODUCTION.md#runtime-shutdown-and-observation).

The JetStream adapter bounds each nats.js pull loop to 32 buffered messages by default. Set `maxBufferedMessages` to change this bound. Bounded Core subscriptions reserve `maxPending` against the same runtime `limits.maxBufferedMessages` budget and release it when the lease settles.

Set `maxBufferedBytes` to use a byte limit. A consumer cannot use message and byte limits at the same time.

The runtime tracks message capacity and byte capacity separately. It can also limit the active JetStream consumer count.

Effect Streams have a second decoded queue. Reliable JetStream Streams support `suspend` and `error` overflow policies.

Core NATS Effect Streams can also use dropping or sliding policies. These policies do not add server retention to Core NATS.

## Batch and reducer boundaries

`NatsailBatchPolicy<T>` provides count, byte, and time bounds. Normal completion flushes a partial batch; cancellation discards it. A full batch already applying is allowed to finish, and close does not resolve until that application settles.

Reducing JetStream sessions admit at most one applying batch before backpressuring intake. Reducers run serially and may yield through `NatsailWorkBudget`; yields never introduce concurrent reducer calls. Replay batches remain private until one caught-up state commit. Live cumulative state uses a 16ms default window, while replay/recovery phase notifications remain immediate. Cursor and checkpoint advancement follows successful downstream batch application.

## Telemetry and diagnostics

`runtime.events` is the low-frequency lifecycle and diagnostic stream. High-frequency measurements never enter it.

Pass a `NatsailTelemetrySink` to `createNatsRuntime()` to observe connection attempts and recovery, publish/request durations and outcomes, resource reservations and configured limits, JetStream replay and remaining work, handler/redelivery/acknowledgement outcomes, checkpoint load/save durations, recovery attempts, and slow-consumer or overflow signals. Pass the same sink to `createSessionRegistry()` for active-session, reference-count, and lifecycle measurements.

Telemetry events contain fixed NATSail dimensions plus optional caller-supplied low-cardinality primitive attributes. NATSail does not copy diagnostic details into telemetry, so subjects, payloads, credentials, session/checkpoint keys, stream names, and consumer names are absent by default. NATSail's reserved per-event dimensions take precedence over colliding caller attributes.

The sink is synchronous and runs inline around the observed operation. It should enqueue measurements and avoid network or filesystem I/O. NATSail catches sink exceptions, but it cannot preempt a callback that blocks the JavaScript thread. Duration tests can inject `telemetryClock`; production defaults to the host monotonic performance clock.

## Browser connection model

Many conversations in one browser tab can share one runtime connection. Each active JetStream conversation still has its own consumer and bounded pull loop.

Each browser tab has a separate JavaScript realm. One runtime in each tab creates one connection in each tab unless the application opts into `@natsail/browser-broker`.

The browser broker runs caller-supplied `SessionSource` definitions inside a `SharedWorker`. The stable tenant, authentication context, logical key, and contract select one physical source. Contract conflicts fail deterministically. Credentials are transferred from authenticated tab bootstrap, use monotonic revisions, and can refresh without changing source identity.

Each tab has independent item and encoded-byte bounds and at most one transferred batch in flight. It acknowledges the batch cursor only after its local SessionSource handler accepts every item. A tab that exceeds its bound receives `resume-required` with reason `lagged`; no reliable item is silently discarded. A bounded physical-source log supports catch-up from retained per-tab JetStream cursors.

Worker replacement reconnects active tab sources after their last acknowledged cursor. Heartbeats release references for abandoned ports, and final-reference teardown honors the configured idle delay. Applications may configure an explicit tab-local fallback, but strict mode rejects environments without SharedWorker when duplicate connections would violate policy.

Applications can also route publish and request/reply through the worker with named logical operations. The worker owns the operation-to-subject mapping and authorization; tabs do not send arbitrary NATS subjects. Configure `closeIdleResources` to close and reset the worker-owned runtime after its final physical source is released, so the next attach or operation creates a fresh runtime instead of retaining an idle connection.

Broker publish/request rejection after a timeout or worker replacement is ambiguous: the worker may already have started the operation. The client does not replay it. Use an application idempotency key or deduplication before retrying work that must run at most once.

The protocol is versioned and same-origin. It does not replace authorization: worker source factories must map authenticated identities to allowed application sources instead of accepting arbitrary subjects, streams, or consumer names.

The Durable Object prototype owns one upstream JetStream consumer for multiple clients. It also stores an upstream checkpoint and supports bounded client catch-up after restart.

## Escape hatch

`runtime.connection()` returns the runtime-owned nats.js connection. Use it for manager calls or protocol operations that NATSail does not manage yet.

Application code must not close or drain this connection. NATSail continues to own its lifecycle.
