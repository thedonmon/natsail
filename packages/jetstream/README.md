# @natsail/jetstream

`@natsail/jetstream` adds ordered replay, application checkpoints, named explicit-ack processing, duplicate policies, and retention-gap handling to a NATSail runtime.

```sh
pnpm add @natsail/core @natsail/checkpoints @natsail/session @natsail/jetstream
```

`consumeJetStream()` uses an ordered consumer with `AckPolicy.None`. It saves the application checkpoint only after the handler succeeds. Its lease exposes `caughtUp`, `inspect()`, and lifecycle notifications. `subscribe()` listeners run on phase and restart changes, not once per replayed message; read replay progress from `inspect()`. Every delivery includes the server pending count and a stable `replay: 'initial' | 'live'` classification based on the backlog captured when the consumer opens.

`createJetStreamSessionSource()` adapts the consumer for one shared React and RxJS session. Set `recovery` to let the package replace a failed ordered consumer after its last successfully processed cursor. Permanent configuration, retention, decode, duplicate, and application-handler failures stay terminal by default. Decode failures are terminal too; see [Decode failures](#decode-failures). Closing the lease, aborting its `signal`, or closing the runtime ends a recovering session cleanly, including during a retry delay. When a recovering session's pull reports a deleted consumer or no responders, the session asks the server for the consumer. If the consumer or stream is gone and the client is not already recreating it, the attempt fails at once and recovery opens a new consumer after the last applied cursor, instead of waiting for missed heartbeats. A consumer that still exists, such as after a leader move, keeps its attempt. Recovering sessions also request idle heartbeats every 5 seconds, like processors. A plain `consumeJetStream()` lease keeps the client's own ordered-consumer reset.

Custom `recovery.delayMs` or `recovery.shouldRetry` functions require a stable `recovery.scope` when used in a validated definition. The scope prevents two callers from sharing a key while silently using different retry semantics.

`defineJetStreamSession()` combines that source with a validated contract. `defineReducingJetStreamSession()` also folds the initial replay without publishing partially assembled application state, emits one atomic live snapshot at catch-up, and then emits every serially reduced live state:

```ts
import { defineReducingJetStreamSession } from '@natsail/jetstream'

const conversation = defineReducingJetStreamSession(
  runtime,
  'conversation:123',
  {
    stream: 'CONVERSATIONS',
    filter: 'conversations.123.events',
    start: 'all',
    recovery: { delayMs: 500 },
    codec: natsCodecs.json<ConversationEvent>(),
  },
  {
    scope: 'conversation-view:v2',
    initial: () => emptyConversation,
    reduce: applyConversationEvent,
  }
)
```

The reduced snapshot reports its `phase`, the last cursor, initial replay count, and package recovery count. `replaying` shows the initial state while history replays from the start. `resuming` shows a kept state while a resumed session catches up after its cursor. `reconnecting` shows the last live state while the session recovers or rebuilds. `live` is caught up. React and RxJS can acquire the same definition without duplicating the consumer.

A reducing session does not accept `resume`. An event cursor is safe only when the matching materialized reducer state is restored atomically with it. Package-owned recovery preserves both within the active source lease. Across leases, a session registry created with `retain` keeps both: when the last handle releases a reducing session, the registry keeps its state and the cursor folded into it, and the next acquire of the same key and contract shows that state at once (with `phase: 'resuming'`) and opens its consumer after the kept cursor, ordered or brokered. If the stream no longer holds the message after that cursor, was recreated since, or (brokered) is not the stream the broker now serves, the session rebuilds from its configured `start`. The same holds for any cursor a reducing session loses later, such as a reconnect after retention passed it: its state comes only from the stream, so it rebuilds instead of failing. While it rebuilds, the last live state stays published as `reconnecting`. Windowed and KV sessions follow the same rule. The first rebuild after the session caught up happens at once without using a recovery attempt; another one before the rebuild catches up waits `recovery.delayMs` and counts as an attempt, so a stream that keeps losing the cursor cannot loop the session. A brokered `open` reports a lost cursor by rejecting with `JetStreamResumeError('retention-gap', ...)`. Without `retain`, a fresh lease reconstructs state from an atomic replay. Within a lease, the in-memory cursor is saved once per batch, and every consumer attempt saves its last applied cursor before it ends, so a recovered consumer resumes right after the last applied message without skipping or reapplying one.

Reducing sessions accept the shared `batchPolicy`, `scheduler`, and `workBudget`. They rebuild replay in bounded batches but expose one atomic hydration commit. After catch-up, the default live policy is 256 deliveries or 16ms; `batchPolicy: { maxItems: 1 }` publishes every live delivery on its own.

A payload the codec rejects ends the lease with `JetStreamDecodeError` by default. Set `decodeFailurePolicy: 'skip'` to leave such a message out instead: the session reports a `decode-skipped` runtime diagnostic with the subject and sequence, and carries on. A recovered consumer reads the message again and skips it again.

A reducing session publishes nothing between its first snapshot and catch-up, so a long replay shows no progress by default. Set `replayProgressMs` to publish progress at most that often while state is built: each progress snapshot keeps the last published `data`, `phase`, and `cursor` by reference and changes only `replay.delivered` and `replay.remaining`. `0` publishes after every replayed batch. The state being built is never published. `remaining` counts what the current consumer held when it opened (the brokered `pending`), less what the session has applied since. In React, read it with `useNatsJetStreamReplayProgress()`; the state hooks do not re-render for it.

Normal consumers select a package-owned payload codec instead of constructing text encoders or decoders:

```ts
import { natsCodecs } from '@natsail/core'
import { consumeJetStream } from '@natsail/jetstream'

consumeJetStream(
  runtime,
  {
    stream: 'CHAT',
    filter: 'chat.room.123',
    start: 'all',
    codec: natsCodecs.json<ChatMessage>(),
  },
  async ({ value, subject, cursor }) => chat.apply(value, subject, cursor)
)
```

The same `codec` option works with `processJetStream()`. Supply any `NatsPayloadCodec<T>` for another wire format. Use `decode(message)` only when the application needs the raw `JsMsg`; ordinary deliveries already include `subject`, cursor, `redelivered`, and `headers`; ordered deliveries also carry `duplicate`, `consumerPending`, and `replay`, and processor deliveries carry `deliveryAttempt`.

`processJetStream()` is the work-processing seam. `ensure` creates or reuses a retained durable pull consumer, `bind` validates and attaches to an existing consumer without mutating it, and `owned` creates a durable consumer that its lease deletes on close. Every mode requires `AckPolicy.Explicit`; the package acknowledges only after the handler succeeds.

Existing consumers are reconciled through one ownership-aware implementation. `bind` is inspect-only. `ensure` updates editable drift by default but rejects immutable drift without applying a partial update. `owned` may recreate only its own consumer when immutable drift is present. Override those defaults with `driftPolicy: 'error' | 'update-editable' | 'recreate-owned'`; invalid mode/policy combinations fail synchronously.

Editable fields are filters, acknowledgement wait/backoff, maximum deliveries, maximum pending acknowledgements, metadata, acknowledgement sampling, and replicas. Durable identity, pull/push kind, acknowledgement policy, delivery/start policy, replay policy, and memory/file consumer storage are immutable. Optional fields participate in drift checks only when supplied. A rejection is a discriminated reconciliation result in the controller API and a `JetStreamProcessorReconciliationError` (also a `JetStreamProcessorConfigurationError`) when processor startup cannot honor the contract. The error's `result` is that same rejected result, so read `error.result.reason`, `editableDrift`, and `immutableDrift` to see what differed. Its `code` is only `consumer-missing`, `ownership-required`, or `reconciliation-rejected`; there is no code per field.

```ts
lease.closed.catch((error) => {
  if (error instanceof JetStreamProcessorReconciliationError) {
    console.error(error.result.reason, error.result.immutableDrift, error.result.editableDrift)
  }
})
```

Use `createJetStreamProcessorController(runtime, options)` for administration without starting a handler loop. The controller copies `options` when it is created, so later changes to that object have no effect, and `inspect()` returns a fresh copy each time. Its cached `inspect()` is synchronous; `refresh()` reads authoritative state. `reconcile()`, `pause(futureDate)`, `resume()`, `reset({ after, signal? })`, and `delete()` are serialized. A bound controller rejects pause, resume, reset, and delete; `ensure` also rejects reset and delete; and both `reset()` and `delete()` enforce runtime ownership (`natsail.io/processor-owner`). Reconciliation returns `unchanged`, `created`, `updated`, `recreated`, or `rejected`, including editable/immutable drift plus normalized before/after state. A recreation reports the first eligible `deliveryBoundary` sequence.

`reset({ after, signal? })` moves an owned consumer backward or forward so the next delivered sequence is `after + 1`, without changing consumer config or metadata, so later `reconcile()` calls report `unchanged`. It needs NATS server 2.14 or later and rejects older servers with `JetStreamProcessorConfigurationError('unsupported-server')`. It rejects `after` past the stream's last sequence with `RangeError`, and `DeliverPolicy.New` or `after` below the configured or consumer start boundary with `reconciliation-rejected`. Those checks run before any processor pauses. Live `processJetStream()` leases on the same `(runtime, stream, consumer)` finish their in-flight handler, pause pulling, take the new recovery boundary, and resume from `after + 1`, or from `first_seq` when `after` is below a purged stream's first retained sequence. Only `confirmed` acknowledgement mode guarantees that the in-flight acknowledgement reached the server before the reset. A closing or failed lease rejects the reset. If a reset fails after processors paused, NATSail resets the consumer to its acknowledgement floor so prefetched messages are redelivered rather than stranded. The ownership check is not atomic with the reset, the same as `delete()`, and resets or `recreate-owned` reconciles from another runtime are not coordinated. See [delivery guarantees](../../docs/DELIVERY.md) for details.

Owned recreation starts after the last acknowledged stream sequence, or for an undelivered `start: 'new'` consumer after the creation-time stream tail. A recovering processor caps that boundary at its own recovery boundary so a moved consumer cannot skip unprocessed messages, and no recreation starts before the configured start. Reconciliation refuses deletion when there is no safe boundary: deliveries but no acknowledgement or start boundary, or a delivery policy such as `last`. A recreation that does not use the configured start records its boundary in the `natsail.io/processor-resume-after` metadata key, which is reserved, and a later controller adopts that start only when the marker proves it. If replacement creation fails, the prior consumer is restored with the same cap but never before its own start and never at the new configured start, and cached inspection reflects the restored consumer. See [delivery guarantees](../../docs/DELIVERY.md) for the full rules.

Pause, resume, and delete return discriminated `paused`, `resumed`, or `deleted` results. A failed owned-consumer deletion rejects the operation or processor close instead of reporting cleanup as complete. When runtime recovery replaces the NATS connection, later administration calls use a consumer manager created from the replacement connection.

Set `recovery` to reopen the same named consumer after a connection or consumer-loop failure. When the named consumer is retained, its server-side acknowledgement floor determines where processing resumes, so acknowledged work stays complete and an interrupted delivery remains eligible for redelivery. If an owned `start: 'new'` consumer is deleted during recovery, NATSail recreates it from the last locally safe acknowledgement boundary instead of taking a new tail snapshot; messages published during the gap remain eligible. Handler and decoder failures are terminal and are not hidden by infrastructure retries. An `owned` recovering processor retains its consumer between attempts and deletes it only when the logical lease closes.

The processor lease exposes `inspect()` and `subscribe()`. Its phase is `connecting`, `live`, `reconnecting`, `closed`, or `error`. Cached inspection includes ownership, pending messages and acknowledgements, delivered and acknowledged consumer/stream sequences, redeliveries, pause state, handler failure, restarts, normalized desired/active configuration, and the last reconciliation. Inspection never performs network I/O.

Configure `ackWaitMs`, ordered `backoffMs`, `maxDeliver` (`-1` means unlimited), `maxAckPending`, `metadata`, `ackSamplePercent`, `replicas`, `memoryStorage`, replay policy, start position, pull-buffer capacity, and recovery attempts or delay. The first backoff is the effective acknowledgement wait. `ackWaitMs`, `backoffMs` entries, `maxAckPending`, and `replicas` must be positive integers. `maxDeliver` is `-1` or a positive integer. `backoffMs` must be non-empty and non-decreasing, `ackWaitMs` (if set) must equal its first entry, and its length must not exceed a finite `maxDeliver`. Invalid ranges, backoff relationships, metadata, and policies fail before a connection is acquired. A failed handler is cached before the lease stops and leaves its delivery unacknowledged.

Use `maxBufferedMessages` or `maxBufferedBytes` to bound the nats.js pull loop. These modes are mutually exclusive. The runtime reserves the selected capacity before it opens the consumer.

When the runtime has a telemetry sink, this package reports replay duration and remaining work, initial/live delivery counts, handler duration/outcome, redelivery counts, acknowledgement counts by operation (`ack`, `nak`, `term`), checkpoint load/save duration/outcome, recovery attempts, and consumer discard/limit signals. Measurements use the Core reporter and never contain stream, filter, subject, checkpoint key, or consumer names. The existing runtime diagnostic stream retains detailed operator-facing context. `natsail.jetstream.replay.remaining` is sampled: it is reported when the lease phase changes and after every 100th replayed delivery, and an unchanged value is not reported again.

The checkpoint scope includes normalized filters. Set `resume.scope` when a codec, decoder, or domain-model change must invalidate an old checkpoint.

By default the checkpoint is saved after every delivery. For high-rate subjects such as streamed model tokens, set `resume.coalesce` to save at most once per window:

```ts
resume: {
  key: 'conversation-123',
  store: checkpoints,
  coalesce: { maxWaitMs: 250, maxItems: 64 },
}
```

The newest handled cursor is saved when either bound is reached, before `caughtUp` resolves, when the lease closes, and when it stops with an error.

Delivery is at-least-once either way: a page can close after a handler runs and before its save lands. Coalescing widens that window from one delivery to a few. Most handlers already cope, because they rebuild state from replay. A handler that appends to saved state should skip sequences it has already applied:

```ts
async ({ value, cursor }) => {
  const draft = await drafts.get(value.messageId)
  if (draft && draft.sequence >= cursor.sequence) return // applied before the reload
  await drafts.put(value.messageId, {
    text: (draft?.text ?? '') + value.delta,
    sequence: cursor.sequence,
  })
}
```

See the [NATSail README](https://github.com/thedonmon/natsail#explicit-ack-processing-example) for the explicit-ack example and the separate ordered-consumer acknowledgement boundary.

## Long-running and failure-aware processors

Set `progressIntervalMs` below the effective acknowledgement wait to send in-progress updates during a handler. With heartbeats enabled, the default pull buffer is one message. Use `acknowledgement: { mode: 'confirmed', timeoutMs: 5_000 }` to wait for acknowledgement receipt before advancing the local acknowledged position.

Handlers receive a second `{ signal }` argument for cancellation. Returning nothing acknowledges success; returning `{ action: 'retry', delayMs: 500 }` requests delayed redelivery; `{ action: 'term', reason: 'unsupported schema' }` explicitly stops redelivery. Thrown errors remain terminal for the processor. Confirmed acknowledgement does not apply to retry or terminal commands, and external side effects still require idempotency.

Forced runtime shutdown preserves owned consumers and prevents late handler results from being acknowledged. See the [production guide](https://github.com/thedonmon/natsail/blob/main/docs/PRODUCTION.md) for the full shutdown contract and configuration examples.

## Decode failures

A payload that the `codec` or `decode` function rejects stops a processor by default, like a handler failure. With an unlimited `maxDeliver`, restarting it replays the same message and stalls again. Set `onDecodeFailure` to decide per message instead. It receives `{ error, subject, cursor, deliveryAttempt, data, headers }` and returns the same `retry` or `term` disposition as a handler:

```ts
processJetStream(runtime, {
  stream: 'JOBS',
  consumer: { mode: 'ensure', name: 'billing' },
  filter: 'jobs.billing',
  start: 'all',
  codec: natsCodecs.json<BillingJob>(),
  onDecodeFailure: ({ error, data, cursor }) => {
    quarantine(cursor, data, error)
    return { action: 'term', reason: 'malformed payload' }
  },
}, handle)
```

A throwing hook, or one that returns nothing, stops the processor.

Decode failures are terminal by default on every path. A processor without a hook, `consumeJetStream()`, and reducing sessions all end with a `JetStreamDecodeError`, and session `recovery` does not retry it. Recognise it with `error instanceof JetStreamDecodeError`. Its message names the stream, sequence, subject, and the original error's type, but never the payload or the original message (codec errors can quote the payload). It also carries `subject`, `cursor`, and, for processors, `deliveryAttempt`. The original error is `error.cause`. Ordered consumers do not acknowledge, so only processors can skip a bad message with `onDecodeFailure`. Elsewhere, decode defensively: have `decode` return a tagged value and let the handler or reducer skip the bad entry.

## Delivery headers

Every JetStream delivery, from `consumeJetStream()`, `processJetStream()`, and reducing sessions, carries `headers?: MsgHdrs`. It is absent when the message has no headers. Use `@natsail/opentelemetry` to continue a trace from `headers`.

## Dead-letter recipe

NATSail has no built-in dead-letter publisher. `term` discards the message, and publish-then-`term` is not atomic. Persist the failure first, then terminate:

```ts
const maxAttempts = 5

processJetStream(
  runtime,
  { stream: 'JOBS', consumer: { mode: 'ensure', name: 'billing' }, filter: 'jobs.billing',
    start: 'all', maxDeliver: maxAttempts, backoffMs: [1_000, 5_000, 30_000], codec },
  async (delivery) => {
    try {
      await work(delivery.value)
    } catch (error) {
      if (delivery.deliveryAttempt < maxAttempts) return { action: 'retry', delayMs: 1_000 }
      const hdrs = headers()
      hdrs.set('x-original-sequence', String(delivery.cursor.sequence))
      await js.publish('dlq.jobs.billing', codec.encode(delivery.value), { headers: hdrs })
      return { action: 'term', reason: 'exhausted' }
    }
  }
)
```

Add a safety net for deliveries that never reach the handler's last attempt, such as repeated ack-wait timeouts. Capture the server's max-deliveries advisory in a stream, with the subject `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumer>`. Each advisory carries `stream_seq`, and `jsm.streams.getMessage(stream, { seq })` returns the original.

`term` does not raise the max-deliveries advisory. It raises `$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.<stream>.<consumer>`, and the server treats it as an acknowledgement, so on `WorkQueue` and `Interest` streams the original can be gone before a dead-letter worker fetches it. Limits and age can also remove it. The handler-side publish above is the reliable path. `tests/integration/jetstream-failure-handling.test.ts` runs the handler-side recipe against a real server.

## Chat panel recipe

A chat panel shows the newest messages live and loads older ones when the user scrolls up. Use `defineWindowedJetStreamSession()` for the live part. Its state is a `JetStreamMessageWindow<T>` that holds only the newest `window` messages, so memory stays bounded however long the conversation runs:

```ts
import { natsCodecs } from '@natsail/core'
import {
  defineWindowedJetStreamSession,
  loadEarlierJetStreamMessages,
  type JetStreamMessage,
  type JetStreamMessageWindow,
  type JetStreamStateSnapshot,
} from '@natsail/jetstream'

const codec = natsCodecs.json<ChatMessage>()
const live = defineWindowedJetStreamSession(runtime, 'chat:room-123', {
  stream: 'CHAT',
  filter: 'chat.room.123',
  window: 200,
  recovery: { delayMs: 500 },
  codec,
})
```

- **Start:** the default, `start: 'tail'`, reads only the newest `window` messages with direct get, then opens the consumer after the stream's last sequence as read before that scan. History covers everything up to that sequence and the consumer everything after it, so no message is missed or repeated, including messages published during the scan. The session reads the stream again after the scan; if retention removed messages after that sequence in the meantime, it reads the tail again instead of skipping them. It needs one non-empty `filter` and a stream with `allow_direct`, and its scan follows the `scanLimit` bound below. The other `start` values replay through the consumer as in `defineReducingJetStreamSession()` and keep only the window in memory while they do.
- **Window:** each message is `{ value, subject, sequence }`, oldest first. Read it with `length`, `at(index)`, iteration, or `toArray()`, which builds the array once per window. A published window never changes. A live batch publishes a new one in time proportional to the batch, not the window, and the backing storage stays under twice the window.
- **Batches and recovery:** the session takes the same `batchPolicy`, `scheduler`, and `recovery` options as `defineReducingJetStreamSession()`, with the same count, byte, and time rules. Recovery resumes after the last applied message. If retention removed messages behind it, the session rebuilds the window from its start instead of failing.

While the user reads the newest messages, render the live window. Scrolling up detaches the view: it copies the window once, then adds older pages from `loadEarlierJetStreamMessages()` in front. "Jump to latest" drops that history and renders the live window again:

```ts
const MAX_HISTORY = 1_000

type History = {
  rows: JetStreamMessage<ChatMessage>[] // oldest first
  before: number | undefined // undefined once there is nothing older
  loading?: AbortController
}
let history: History | undefined // undefined while the view is live

const rows = (snapshot: JetStreamStateSnapshot<JetStreamMessageWindow<ChatMessage>>) =>
  history?.rows ?? snapshot.data.toArray()

async function loadOlder(snapshot: JetStreamStateSnapshot<JetStreamMessageWindow<ChatMessage>>) {
  // Before catch-up the window has no cursor yet, so there is nothing to page back from.
  if (!history && snapshot.phase === 'replaying') return
  history ??= {
    rows: [...snapshot.data],
    before: snapshot.data.at(0)?.sequence ?? (snapshot.cursor?.sequence ?? 0) + 1,
  }
  const current = history
  if (current.loading || current.before === undefined) return
  if (current.rows.length >= MAX_HISTORY) return
  const loading = (current.loading = new AbortController())
  try {
    const page = await loadEarlierJetStreamMessages(runtime, {
      stream: 'CHAT',
      filter: 'chat.room.123',
      before: current.before,
      limit: Math.min(50, MAX_HISTORY - current.rows.length),
      codec,
      signal: loading.signal,
    })
    current.rows = [...page.messages, ...current.rows]
    current.before = page.exhausted ? undefined : page.before
  } finally {
    current.loading = undefined
  }
}

function jumpToLatest() {
  history?.loading?.abort()
  history = undefined
}
```

- **Joining:** a page holds only messages with a sequence below `before`, so the first page, loaded from the window's oldest sequence, ends right before the copied window, with no gap and no duplicate. The copy does not change while the view is detached; compare its newest sequence with the live window's to show how many messages are new.
- **Guards:** scrolling up before the first live snapshot does nothing, because the window has no cursor yet. One page loads at a time. `finally` clears `loading` after an abort or failure, so the next scroll can retry. A page can be empty with `exhausted` false when it hits the scan bound; its `before` still moves back, so the next scroll continues. `MAX_HISTORY` bounds the detached view; jump to latest to start again.
- **Pages:** pages never enter the session state, so every component that shares the session sees the same window while each keeps its own history.
- **Scan bound:** the call uses direct get, so it creates no consumer, and the stream must set `allow_direct`. Direct get reads forward only, so the call reads the `limit` sequences below `before`, then twice as many below those, and so on. It stops when it has `limit` messages, reaches the stream's first sequence, or has examined `scanLimit` sequences (10,000 by default). It never receives more than `scanLimit` messages. `exhausted` is true when the stream holds no older matching message, including when the stream is empty.
- **Errors:** `limit`, `before`, `window`, and `scanLimit` must be positive integers. A missing stream rejects with `JetStreamDirectGetError` and `code: 'stream-not-found'`, and a stream without `allow_direct` with `code: 'direct-get-disabled'`; a `'tail'` session fails the same way and recovery does not retry it. Aborting `signal` or closing the runtime rejects with `NatsRuntimeRequestAbortedError`. A codec failure rejects with `JetStreamDecodeError`. Direct get can read from any replica, so a page can miss a message published a moment earlier.

## Server-brokered views

Some deployments give browser users no `$JS.API` permissions. A trusted server, the broker, creates a push consumer for the user and delivers it to a subject only that user can read. Pass a `transport` instead of `stream`, `filter`, and `start`, and the reducing session reads that consumer with a Core subscription:

```ts
import { natsCodecs } from '@natsail/core'
import {
  defineReducingJetStreamSession,
  type BrokeredJetStreamConsumer,
  type BrokeredJetStreamTransport,
} from '@natsail/jetstream'

const transport: BrokeredJetStreamTransport = {
  // Names the view, and is part of the session contract.
  scope: 'orders',
  heartbeatMs: 5_000,
  open: ({ afterSequence, signal }) =>
    runtime.request({
      subject: `views.open.${user}`,
      data: JSON.stringify({ view: 'orders', afterSequence }),
      codec: natsCodecs.json<BrokeredJetStreamConsumer>(),
      signal,
    }),
  close: async ({ deliverSubject }) => {
    await runtime.request({
      subject: `views.close.${user}`,
      data: JSON.stringify({ deliverSubject }),
      codec: natsCodecs.json<unknown>(),
    })
  },
}

const orders = defineReducingJetStreamSession(
  runtime,
  'view:orders',
  { transport, codec: natsCodecs.json<OrderEvent>(), recovery: { delayMs: 500 } },
  { scope: 'orders-view:v1', initial: () => emptyOrders, reduce: applyOrderEvent }
)
```

The broker answers `open` with the deliver subject and the consumer's pending count, and deletes the consumer on `close`. `stream` and `consumer` are optional but recommended. With them, a delivery from any other consumer fails the attempt from the first message, and the catch-up cursor names the stream even when nothing was pending:

```ts
import { AckPolicy, DeliverPolicy, jetstreamManager } from '@nats-io/jetstream'

const jsm = await jetstreamManager(serverConnection)
const consumers = new Map<string, string>() // deliver subject -> consumer name

serverConnection.subscribe('views.open.*', {
  callback: async (_error, request) => {
    const user = request.subject.split('.')[2]
    const { afterSequence } = request.json<{ afterSequence?: number }>()
    const deliverSubject = `views.deliver.${user}.${crypto.randomUUID()}`
    const consumer = await jsm.consumers.add('VIEWS', {
      filter_subject: `views.events.${user}`,
      deliver_subject: deliverSubject,
      ack_policy: AckPolicy.None,
      flow_control: true,
      idle_heartbeat: 5_000_000_000, // nanoseconds; matches heartbeatMs
      inactive_threshold: 60_000_000_000,
      ...(afterSequence === undefined
        ? { deliver_policy: DeliverPolicy.All }
        : { deliver_policy: DeliverPolicy.StartSequence, opt_start_seq: afterSequence + 1 }),
    })
    consumers.set(deliverSubject, consumer.name)
    request.respond(
      JSON.stringify({
        deliverSubject,
        pending: consumer.num_pending,
        stream: consumer.stream_name,
        consumer: consumer.name,
      })
    )
  },
})
// views.close.* checks that the deliver subject belongs to the user, then deletes its consumer.
```

The user needs to publish to `views.open.<user>`, `views.close.<user>`, and `$JS.FC.>` (flow control replies), and to subscribe to `views.deliver.<user>.>` and its request inboxes.

- **Catch-up:** the session reports `replaying` until it has received the `pending` messages the broker reported, publishes one snapshot at catch-up, and then reduces live batches, the same as an ordered reducing session. Each delivery carries its stream `cursor`; brokered cursors have no `epoch`.
- **Recovery:** a gap in the consumer's delivery sequence, a consumer that replaces the one being read, two missed heartbeats, a connection that reconnects, or a failed `open` ends the attempt. Once the retry delay has passed, the session calls `close` for the old deliver subject with `reason: 'reopen'`, then `open` again with `afterSequence` set to the last applied sequence, following `recovery`. The attempt's error is a `BrokeredJetStreamError` whose `code` is `delivery-gap`, `heartbeats-missed`, `reconnected`, `consumer-status`, `subscription-closed`, `reopen-requested`, or `open-failed` (with the rejection as `cause`).
- **Broker contract:** create a new consumer on every `open`, with `AckPolicy.None`, flow control, and an idle heartbeat of `heartbeatMs` (5,000 by default). A redelivered message means the consumer acknowledges, and stops the session with a `TypeError`. A deliver subject can be reused across opens: a late delivery from a consumer the session already closed is ignored. Delete the old consumer on `close`, because its heartbeats on a reused subject cannot be told apart. A heartbeat whose `Nats-Last-Consumer` differs from the last delivery received also ends the attempt, so an idle consumer that takes over the subject is caught too. If the broker reuses both a deliver subject and a consumer name, return `consumer` from `open`: otherwise the session cannot tell the new consumer from the one it closed, ignores its deliveries, and reports a `brokered-retired-delivery` diagnostic. A broker that reuses a name on a fresh deliver subject needs nothing. Every delivery after a cursor must come from the stream of that cursor; a consumer on another stream ends the attempt with `JetStreamResumeError('checkpoint-stream-mismatch')`. Give each view its own transport `scope`: it is part of the session contract, so a kept checkpoint is never resumed through a transport that serves a different view.
- **Flow control:** NATSail answers a flow control request once it has read every earlier delivery, so the server sends no faster than the session applies. A stalled heartbeat's reply waits in the same place, so a session that is behind keeps pacing the server; when nothing is waiting, it is sent at once.
- **Shutdown:** closing the lease or aborting `signal` calls `close` with `reason: 'close'`, as does a failure that ends the lease for good. Once `runtime.close()` starts, the runtime refuses new requests, so `close` cannot reach the broker; set `inactive_threshold` so the server removes a consumer nobody reads.
- **Failures:** a decode error is terminal, as for ordered consumers. An `open` reply without a concrete `deliverSubject` or a non-negative integer `pending` is a terminal `TypeError`.
- **Refusals:** reject `open` with `BrokeredJetStreamRefusedError(reason)` when the broker refuses for good, for example because the user may not read the view or lost access to it. The lease ends with that error and is not retried, whatever `recovery` says, so the UI can show why. Any other rejection is an `open-failed` attempt and is retried per `recovery`, which suits a broker that is only unavailable for now.
- **Lost cursors without a truncation flag:** a broker that cannot say whether retention passed `afterSequence` can still tell. Open at `afterSequence` itself instead of the message after it: that message is known to match the view's filter, so a consumer whose first sequence is later than `afterSequence` means retention removed it. Reject with `JetStreamResumeError('retention-gap', ...)` in that case. Otherwise the message at `afterSequence` arrives again and the session drops it as a duplicate.
- **Lost-cursor controls:** if the broker flags a lost cursor on any open whose start is older than the stream's first message, map that flag to `{ restart: true }` or a `retention-gap` rejection only when the attempt opened after a cursor (`afterSequence` is set). A rebuild opens from the start, and would get the same flag again.

### Side subjects and broker sessions

Some brokers send a session more than the stream deliveries: live provisional updates, control messages, or backfill on other subjects. Call `listen(subject, read)` inside `open` for each of them. It subscribes at once, so call it before you send the open request; the broker may publish there before it replies. These subscriptions belong to the attempt and close with it, and `listen` throws a `TypeError` once `open` has settled. Calling `listen` with a bad subject or `read` fails the session for good. Messages that arrive before `open` resolves are applied before the attempt reports ready or caught up, so a broker can send a session's first control or side values ahead of its reply.

`read` gets `{ subject, reply, data, headers }` and returns `undefined` to ignore the message, or one action:

- `{ side: value }` queues `value` with the stream deliveries, in arrival order. A reducing session folds it with `reduceSide(state, value)`; side values are batched and held during replay like deliveries, but never move the cursor. A side value reaching a session without `reduceSide` (or a source without `side`) is a terminal `TypeError`.
- `{ refuse: reason }` ends the lease with `BrokeredJetStreamRefusedError(reason)`, without a retry.
- `{ restart: true }` says the broker lost the session's cursor. A reducing session rebuilds from the start. The first restart after the session caught up rebuilds at once without using a recovery attempt; another one before the rebuild catches up waits `recovery.delayMs` and counts as an attempt, so a broker that keeps sending it cannot loop the session. A delivery-level source fails with `JetStreamResumeError('retention-gap')`.
- `{ reopen: true }` ends the attempt with `BrokeredJetStreamError('reopen-requested')`, which reopens after the cursor following `recovery`.

Actions take effect in arrival order, after every delivery that arrived before them. A `read` that throws ends the lease for good, as a payload the codec rejects does; with `decodeFailurePolicy: 'skip'`, the message is ignored and reported as a `decode-skipped` diagnostic instead.

A side subject can itself be a broker's push consumer, for example backfill served as a second consumer with flow control. Listen with `listen(subject, read, { kind: 'push-consumer' })`. The session then answers its flow control requests and stalled heartbeats in order with everything queued before them, so the server sends no faster than the session applies, and status messages never reach `read`. The default `kind` is `'core'`, which hands every message to `read`.

A broker that keeps one session across consumers returns a `handle` from `open`. The lease keeps the newest one and passes it back as `request.handle`, so the next `open` can resume that session with a new deliver subject instead of creating one. `close` gets the handle and a `reason`: `'reopen'` when another attempt follows, `'suspend'` when a session registry with `retain` keeps the session, and `'close'` when the lease closes, aborts, or fails for good. A kept checkpoint carries the handle, and the resumed lease passes it to its first `open`. If a reopen never gets a new consumer and the lease then ends, `close` is called once more for the last deliver subject, with the handle and the final reason, so the broker can end its session.

```ts
type ViewSide = { readonly provisional: OrderEvent }

const transport: BrokeredJetStreamTransport<ViewSide> = {
  scope: 'orders',
  open: async ({ afterSequence, handle, signal, listen }) => {
    const session = handle ?? crypto.randomUUID()
    listen(`views.deliver.${user}.${session}.events`, ({ data }) => {
      const message = JSON.parse(new TextDecoder().decode(data))
      if (message.type === 'provisional') return { side: { provisional: message.event } }
      if (message.type === 'revoked') return { refuse: 'revoked' }
      if (message.type === 'reset') return { restart: true }
      return undefined
    })
    const consumer = await runtime.request({
      subject: `views.open.${user}`,
      data: JSON.stringify({ view: 'orders', session, afterSequence }),
      codec: natsCodecs.json<Omit<BrokeredJetStreamConsumer, 'handle'>>(),
      signal,
    })
    return { ...consumer, handle: session }
  },
  close: async ({ deliverSubject, handle, reason }) => {
    await runtime.request({
      subject: `views.close.${user}`,
      data: JSON.stringify({ deliverSubject, session: handle, endSession: reason === 'close' }),
      codec: natsCodecs.json<unknown>(),
    })
  },
}

const orders = defineReducingJetStreamSession(
  runtime,
  'view:orders',
  { transport, codec: natsCodecs.json<OrderEvent>() },
  {
    scope: 'orders-view:v1',
    initial: () => emptyOrders,
    reduce: applyOrderEvent,
    reduceSide: (state, { provisional }) => applyProvisional(state, provisional),
  }
)
```

Keeping a handle across page reloads is the application's job: save it with the reduced state and cursor. A kept checkpoint that the registry evicts never gets a `close`, so the broker should expire sessions that stay idle.

For a delivery-level source that starts after a cursor the application saved, use `createBrokeredJetStreamSessionSource()`. `'start'` opens the broker without `afterSequence`:

```ts
const source = createBrokeredJetStreamSessionSource(runtime, {
  transport,
  codec: natsCodecs.json<OrderEvent>(),
  recovery: { delayMs: 500 },
})
const lease = source(
  async ({ value, cursor }) => applyAndSave(value, cursor.sequence),
  savedSequence === undefined ? 'start' : { after: savedSequence }
)
```

Pass `side` to receive a transport's side values in order with deliveries; the next delivery waits until it settles, and a rejection ends the lease as a rejected `accept` does.

## Watching a KV bucket

A KV bucket is a stream named `KV_<bucket>` with subjects `$KV.<bucket>.<key>`. Use `defineKvSession()` (or `createKvSessionSource()`) to watch a bucket as one shared `ReadonlyMap<string, T>` without adding `@nats-io/kv` to your bundle:

```ts
import { natsCodecs } from '@natsail/core'
import { defineKvSession } from '@natsail/jetstream'

const settings = defineKvSession(runtime, 'kv:settings', {
  bucket: 'settings',
  keys: 'app.>', // optional; defaults to '>'
  codec: natsCodecs.json<SettingValue>(),
  recovery: { delayMs: 500 },
})
```

Each `KvSessionSnapshot<T>` extends `JetStreamStateSnapshot<ReadonlyMap<string, T>>` and adds `entries`, the same map as `data`.

- **Hydration:** the session opens its ordered consumer with `start: 'last-per-subject'`, so a bucket with `history > 1` replays only the latest entry per key. The `replaying` snapshot carries an empty map. Replay folds into a private map that is published once at catch-up, after any live batch that was already applying has finished.
- **Live batches:** after catch-up, a live batch copies the published map at most once, on its first change, so a map is never changed after it is published. A batch with no effective change, such as deleting a missing key, keeps the same map and still advances `cursor`. The map is typed `ReadonlyMap`; do not change it. Live batches wait at most `batchPolicy.maxWaitMs`, 16 by default.
- **Deletes and expiry:** `KV-Operation` `DEL` or `PURGE`, or a `Nats-Marker-Reason` header (per-key TTL markers have no `KV-Operation`), removes the key without calling `codec.decode()`.
- **Keys:** `keys` takes one pattern or a list. Patterns in a list must not overlap, because the server rejects overlapping consumer filters; use one pattern that covers both.
- **Recovery:** package recovery keeps the published map and resumes after the last committed batch, or replays `last-per-subject` again if no batch committed. If retention removed revisions behind that cursor, which is normal on a busy bucket, the session replays `last-per-subject` into a new map and publishes it once that replay catches up.
- **Failures:** a missing `KV_<bucket>` stream fails at once with `JetStreamKvBucketNotFoundError` (`code: 'kv-bucket-not-found'`, `bucket`). A codec decode error is a terminal `JetStreamDecodeError` whose `cause` is the codec error; decode defensively in a custom codec to skip malformed entries instead.

This assumes default KV stream naming and raw keys. A bucket with a key codec (such as `Base64KeyCodec()`), a custom `streamName`, or a mirror needs custom decoding with `defineReducingJetStreamSession()`. Write to the bucket with `@nats-io/kv` as usual.

## License

Apache-2.0
