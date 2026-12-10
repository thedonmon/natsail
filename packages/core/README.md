# @natsail/core

`@natsail/core` provides one shared NATS connection for managed subscriptions, publish, and request/reply. It also owns retry, cleanup, status, limits, and runtime diagnostics.

```sh
pnpm add @natsail/core @nats-io/transport-node
```

The application supplies the connection factory. Core NATS does not require JetStream.

## Payloads

NATSail owns the common byte conversion. Choose the payload contract at the subscription or request boundary:

```ts
import { natsCodecs } from '@natsail/core'

runtime.subscribe({ subject: 'chat.messages', codec: natsCodecs.text }, async (message) =>
  chat.append(message)
)

const result = await runtime.request({
  subject: 'users.lookup',
  data: natsCodecs.json<{ id: string }>().encode({ id: '123' }),
  codec: natsCodecs.json<{ name: string }>(),
})

await runtime.publish('chat.messages', 'hello')
```

`natsCodecs` includes `text`, `bytes`, and `json<T>()`. Implement `NatsPayloadCodec<T>` to use Protobuf, MessagePack, validation, or a different text policy without changing NATSail. The same codec works with Core NATS, JetStream, React, and RxJS.

Use the lower-level `decode(message)` option only when decoding depends on NATS metadata such as the subject, headers, or reply subject. Exactly one of `codec` or `decode` is required.

The runtime replaces a permanently closed connection by default. Set `connectionRecovery.onPermanentClose` to `wait` to defer replacement until the next caller.

### Rotating credentials

nats.js calls a function authenticator on every connect and reconnect. The simplest pattern keeps it synchronous: refresh asynchronously into a variable that the authenticator reads, then call `runtime.reconnect()` before the old credentials expire so the server never has to disconnect you:

```ts
let creds = await fetchCreds()
const runtime = createNatsRuntime({
  connect: async () => {
    creds = await fetchCreds() // fresh credentials for every new connection
    return connect({ servers, authenticator: credsAuthenticator(() => creds) })
  },
})

// Your own timer: only the application knows when its token expires.
async function rotate() {
  creds = await fetchCreds()
  await runtime.reconnect({ reason: 'rotation' })
}
```

Since nats.js 3.5.0 an authenticator may also return a promise (experimental). It receives an `AbortSignal` as its second argument, which aborts when nats.js abandons that connection attempt, so pass it to the credential fetch. The promise must resolve within the server's `auth_timeout` (2 seconds by default), and a rejection closes the connection without a retry. When the server gives up while the promise is still pending, the runtime reports an `authenticator-pending` diagnostic.

`tests/integration/authentication.test.ts` proves the authenticator runs again after `runtime.reconnect()`. For a browser broker, call `refreshCredentials()` on the client instead (see its README).

Call `runtime.reconnect()` after an authenticator receives new credentials. A live connection starts a new handshake and calls the authenticator again. The promise resolves after the runtime observes the disconnect-to-connected cycle, so a subsequent publish does not race the offline socket.

The reconnect can interrupt in-flight messages and requests. Normal NATS reconnect settings still apply.

Concurrent `reconnect()` callers share one operation. During startup it waits for the shared factory, then forces a fresh handshake; disposal rejects reconnect callers without starting another attempt. The optional `connect: { create({ signal, attempt, attemptId }) { … } }` form supports cooperative pending-factory cancellation. Function factories still receive no arguments. A signal does not automatically abort a WebSocket. To keep a first connect retrying until the runtime is disposed, pass `waitOnFirstConnect: () => !signal.aborted` to `connect()` or `wsconnect()`; nats.js calls it after each failed dial and stops when it returns false.

See the [connection lifecycle upgrade notes](https://github.com/thedonmon/natsail/blob/main/docs/UPGRADING-LIFECYCLE.md) for shutdown races, diagnostic codes, and factory compatibility.

The retry policy accepts fixed or computed delays. It also accepts `shouldRetry` for error-specific retry decisions.

Call `runtime.inspect()` to read the current connection generation, resource reservations, and configured limits.

## Subject templates

`defineSubject(template, codec)` binds a validated NATS subject pattern to a `NatsPayloadCodec<T>` and infers required parameter keys (`SubjectParams<Template>`) from `{paramName}` tokens:

```ts
import { defineSubject, natsCodecs, wildcard } from '@natsail/core'

interface RoomMessage {
  sender: string
  text: string
}

const room = defineSubject('chat.{tenantId}.room.{roomId}', natsCodecs.json<RoomMessage>())

const concrete = runtime.subscribe(
  room.subscribe({ tenantId: 'acme', roomId: 'general' }),
  async (message) => {
    console.log(message.sender, message.text)
  }
)

// Subscribe across every tenant using an explicit wildcard marker:
const allTenants = runtime.subscribe(
  room.subscribe({ tenantId: wildcard('*'), roomId: 'general' }),
  async (message, raw) => {
    console.log(raw.subject, message.text)
  }
)

await Promise.all([concrete.ready, allTenants.ready])
await runtime.publish(
  ...room.publish({ tenantId: 'acme', roomId: 'general' }, { sender: 'ada', text: 'hello' })
)
```

`subject(params)` returns a concrete subject string, `publish(params, value, options?)` returns a `[subject, data]` or `[subject, data, options]` tuple for `runtime.publish(...)`, and `subscribe(params, options?)` returns `CoreSubscriptionOptions<T>` for `runtime.subscribe(...)`.

The template must have a string literal or template literal type. A template typed as plain `string` is a compile error, because its parameters cannot be inferred. Duplicate parameters (`chat.{id}.{id}`) and parameters that are not a whole token (`chat.{id}x`) are compile errors too, and `defineSubject` also rejects them at runtime. A template with a literal `*` or `>` token types the `params` argument of `subject()` and `publish()` as `never`, since it has no concrete subject; use it only with `subscribe()`.

To prevent subject injection, plain string parameters reject `.`, `*`, `>`, empty strings, whitespace, and Unicode control or format characters (`NatsSubjectTemplateError`). Wildcards in `subscribe()` require `wildcard('*')` or `wildcard('>')`, and `wildcard('>')` is restricted to the final template token. `subject()` and `publish()` reject wildcard markers and literal wildcard templates (`'wildcard-publish'`).

Validation throws `NatsSubjectTemplateError` with one of `'invalid-template'`, `'duplicate-parameter'`, `'missing-parameter'`, `'invalid-token'`, `'wildcard-publish'`, or `'invalid-wildcard'` (and `TypeError` for an invalid codec). Subject template helpers have no runtime dependency or side effects, so codec-only and runtime-only imports tree-shake them out.

## Telemetry

Pass an optional synchronous `NatsailTelemetrySink` to observe counters, gauges, and durations without adding an observability dependency to Core:

```ts
import { createNatsRuntime, type NatsailTelemetryEvent } from '@natsail/core'

const runtime = createNatsRuntime({
  connect: connectToNats,
  telemetry: {
    record(event: NatsailTelemetryEvent) {
      measurementQueue.push(event)
    },
  },
  telemetryAttributes: { service: 'orders-api', region: 'us-west' },
})
```

The runtime reports connection attempts and recovery, publish/request duration and outcome, resource allocations, current reservations, configured limits, and slow-consumer signals. JetStream and Effect add their measurements through the same reporter.

Adapter packages measure through `runtime[NATS_RUNTIME_ADAPTER].telemetry`, or through their own `createNatsailTelemetryReporter({ sink, clock, attributes })`. The reporter has `counter(name, value, attributes?)`, `gauge(name, value, attributes?)`, and `duration(name, startedAt, attributes?)`, where `startedAt` comes from `now()`. Without a sink these do nothing and never read the clock. Each event takes `at` from the clock, and a clock that throws or returns a non-finite value reads as 0. Sinks receive frozen attribute objects. Pass frozen constants on hot paths so the reporter merges each one with its own attributes only once.

Caller attributes must be primitive and low-cardinality. NATSail's internal attributes win on key collisions. Default events never contain subjects, payloads, credentials, session/checkpoint keys, stream names, or consumer names. Measurements do not enter `runtime.events`.

The sink runs inline. Enqueue work and avoid blocking I/O. Sink exceptions are ignored, but NATSail cannot preempt a blocking callback. Tests and deterministic hosts can supply `telemetryClock: { now }`.

Use [`@natsail/opentelemetry`](../opentelemetry/README.md) to send the same events to OpenTelemetry.

## Batching and cooperative work

`NatsailBatchPolicy<T>` supplies optional `maxItems`, `maxBytes`, and `maxWaitMs` bounds; at least one bound is required and byte policies require a finite, non-negative `sizeOf` result. `createNatsailBatcher()` serializes count, byte, time, explicit, and normal-completion flushes. `cancel()` discards only the pending partial batch and never interrupts an already applying batch.

`createNatsailBatchWindow()` is the count and byte rule behind the batcher and the React, RxJS, and Effect adapters. `admit(value)` measures one value and answers `append` or `flush-then-append` (flush what you hold, then store this value); `full()` reports the bound that was reached; `reset()` starts the next batch after a flush and keeps a value admitted with `flush-then-append`; `clear()` drops everything, for cancellation. It throws `NatsailBatchItemTooLargeError` for one value above `maxBytes`. The caller keeps the values and its own timer. `classifyStateNotification(previousPhase, nextPhase)` returns `immediate` for a phase change or the first live state and `coalesce` for later live states.

`NatsailWorkBudget` combines `yieldAfterMs` with one injectable `NatsailScheduler` (`now`, `schedule`, and `yield`). `createNatsailWorkController()` lets serial reducer loops yield cooperatively without running reducer calls concurrently. `natsailDefaultScheduler` uses the host monotonic clock and timers; tests can provide a manual scheduler.

`runtime.request()` uses the shared connection with a response codec or raw-message decoder and optional timeout, headers, and abort signal. It does not replay a request whose outcome may be ambiguous, and fails immediately when there are no responders.

`requestMany(runtime, options)` sends one scatter-gather request over the runtime's shared connection and returns an `AsyncIterable<T>`. It is a standalone function, so bundles that never import it do not pay for it:

```ts
import { natsCodecs, requestMany } from '@natsail/core'

for await (const quote of requestMany(runtime, {
  subject: 'quotes.request',
  codec: natsCodecs.json<{ price: number; final?: boolean }>(),
  maxResponses: 10,
  timeoutMs: 2_000,
  until: (quote) => quote.final === true,
})) {
  console.log(quote.price)
}
```

Supply `maxResponses` (required positive integer), optional `timeoutMs` (default 5 seconds), `stallMs` (idle gap after each response, strictly less than `timeoutMs`), `until(value, message)`, `headers`, and `signal`. `until` stops the request at the first matching response and that response is still yielded; if `until` throws, iteration fails with that error. Like `runtime.request()`, it fails immediately with `NoRespondersError` when there are no responders. Aborting `signal` or closing the runtime rejects with `NatsRuntimeRequestAbortedError` (`code: 'request-aborted'`). Breaking out of `for await` or calling `return()` stops the underlying nats.js iterator and cancels its mux subscription and timers immediately, and `runtime.close()` does the same for an iterator whose consumer stopped calling `next()`.

Each iterable sends exactly one request, so it can be iterated once. A second iteration throws `NatsRequestManyReuseError` (`code: 'request-many-reused'`); call `requestMany()` again to send a new request.

`runtime.connection()` exposes the runtime-owned nats.js connection for operations without a managed NATSail seam. Consumers must not close or drain that connection.

See the [Core NATS example](https://github.com/thedonmon/natsail#core-nats-example) and the [delivery model](https://github.com/thedonmon/natsail/blob/main/docs/DELIVERY.md).

## Shutdown and event buffering

`shutdownTimeoutMs` bounds runtime close, including drain (default 30 seconds). Expiry requests cancellation, force-closes the connection, and rejects with `NatsRuntimeShutdownTimeoutError`. Resource cleanup failures reject with `AggregateError`. Core handlers receive a third `{ signal }` argument for cooperative cancellation; direct lease close still waits for in-flight handling.

Normal Core lease close drains its subscription: buffered messages and messages already in flight finish before the lease closes. Runtime close waits for those handlers, then drains the connection to flush outbound messages. Explicit `AbortSignal` cancellation stops further handler delivery; deadline expiry also force-closes the connection. Direct lease close has no deadline of its own.

This distinction follows the [NATS drain and shutdown guide](https://docs.nats.io/learn/resilient-clients/drain-and-shutdown) and [nats.js connection API](https://nats-io.github.io/nats.js/core/interfaces/NatsConnection.html): `drain()` performs an ordered shutdown, whereas `close()` does not provide the same pending-message guarantees.

`maxBufferedEvents` bounds each runtime-event iterator (default 256). Slow iterators lose oldest events and receive an `event-buffer-overflow` diagnostic before retained events. `runtime.inspect()` supplies current state.

## Bounded subscriptions

By default, Core subscriptions deliver through the nats.js iterator with no application queue cap. Set `maxPending` to buffer at most that many unread messages in an amortized O(1) queue. The queue grows on demand, so a large `maxPending` costs no memory until messages queue. `maxPending` requires `overflow`, which chooses what happens when a slow handler falls behind; there is no default, and either option alone throws `TypeError`:

- `overflow: 'close'` unsubscribes, clears pending messages, reports a `'core-subscription-overflow'` diagnostic and `'natsail.buffer.signals'` counter, and rejects `lease.closed` with `NatsSubscriptionOverflowError` (`code: 'core-subscription-overflow'`).
- `overflow: 'drop-oldest'` overwrites the oldest unread message so the newest `maxPending` messages arrive in order, reports `'core-subscription-overflow'` once per overflow episode, and records `'natsail.buffer.signals'` for every dropped message. An episode ends only when the queue drains to empty, so sustained overload reports one diagnostic.

`maxPending` counts against `limits.maxBufferedMessages`; exceeding the limit throws `NatsRuntimeLimitError` synchronously before subscribing, and closing or failing the subscription releases the reservation. Call `lease.inspect()` on any `CoreSubscriptionLease` to read `{ pending, dropped }`. `dropped` counts every received message that will never reach the handler: overflow drops, and queued messages discarded by an overflow close, an abort, a handler failure, or a shutdown timeout. Graceful `lease.close()` and `runtime.close()` drain buffered messages in the queue before completing, while explicit `AbortSignal` cancellation or shutdown-timeout expiry clears pending messages immediately.

See the [production guide](https://github.com/thedonmon/natsail/blob/main/docs/PRODUCTION.md) for supported versions, worker tuning, and deployment checks.

## License

Apache-2.0
