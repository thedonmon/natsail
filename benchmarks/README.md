# Local benchmark foundation

`pnpm benchmark` runs without NATS or Docker. It feeds the same logical workloads through the public RxJS `observeNatsJetStreamState()` path and the public Effect `materializeNatsJetStreamEvents()` path. The RxJS scenario uses the shared Core batcher to build cumulative state; the Effect scenario runs the adapter's bounded `reduceBatch` materializer.

The default suite exercises 1,000- and 5,000-event replays plus 40-, 250-, and 1,000-event live bursts. Use pnpm's silent mode when capturing the single JSON document:

```sh
pnpm --silent benchmark > benchmark.json
```

Choose replay sizes, live bursts, reducer batch size, and sample count with explicit arguments:

```sh
pnpm --silent benchmark -- --replay=1000,5000 --bursts=100,500 --batch-size=256 --iterations=10
```

The JSON schema is identified by `schemaVersion`. Every RxJS and Effect result reports deliveries, downstream emissions, completed reducer commits verified by the final downstream cursor, replay time, the longest synchronous reducer slice, observed batch sizes, cooperative yield count, average/minimum/maximum duration, throughput, and a checksum taken from the final emitted state. Counts and batch sizes describe one scenario run; timings are aggregated across the requested iterations.

Add `--idle-events-reader` to open one `registry.events` iterator per RxJS run and never read it, like an abandoned diagnostics consumer. The report includes `idleEventsReader`.

This is a local synthetic adapter-path comparison, not a NATS server-throughput claim or a representative hardware baseline. Use the RxJS and Effect browser labs for end-to-end retained replay, adapter batching, telemetry, and rendering measurements.

## Telemetry overhead

`benchmarks/telemetry-overhead.mjs` measures the ordered JetStream delivery path that sessions use, with no telemetry sink, a no-op sink, a counting sink, and a counting sink with runtime attributes. It runs the built `consumeJetStream` against in-memory messages in place of a server, so the numbers show NATSail's own per-delivery cost, and reports the median nanoseconds per delivery for replayed and live messages.

```sh
pnpm --silent --filter @natsail/jetstream... build
node benchmarks/telemetry-overhead.mjs --messages=200000 --iterations=7
```

The no-sink result is the baseline. The gap to the sink results is what telemetry costs per delivery.

## Browser broker fan-out

`benchmarks/browser-broker-fanout.mjs` measures the SharedWorker host's per-delivery cost as the tab count grows. It drives a real `createBrowserBrokerWorker` host through fake MessagePorts: one physical source, every tab subscribed to it, and every batch acknowledged as soon as it is posted. It reports nanoseconds per delivery and per tab delivery.

```sh
pnpm --silent --filter @natsail/browser-broker... build
node benchmarks/browser-broker-fanout.mjs --tabs=10,100,500 --deliveries=10000
node benchmarks/browser-broker-fanout.mjs --telemetry=on
```

The per-tab cost should stay flat as tabs grow. A rising per-tab cost means some delivery, flush, or acknowledgement path walks every subscription.

## Reducing JetStream session

`tests/reducing-session-replay.bench.ts` drives a real reducing JetStream session and session registry through a fake ordered consumer. It reduces 5,000 replayed events to one hydrated live state, and 5,000 live events published one state each, with and without an idle `registry.events` iterator:

```sh
pnpm exec vitest bench --run --reporter=verbose tests/reducing-session-replay.bench.ts
```

## Core subscription loop

`benchmarks/core-subscription-loop.mjs` measures the per-message overhead of `runtime.subscribe()` with synchronous `natsCodecs.text` decoding and a synchronous handler across in-memory unbounded (`for await`) and bounded (`maxPending`) deliveries:

```sh
pnpm --silent --filter @natsail/core build
node benchmarks/core-subscription-loop.mjs --messages=200000 --iterations=5
```

