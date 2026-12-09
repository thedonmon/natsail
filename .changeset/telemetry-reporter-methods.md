---
'@natsail/core': minor
'@natsail/jetstream': patch
'@natsail/session': patch
'@natsail/effect': patch
'@natsail/browser-broker': patch
---

Give the telemetry reporter counter, gauge and duration methods and make JetStream deliveries cheaper to measure.

Breaking:

- `NatsailTelemetryReporter` no longer has `record(event)`. Adapter code calls `counter(name, value, attributes?)`, `gauge(name, value, attributes?)` or `duration(name, startedAt, attributes?)` instead. Each one does nothing without a sink, stamps `at` from the clock, and never throws.
- Sinks now receive frozen attribute objects. A sink that changed the attributes it was given must copy them first.
- Events now always have an `attributes` key. It is `undefined` when the event has no attributes.
- `natsail.jetstream.replay.remaining` is now sampled. It is reported when the lease phase changes and after every 100th replayed delivery, instead of after every delivery.

Changes:

- The reporter caches merged attributes per frozen attributes object and skips merging when it has no attributes of its own. Ordered JetStream deliveries, the path sessions use, now pass frozen constant attributes, so a measured replay or live delivery no longer builds attribute objects.
- A duration whose start is later than the clock, or not a number, is reported as 0.
