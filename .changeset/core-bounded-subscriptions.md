---
'@natsail/core': minor
---

Add bounded Core NATS subscriptions (`maxPending` with a required `overflow: 'close' | 'drop-oldest'`, `CoreSubscriptionLease.inspect()`, and `NatsSubscriptionOverflowError`) integrated with `limits.maxBufferedMessages`, diagnostics, and telemetry, and avoid per-message promise and context allocations on synchronous Core decode and handler loops.
