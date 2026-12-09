---
'@natsail/jetstream': minor
---

Add `controller.reset({ after, signal? })` to `JetStreamProcessorController` for resetting owned durable JetStream consumers forward or backward to resume at `after + 1`.

Resets validate consumer ownership (`ownership-required`), consumer start boundaries and `DeliverPolicy.New` (`reconciliation-rejected`), and the stream tail (`RangeError` when `after` exceeds `last_seq`), while allowing `after` below a purged stream's `first_seq`. Concurrent resets and active `processJetStream()` leases on the same runtime, stream, and consumer coordinate sequentially: active processors finish their in-flight handler and acknowledgement, pause pulling, apply the reset and update their recovery boundary without mutating consumer config or metadata, and resume cleanly without losing or duplicating deliveries or causing drift on `reconcile()`.
