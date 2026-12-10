---
'@natsail/jetstream': minor
---

Add `controller.reset({ after, signal? })` to `JetStreamProcessorController` for moving an owned durable JetStream consumer forward or backward so delivery resumes at `after + 1`.

Reset needs NATS server 2.14 or later and rejects older servers with the new `unsupported-server` configuration error code. It checks ownership (`ownership-required`), start boundaries and `DeliverPolicy.New` (`reconciliation-rejected`), and the stream tail (`RangeError`) before any live processor pauses, and it allows `after` below a purged stream's `first_seq`. Resets and processor startup reconciliation take turns per runtime, stream, and consumer. Live `processJetStream()` leases on that consumer finish their in-flight handler, pause pulling, take the new recovery boundary, and resume without config or metadata drift. A reset that fails after a paused processor had been pulling resets the consumer to its acknowledgement floor so prefetched messages are redelivered, and operations queued on the same controller wait for that, even after an abort; and a recovering processor applies a reset made during its retry backoff to its next attempt.
