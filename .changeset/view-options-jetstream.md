---
'@natsail/jetstream': minor
---

- Brokered sessions no longer stall when a broker reuses a consumer name on a fresh deliver subject: a closed consumer is matched by deliver subject and name, and deliveries dropped from one are reported as a `brokered-retired-delivery` diagnostic.
- `listen(subject, read, { kind: 'push-consumer' })` reads a side subject that is a push consumer itself, answering its flow control and stalled heartbeats in order with the session's other messages.
- `decodeFailurePolicy: 'skip'` leaves out a payload the codec rejects, or a side message whose reader throws, and reports a `decode-skipped` diagnostic. The default stays `'error'`.
- New phase `resuming`: a reducing session resumed from a kept checkpoint, and the kept value a registry shows, report `resuming` instead of `replaying` until they catch up.
- A rebuild after catch-up now publishes the last live state as `reconnecting` instead of leaving it `live`. Windowed and KV sessions rebuild under the same guard as reducing sessions.
- `defineReducingJetStreamSession()` accepts `retain: false`.
- `liveBatchMs` is removed; use `batchPolicy.maxWaitMs`, or `batchPolicy: { maxItems: 1 }` to publish every live delivery.
