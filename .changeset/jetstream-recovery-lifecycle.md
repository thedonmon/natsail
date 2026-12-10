---
'@natsail/jetstream': patch
---

Recovering sessions now close cleanly when their `signal` aborts, when the lease closes, or when the runtime closes. Before, an abort rejected `closed` with "The ordered JetStream consumer closed unexpectedly", an abort during a retry delay waited out the delay and opened another consumer, and `runtime.close()` without closing the lease ended the session in `error`. That last case hit every reducing session, because they recover by default. The runtime now owns the recovering session itself, so shutdown and its timeout reach it, and its consumer and buffer reservation stay held across retries. Invalid options for a recovering or reducing session now throw when the source opens, like `consumeJetStream`, instead of failing the lease. A reducing session also rejects invalid `recovery` options when it is created, and publishes no state when the runtime refuses its reservation.

A processor delivery the handler retries no longer leaves `pendingAcknowledgements` raised after it is redelivered and acknowledged. Retries are counted in `natsail.jetstream.acknowledgements` with `operation: 'nak'`, and failed acknowledgements now carry their `operation` too.

An ordered consumer lease now settles `closed` only after its server-side consumer is deleted. Closing or aborting any consumer lease while it is still starting its pull no longer leaves `closed` pending forever.

A recovering lease reports only its own phase and error, so `inspect()` no longer shows a failed attempt's error after a clean close or a brief `closed` or `error` phase before `reconnecting`. `subscribe()` on a recovering processor now also fires when the active attempt's inspection changes. A `subscribe()` listener that throws on any JetStream lease is reported as a `listener-failed` diagnostic. It can no longer stop `closed` from settling, keep the runtime reservation, or break recovery. A `shouldRetry` or `delayMs` callback that aborts the signal now ends the lease cleanly without counting a restart.
