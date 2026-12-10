---
'@natsail/core': minor
---

Add `runtime.requestMany()` (`CoreRequestManyOptions<T>`, `CoreRequestManyBaseOptions<T>`) for scatter-gather requests over Core NATS with `maxResponses`, `timeoutMs`, `stallMs`, `until`, `AbortSignal` and `runtime.close()` cancellation (`NatsRuntimeRequestAbortedError.code = 'request-aborted'`), fail-on-no-responders semantics, and `natsail.core.request.responses` telemetry.
