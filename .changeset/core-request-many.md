---
'@natsail/core': minor
---

Add `requestMany(runtime, options)` (`CoreRequestManyOptions<T>`, `CoreRequestManyBaseOptions<T>`) for scatter-gather requests over Core NATS with `maxResponses`, `timeoutMs`, `stallMs`, `until`, `AbortSignal` and `runtime.close()` cancellation (`NatsRuntimeRequestAbortedError.code = 'request-aborted'`), fail-on-no-responders semantics, and `natsail.core.request.responses` telemetry. It is a standalone function, so runtime-only bundles do not include it. Each returned iterable sends one request and throws `NatsRequestManyReuseError` on a second iteration, and `runtime.close()` stops an abandoned iterator without waiting for the shutdown timeout.
