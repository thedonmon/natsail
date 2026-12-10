---
'@natsail/core': minor
'@natsail/session': minor
'@natsail/react': minor
'@natsail/effect': minor
'@natsail/rxjs': minor
---

Keep a shared session alive when one observer throws, and give every adapter the same batching and live-state rules.

Breaking:

- `@natsail/react` reducer hooks now render the first live state right away, like RxJS and Effect. Before, the first live state after mount waited for the next frame.
- `@natsail/react` no longer throws from a session listener when `sizeOf` returns an invalid number or a live state is larger than `maxBytes`. That hook now returns an `error` snapshot with the `TypeError` or `NatsailBatchItemTooLargeError`, and keeps it until its key changes or it remounts. Other hooks on the same session keep rendering.
- `@natsail/effect` materializers now die with `NatsailBatchItemTooLargeError` instead of a `RangeError` when one delivery is larger than `maxBytes`.

Fixes:

- `@natsail/session` catches a listener that throws, reports it as a `listener-failed` registry event with the error, and keeps notifying the other listeners. Before, the throw skipped later listeners and rejected the source delivery, which put a shared reducing JetStream session into `error` for every observer.
- `@natsail/react` batching now starts counting `maxItems` and `maxBytes` again after each animation frame, microtask or 16ms timer flush. Before, counts carried over and later frames flushed early.
- `@natsail/react` renders a session error, close or restart right away instead of waiting for the next frame, and a hook that failed on its batch policy stays on that error instead of failing again on every later delivery.
- `@natsail/react` keeps scheduling when a custom `scheduler` runs its task synchronously.
- `@natsail/react` selector hooks follow session phase changes their selection ignores, so live updates right after catch-up are coalesced instead of rendered at once.
- `@natsail/core` `createNatsailBatcher` keeps flushing on `maxWaitMs` when a custom scheduler runs its task synchronously. Before, the first time flush left a stale timer and later partial batches waited for completion.
- `@natsail/effect` materializers emit the live state when a chunk ends on a full batch, including `maxItems: 1` and an exact `maxBytes` fill. Before, those live updates were dropped.
- `@natsail/effect` `jetStreamStates` now drops the pending coalesced live state when the session fails and only flushes it on normal completion, the same as RxJS.

Additions:

- `@natsail/core` exports `createNatsailBatchWindow`, the count and byte rule every adapter now uses, and `classifyStateNotification`, the rule for which state changes go out right away and which are coalesced.
- `@natsail/rxjs` uses the shared core batch window and coalescing rule. Its behavior does not change.
