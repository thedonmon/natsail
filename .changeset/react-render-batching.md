---
'@natsail/react': minor
---

Render session and Core hooks once per animation frame by default, and stop re-rendering the processor hook on every delivery.

Breaking:

- `useNatsSession()`, `useNatsSessionSelector()`, `useNatsCoreSubscription()`, `useNatsCoreSubscriptionReducer()`, `useNatsCoreSubscriptionSelector()` and `useNatsJetStreamSubscription()` now coalesce live updates to one render per animation frame. Before, every message rendered at once. A frame always renders the latest snapshot. Session error, close and restart, and the first value after the session goes live, still render right away. Pass `{ notifications: 'immediate' }` as the last argument to keep the old behavior.

Additions:

- Those hooks take a last `NatsSessionOptions` argument with `notifications`, using the same `'immediate' | 'microtask' | 'animation-frame'` values as the JetStream reducer hooks.

Fixes:

- `useNatsJetStreamProcessor()` renders only when the phase, restart count or error changes. Before, it rendered twice for every message, once on delivery and once on acknowledgement.
- Coalesced hooks keep rendering when `requestAnimationFrame` runs its callback synchronously. Before, rendering stopped after the first frame.
- Session and Core hooks ignore a `phase` field inside message values. Before, a payload such as `{ id, phase: 'pending' }` was read as a state phase and every message rendered at once. Only the JetStream reducer hooks read the state phase.
- Selector hooks compare new values with the current selector's result. Before, after a rerender changed only the selector, a later value equal to the old selector's result was skipped and the hook kept showing a stale value.
