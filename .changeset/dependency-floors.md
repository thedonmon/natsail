---
'@natsail/effect': minor
'@natsail/core': patch
'@natsail/jetstream': patch
'@natsail/browser-broker': patch
---

Require nats.js 3.5.0 and Effect 4.1.3, and recover a browser broker tab whose worker was relaunched.

Breaking:

- `@natsail/effect` now needs `effect` 4.1.3 or later. Before 4.1.3, `Effect.raceFirst` could drop what its losing side had already taken, so `jetStreamStates` could lose its last snapshot before going idle and show stale state.

Fixes:

- `@natsail/core` and `@natsail/jetstream` now need `@nats-io/nats-core` and `@nats-io/jetstream` 3.5.0 and declare Node 22, which nats.js 3.5.0 requires. On 3.4.0, an ordered consumer dropped `inactiveThresholdMs` after its first reset and fell back to 5 minutes.
- `@natsail/browser-broker` says hello again and reattaches its leases when the worker answers `not-connected`. WebKit relaunches a SharedWorker when the tab hosting it closes and hands the other tabs' ports to the new worker, which then rejected every command until the app called `reconnect()`.

Changes:

- `@natsail/core` reports the new nats.js `authenticatorPending` status as an `authenticator-pending` diagnostic, and its README documents async authenticators and `waitOnFirstConnect` as a function.
- `@natsail/effect` uses `Stream.callback` directly, since Effect now routes registration failures into the Stream.
- `@natsail/jetstream` sends only the filter field it needs when a processor's filters change, since nats.js now replaces both.
