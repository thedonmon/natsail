---
'@natsail/react': minor
'@natsail/browser-broker': minor
'@natsail/session': minor
---

Add `pauseWhenHidden: { afterMs }` so an app with many chat tabs or panels stops paying for sessions nobody is looking at, and let a browser broker tab resume where it left off.

Set `pauseWhenHidden` on `NatsProvider` or `NatsManagedProvider` as a default for every session hook, or per hook in the options argument, where `false` turns it off. Once the page has been hidden for `afterMs`, the hook releases its session handle and keeps returning its last snapshot. When the page is visible again it acquires the session again, and keeps the last snapshot on screen until the reacquired session has a value or fails. Showing the page again before `afterMs` cancels the release. The registry's reference count and `idleCloseMs` still decide when the physical source closes.

A JetStream session with a `resume` checkpoint store continues after its saved cursor, so it receives only what it missed. A reducing JetStream session rebuilds its state from the stream. A Core subscription misses every message published while it was released.

A source from the browser broker `client.createSource()` now remembers the cursor of the last delivery its tab applied, and a later lease of that source continues after it. The worker replays its retained deliveries after the cursor, or passes it to `createSource` as `resumeAfter` when it creates the physical source again. When the cursor can no longer be served, the lease fails with `BrowserBrokerResumeRequiredError` and the source forgets the cursor, so the next lease starts from the live position. A source that fails with `BrowserBrokerResumeRequiredError` now gives its tabs `resume-required` instead of `error`, and the worker creates it again instead of restarting it with the same cursor. A broker source also takes an optional `{ after: cursor }` or `'start'` argument.

Add `createResumableReducingSessionSource()` to `@natsail/session` for reducers over a source that can continue after a cursor. It keeps one state and its cursor as a pair across leases, so a returning tab ends with the same state as a tab that never left. When the cursor is gone, it rebuilds from `initial()` with a full replay and publishes `replaying`, then `live`. `createReducingSessionSource()` is unchanged and still starts each lease from `initialState()`.

Breaking:

- `@natsail/browser-broker`: a second lease of the same `createSource()` source used to start at the live position. It now resumes after the previous lease's cursor and can fail with `resume-required` when that cursor is gone. Call `createSource()` again for a lease that should start at the live position.
