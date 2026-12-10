---
'@natsail/react': minor
---

Add `pauseWhenHidden: { afterMs }` so an app with many chat tabs or panels stops paying for sessions nobody is looking at.

Set it on `NatsProvider` or `NatsManagedProvider` as a default for every session hook, or per hook in the options argument, where `false` turns it off. Once the page has been hidden for `afterMs`, the hook releases its session handle and keeps returning its last snapshot. When the page is visible again it acquires the session again, and keeps the last snapshot on screen until the reacquired session has a value or fails. Showing the page again before `afterMs` cancels the release. The registry's reference count and `idleCloseMs` still decide when the physical source closes.

A JetStream session with a `resume` checkpoint store continues after its saved cursor, so it receives only what it missed. A reducing JetStream session rebuilds its state from the stream. A Core subscription misses every message published while it was released, and so does a browser broker source.

No breaking changes.
