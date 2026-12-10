---
'@natsail/react': minor
---

Add `pauseWhenHidden: { afterMs }` and `paused` so an app with many chats stops paying for sessions nobody is looking at. `pauseWhenHidden` releases sessions while the browser tab is hidden. `paused` releases one hook's session while the app says so, for example a chat panel that is mounted but not selected.

Set it on `NatsProvider` or `NatsManagedProvider` as a default for every session hook, or per hook in the options argument, where `false` turns it off. Once the page has been hidden for `afterMs`, the hook releases its session handle and keeps returning its last snapshot. When the page is visible again it acquires the session again, and keeps the last snapshot on screen until the reacquired session has a value or fails. Showing the page again before `afterMs` cancels the release. The registry's reference count and `idleCloseMs` still decide when the physical source closes.

A JetStream session with a `resume` checkpoint store continues after its saved cursor, so it receives only what it missed. A reducing JetStream session rebuilds its state from the stream. A Core subscription misses every message published while it was released, and so does a browser broker source.

`paused` is a per-hook option on every session hook. While it is true the hook releases its handle and keeps its last snapshot, and when it turns false the hook acquires the session again.

No breaking changes.
