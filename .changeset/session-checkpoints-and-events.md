---
'@natsail/core': patch
'@natsail/jetstream': minor
'@natsail/session': minor
---

Reducing JetStream sessions now save their in-memory cursor once per batch instead of after every delivery. Each consumer attempt still saves its last applied cursor before it ends, so recovery resumes right after the last applied message.

A recovering JetStream session, including every reducing session, now restarts as soon as the server confirms its consumer was deleted. Before, it stalled for about 40 seconds until the client noticed missed heartbeats. A no-responders reply while the consumer still exists, or while the client is already recreating it, does not restart the session. Recovering sessions also request idle heartbeats every 5 seconds. A plain `consumeJetStream()` lease still relies on the client's own reset.

A JetStream lease no longer notifies `subscribe()` listeners for every replayed message. Listeners run on phase and restart changes; replay progress is still available from `inspect()`.

The session registry builds no events when no `registry.events` iterator is open. Each iterator now holds at most `maxBufferedEvents` events (default 256). When it is full, the oldest event is dropped and the reader receives an `overflow` event with the dropped count first, like `runtime.events`. Pending `updated` events for one key still merge, in constant time. The merged update now moves to the newest position, so an overflow drops older events first, and it never passes a later event for its own key. Calling `return()` on an iterator now discards what it had buffered.

Concurrent `next()` calls on `registry.events` and `runtime.events` iterators now resolve in call order. Before, an earlier pending call was left unresolved forever. `return()` and close now end every pending call.

Breaking:

- `SessionRegistryEvent` is now `SessionLifecycleEvent | SessionRegistryOverflowEvent`. Check `event.type !== 'overflow'` before reading `key` or `phase`.
- `listener-failed` events are no longer merged per key. A slow reader sees every one.
- JetStream lease listeners that counted replay progress through `subscribe()` must poll `inspect()` instead.
