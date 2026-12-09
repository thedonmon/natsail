---
'@natsail/jetstream': minor
'@natsail/session': minor
---

Reducing JetStream sessions now save their in-memory cursor once per batch instead of after every delivery. Each consumer attempt still saves its last applied cursor before it ends, so recovery resumes right after the last applied message.

A JetStream lease no longer notifies `subscribe()` listeners for every replayed message. Listeners run on phase and restart changes; replay progress is still available from `inspect()`.

The session registry builds no events when no `registry.events` iterator is open. Each iterator now holds at most `maxBufferedEvents` events (default 256). When it is full, the oldest event is dropped and the reader receives an `overflow` event with the dropped count first, like `runtime.events`. Consecutive `updated` events for one key still merge, in constant time, and no longer jump ahead of that key's later lifecycle events. Calling `return()` on an iterator now discards what it had buffered.

Breaking:

- `SessionRegistryEvent` is now `SessionLifecycleEvent | SessionRegistryOverflowEvent`. Check `event.type !== 'overflow'` before reading `key` or `phase`.
- `listener-failed` events are no longer merged per key. A slow reader sees every one.
- JetStream lease listeners that counted replay progress through `subscribe()` must poll `inspect()` instead.
