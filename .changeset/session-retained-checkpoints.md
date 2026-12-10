---
'@natsail/session': minor
'@natsail/react': minor
---

Adds resumable sessions. `createSessionRegistry({ retain: { maxEntries, maxAgeMs } })` keeps the last value and a checkpoint of a resumable session when it closes, so the next acquire of the same key and contract shows that value at once and resumes after the checkpoint instead of rebuilding from the start. `createResumableReducingSessionSource()` builds such a source from any `CursorSessionSource`. Sources implement `ResumableSessionSource` and a lease with `suspend()` to take part. `inspect()` lists kept sessions under `checkpoints`, and `events` reports `checkpoint-kept`, `checkpoint-used` and `checkpoint-evicted`. Plain sources and registries without `retain` behave as before.

`registry.peek(key, contract)` returns the snapshot a new acquire would start from, without acquiring. The React session hooks use it on their first render, so a newly mounted component shows a kept value at once instead of an empty state.

Breaking: `SessionRegistry` now requires `peek()`. Code that implements the registry itself, such as a test double, must add it.
