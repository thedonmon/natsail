---
'@natsail/session': minor
---

Adds resumable sessions. `createSessionRegistry({ retain: { maxEntries, maxAgeMs } })` keeps the last value and a checkpoint of a resumable session when it closes, so the next acquire of the same key and contract shows that value at once and resumes after the checkpoint instead of rebuilding from the start. `createResumableReducingSessionSource()` builds such a source from any `CursorSessionSource`. Sources implement `ResumableSessionSource` and a lease with `suspend()` to take part. `inspect()` lists kept sessions under `checkpoints`, and `events` reports `checkpoint-kept`, `checkpoint-used` and `checkpoint-evicted`. Plain sources and registries without `retain` behave as before.
