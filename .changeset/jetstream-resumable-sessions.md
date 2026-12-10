---
'@natsail/jetstream': minor
---

Reducing JetStream sessions, ordered or brokered, now resume through a session registry created with `retain`. A released session keeps its reduced state and the cursor folded into it, and the next acquire shows that state at once and opens its consumer after the kept cursor instead of replaying the stream. If the stream no longer holds the message after that cursor, or was recreated, the session rebuilds once from its configured start. A brokered transport reports a lost cursor by rejecting `open` with `JetStreamResumeError('retention-gap', ...)`. The new `JetStreamReducerCheckpoint` and `ResumableJetStreamLease` types describe the kept pair and the lease.
