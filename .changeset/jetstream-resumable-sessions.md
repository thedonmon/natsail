---
'@natsail/jetstream': minor
---

Reducing JetStream sessions, ordered or brokered, now resume through a session registry created with `retain`. A released session keeps its reduced state and the cursor folded into it, and the next acquire shows that state at once and opens its consumer after the kept cursor instead of replaying the stream. If the stream no longer holds the message after that cursor, or was recreated, the session rebuilds once from its configured start. A brokered transport reports a lost cursor by rejecting `open` with `JetStreamResumeError('retention-gap', ...)`. A brokered transport now requires a `scope` that names its view; it is part of the session contract, so a kept checkpoint is only resumed on the same view, and a delivery from a stream other than the kept cursor's rebuilds the session once. The new `JetStreamReducerCheckpoint` and `ResumableJetStreamLease` types describe the kept pair and the lease.
