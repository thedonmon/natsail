---
'@natsail/browser-broker': minor
---

A tab that hides or unmounts a chat now resumes from its own state and cursor. `client.createSource()` returns a `CursorSessionSource`: `source(accept, { after: cursor })` attaches after a cursor, and `source(accept)` still starts from the start. The source keeps no cursor between leases; keep it with `createResumableReducingSessionSource()` and a registry with `retain`.

The worker serves a lease from the shared physical source when its retained log holds everything after the lease's cursor, or everything from the start. Otherwise it opens a private physical source for that lease, passing the cursor to `createSource` as `resumeAfter`, and closes it when the lease detaches. A truncated log no longer sends `resume-required`. The worker sends it when a source fails with `BrowserBrokerResumeRequiredError`, and the lease then fails with that error class.

A lease becomes ready only after the tab applied every batch the worker queued before the source was ready, so a resumed value never shows as live before its catch-up. A lease that joins an existing source from the start now receives the retained log first instead of only later deliveries.
