---
'@natsail/session': minor
---

A definition can set `retain: false` so the registry closes its session on release and never resumes it from a kept checkpoint, even with `retain` on. Every acquire of a key must agree on it. A resumable reducing source now publishes `resuming` instead of `replaying` while it resumes from a checkpoint, and for the kept value it publishes on suspend.
