---
'@natsail/jetstream': patch
---

- A reducing JetStream session no longer moves its cursor backward at catch-up. When a live batch was reduced while the replaying snapshot was still being accepted, the first live snapshot carried that batch's state with the older replay cursor.
- Ordered consumers and sessions reject an unknown `start` string with a `TypeError` before connecting, instead of creating a consumer with an invalid start sequence.
