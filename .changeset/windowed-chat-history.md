---
'@natsail/jetstream': minor
---

Add `defineWindowedJetStreamSession()` and `createWindowedJetStreamSessionSource()`, whose state keeps only the newest `window` messages, so a long chat keeps bounded memory. The default `start: 'tail'` reads only those newest messages and then consumes from the stream's last sequence, with no gap and no duplicate. Add `loadEarlierJetStreamMessages()`, which reads one page of older messages for a filter through direct get, with a scan bound, and returns them oldest first with a cursor for the next page. A missing stream or one without `allow_direct` fails with `JetStreamDirectGetError`. The JetStream README has a chat panel recipe that joins the two.
