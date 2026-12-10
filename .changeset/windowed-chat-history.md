---
'@natsail/jetstream': minor
---

Add `defineWindowedJetStreamSession()` and `createWindowedJetStreamSessionSource()`, whose state keeps only the newest `window` messages, so a long chat keeps bounded memory. Add `loadEarlierJetStreamMessages()`, which reads one page of older messages for a filter through direct get, with a scan bound, and returns them oldest first with a cursor for the next page. The JetStream README has a chat panel recipe that joins the two.
