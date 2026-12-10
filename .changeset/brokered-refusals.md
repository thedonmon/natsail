---
'@natsail/jetstream': minor
---

A brokered transport can end a session for good by rejecting `open` with the new `BrokeredJetStreamRefusedError(reason)`. The lease fails with that error and is never retried, so the UI can show a refusal apart from a broker that is only unavailable for now. The README also shows how a broker without a truncation flag can detect a lost cursor.
