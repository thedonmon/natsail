---
'@natsail/rxjs': minor
---

`observeNatsJetStreamState()` drops `liveBatchMs` in favor of `batchPolicy` (16ms by default; `{ maxItems: 1 }` emits every state), and skips states that change only replay progress. New `observeNatsJetStreamReplayProgress()` emits `{ delivered, remaining }` while a session builds state.
