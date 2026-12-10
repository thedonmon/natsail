---
'@natsail/react': minor
---

New `useNatsJetStreamReplayProgress(definition)` returns `{ delivered, remaining }` while a reducing session defined with `replayProgressMs` builds state, and `undefined` otherwise. `useNatsJetStreamReducer()` and `useNatsJetStreamReducerSelector()` no longer re-render for a snapshot that changes only replay progress. A reacquired hook that keeps its last state on screen shows the new session's progress over it.
