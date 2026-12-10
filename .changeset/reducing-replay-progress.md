---
'@natsail/jetstream': minor
---

A reducing session can publish replay progress with the new `replayProgressMs` option. While it builds state, it publishes at most once per interval a snapshot that keeps the last published `data` and `phase` and changes only `replay.delivered` and `replay.remaining`, so a selector on `data` does not re-render. A reducing session now also rebuilds from the start whenever the stream can no longer serve its cursor (`retention-gap`, or a recreated or different stream), not only when resuming a kept checkpoint, under the same guard as a broker restart.
