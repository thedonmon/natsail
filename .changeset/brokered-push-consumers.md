---
'@natsail/jetstream': minor
---

Read a server-brokered JetStream push consumer when the client has no `$JS.API` permissions. Reducing sessions accept a `transport` with the application's `open` and `close` requests in place of `stream` and `filter`, and `createBrokeredJetStreamSessionSource()` returns a delivery source that can start after a saved stream sequence. NATSail answers flow control and stalled heartbeats, checks the delivery sequence, and reopens after the last applied sequence on a gap, missed heartbeats, a reconnect, or a failed open.
