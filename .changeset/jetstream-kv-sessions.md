---
'@natsail/jetstream': minor
---

Add `defineKvSession()` and `createKvSessionSource()` for watching a JetStream KV bucket as a shared `ReadonlyMap<string, T>` session, and `start: 'last-per-subject'` for ordered consumers and sessions.

KV sessions hydrate with `last-per-subject`, publish the hydrated map once at catch-up, and copy the map at most once per live batch so a published map never changes. Deletes, purges, and `Nats-Marker-Reason` TTL markers remove keys without decoding. A missing bucket fails at once with `JetStreamKvBucketNotFoundError`, and decode errors stay terminal. When recovery finds its cursor behind the stream's retained history, the session replays `last-per-subject` into a new map at once instead of failing, without using a recovery attempt or delay. A session that closes or fails while its catch-up waits to publish does not publish `live`. Overlapping `keys` patterns and `liveBatchMs: 0` are rejected when the session is defined.

Ordered sessions now treat the server's overlapping filter subjects error as terminal instead of retrying it.
