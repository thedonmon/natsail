# @natsail/browser-broker

## 0.3.1

### Patch Changes

- Updated dependencies [70367d1]
  - @natsail/session@0.8.0

## 0.3.0

### Minor Changes

- 2a07017: A tab that hides or unmounts a chat now resumes from its own state and cursor. `client.createSource()` returns a `CursorSessionSource`: `source(accept, { after: cursor })` attaches after a cursor, and `source(accept)` still starts from the start. The source keeps no cursor between leases; keep it with `createResumableReducingSessionSource()` and a registry with `retain`.

  The worker serves a lease from the shared physical source when its retained log holds everything after the lease's cursor, or everything from the start. Otherwise it opens a private physical source for that lease, passing the cursor to `createSource` as `resumeAfter`, and closes it when the lease detaches. A truncated log no longer sends `resume-required`. The worker sends it when a source fails with `BrowserBrokerResumeRequiredError`, and the lease then fails with that error class.

  A lease becomes ready only after the tab applied every batch the worker queued before the source was ready, so a resumed value never shows as live before its catch-up. A lease that joins an existing source with cursors from the start now receives the retained log first instead of only later deliveries. A source without cursors, such as a Core subscription, is joined live.

### Patch Changes

- Updated dependencies [6e13776]
  - @natsail/session@0.7.0

## 0.2.0

### Minor Changes

- 3971025: Keep the SharedWorker broker's per-delivery cost linear in the number of tabs.

  Breaking:

  - `parseBrowserBrokerCommand` and `parseBrowserBrokerMessage` are no longer exported. They were protocol internals with no use outside the package. The worker and client still validate every message.

  Fixes:

  - The worker no longer recounts every queued item across all tabs on each delivery, batch, and acknowledgement. It keeps running per-tab and total counters instead, and does no queue telemetry work when no telemetry sink is set. With 500 tabs on one source, a delivery went from about 4.7 ms to about 0.36 ms.
  - The client now fails its leases with `invalid-state` instead of `invalid-command` when the worker sends a message with a malformed field, such as a bad cursor or batch item, and `stats()` rejects a malformed result the same way. `invalid-command` stays reserved for commands the tab sent.
  - A tab whose port closes while it is attaching no longer leaves a subscription, its physical source, or queued items behind in the worker, no longer restarts a failed source it will never use, and gets `unavailable` instead of success when its port fails during the attach.
  - A tab that opens a source while another tab attaches to the same key and then closes no longer ends up attached to a source that was already torn down. The worker opens and registers a source in the same step that adds its first subscription.
  - `close()` on the worker host now waits for tabs that were already closing.
  - A live source that delivers invalid data or an invalid cursor now fails every attached tab with `source-failed` and is released, so the next attach opens a fresh source. Before, the item was dropped and no tab was told. An attach or reconnect that races this failure now gets `source-failed` for that lease only, instead of `unavailable`, which made the client drop a healthy port.

- 4dc8c67: Give the telemetry reporter counter, gauge and duration methods and make JetStream deliveries cheaper to measure.

  Breaking:

  - `NatsailTelemetryReporter` no longer has `record(event)`. Adapter code calls `counter(name, value, attributes?)`, `gauge(name, value, attributes?)` or `duration(name, startedAt, attributes?)` instead. Each one does nothing without a sink, stamps `at` from the clock, and never throws.
  - Sinks now receive frozen attribute objects. A sink that changed the attributes it was given must copy them first.
  - Events now always have an `attributes` key. It is `undefined` when the event has no attributes.
  - `natsail.jetstream.replay.remaining` is now sampled. It is reported when the lease phase changes and after every 100th replayed delivery, instead of after every delivery.

  Changes:

  - The reporter caches merged attributes per frozen attributes object and skips merging when it has no attributes of its own. JetStream ordered and processor deliveries and Core publish and request now pass frozen constant attributes, so they no longer build attribute objects per message.
  - A duration that is negative, infinite or not a number is reported as 0.

### Patch Changes

- d8211c9: Require nats.js 3.5.0 and Effect 4.1.3, and recover a browser broker tab whose worker was relaunched.

  Breaking:

  - `@natsail/effect` now needs `effect` 4.1.3 or later. Before 4.1.3, `Effect.raceFirst` could drop what its losing side had already taken, so `jetStreamStates` could lose its last snapshot before going idle and show stale state.

  Fixes:

  - `@natsail/core` and `@natsail/jetstream` now need `@nats-io/nats-core` and `@nats-io/jetstream` 3.5.0 and declare Node 22, which nats.js 3.5.0 requires. On 3.4.0, an ordered consumer dropped `inactiveThresholdMs` after its first reset and fell back to 5 minutes.
  - `@natsail/browser-broker` says hello again and reattaches its leases when the worker answers `not-connected`. WebKit relaunches a SharedWorker when the tab hosting it closes and hands the other tabs' ports to the new worker, which then rejected every command until the app called `reconnect()`.

  Changes:

  - `@natsail/core` reports the new nats.js `authenticatorPending` status as an `authenticator-pending` diagnostic, and its README documents async authenticators and `waitOnFirstConnect` as a function.
  - `@natsail/effect` uses `Stream.callback` directly, since Effect now routes registration failures into the Stream.
  - `@natsail/jetstream` sends only the filter field it needs when a processor's filters change, since nats.js now replaces both.

- Updated dependencies [8051016]
- Updated dependencies [18eb356]
- Updated dependencies [3e3ad1d]
- Updated dependencies [c479b8c]
- Updated dependencies [d8211c9]
- Updated dependencies [d1b63ba]
- Updated dependencies [4dc8c67]
  - @natsail/core@0.7.0
  - @natsail/session@0.6.0

## 0.1.3

### Patch Changes

- Updated dependencies [28984b3]
- Updated dependencies [28984b3]
  - @natsail/core@0.6.0
  - @natsail/session@0.5.1

## 0.1.2

### Patch Changes

- Updated dependencies [4bca28d]
  - @natsail/core@0.5.0
  - @natsail/session@0.5.0

## 0.1.1

### Patch Changes

- Updated dependencies [ca0e5c3]
  - @natsail/core@0.4.0
  - @natsail/session@0.4.1

## 0.1.0

### Minor Changes

- 8273c15: Add a protocol-v1 SharedWorker browser broker with SessionSource sharing, immutable tenant/auth identity, identity-scoped credential failure, brokered publish/request operations, ordered publishes, per-tab cursor acknowledgements, bounded transferable batches, retained reattach recovery, heartbeat and idle-runtime cleanup, fallback policy, and Stage 1 telemetry.

### Patch Changes

- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
- Updated dependencies [8273c15]
  - @natsail/core@0.3.0
  - @natsail/session@0.4.0
