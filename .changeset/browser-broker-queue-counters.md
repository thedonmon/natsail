---
'@natsail/browser-broker': minor
---

Keep the SharedWorker broker's per-delivery cost linear in the number of tabs.

Breaking:

- `parseBrowserBrokerCommand` and `parseBrowserBrokerMessage` are no longer exported. They were protocol internals with no use outside the package. The worker and client still validate every message.

Fixes:

- The worker no longer recounts every queued item across all tabs on each delivery, batch, and acknowledgement. It keeps running per-tab and total counters instead, and does no queue telemetry work when no telemetry sink is set. With 500 tabs on one source, a delivery went from about 4.7 ms to about 0.36 ms.
- The client now fails its leases with `invalid-state` instead of `invalid-command` when the worker sends a message with a malformed field, such as a bad cursor or batch item, and `stats()` rejects a malformed result the same way. `invalid-command` stays reserved for commands the tab sent.
- A tab whose port closes while it is attaching no longer leaves a subscription, its physical source, or queued items behind in the worker, no longer restarts a failed source it will never use, and gets `unavailable` instead of success when its port fails during the attach.
- A tab that opens a source while another tab attaches to the same key and then closes no longer ends up attached to a source that was already torn down. The worker opens and registers a source in the same step that adds its first subscription.
- `close()` on the worker host now waits for tabs that were already closing.
- A live source that delivers invalid data or an invalid cursor now fails every attached tab with `source-failed` and is released, so the next attach opens a fresh source. Before, the item was dropped and no tab was told. An attach or reconnect that races this failure now gets `source-failed` for that lease only, instead of `unavailable`, which made the client drop a healthy port.
