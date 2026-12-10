---
'@natsail/jetstream': patch
---

An owned `processJetStream()` lease now deletes only the consumer it reconciled or opened when it closes or fails. Before, it deleted any NATSail-owned consumer under the same name: a replacement that another controller created while the lease waited to recover, or a consumer the lease rejected for drift and never used. A lease whose consumer another controller already deleted now closes cleanly instead of rejecting with consumer not found.
