---
'@natsail/jetstream': patch
---

An owned `processJetStream()` lease now deletes only the consumer it opened when it closes or fails. Before, it deleted any NATSail-owned consumer under the same name, so a replacement that another controller created while the lease waited to recover was removed too.
