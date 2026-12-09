---
'@natsail/jetstream': minor
---

Drive processor consumer administration from one table of consumer fields and one recovery boundary rule.

Breaking:

- `JetStreamProcessorReconciliationError` no longer picks a code from the first drifted field. The codes `ack-policy`, `push-consumer`, `filter-mismatch`, `start-mismatch`, `ack-wait-mismatch`, `max-deliver-mismatch`, `max-ack-pending-mismatch`, and `replay-policy-mismatch` are gone. A drift rejection now has code `reconciliation-rejected`. Read `error.result.editableDrift` and `error.result.immutableDrift` to see which fields differ.

Fixes:

- A processor that starts on an existing consumer with acknowledged work now records the acknowledgement floor as its recovery boundary, so recreating a deleted owned consumer does not replay work that was already acknowledged.
- `refresh()` and `reconcile()` clear the controller's cached `active` and `state` when the consumer no longer exists, instead of showing the deleted consumer.
- A recovering owned processor that reconnects to the consumer it recreated from its recovery boundary no longer reports `deliverPolicy` and `startSequence` drift. Before, `driftPolicy: 'error'` and `'update-editable'` failed the processor and `'recreate-owned'` recreated the consumer again. NATSail now records the boundary in the `natsail.io/processor-resume-after` metadata key and adopts a start sequence only when that marker proves it, so an operator-replaced or out-of-range owned consumer is reported as drift instead of being adopted. The key is reserved in `metadata`.
- A consumer recreated from a boundary equal to the configured start uses the configured start, so a `start: 'all'` consumer recovered or recreated before any acknowledgement keeps `DeliverPolicy.All`.
- Owned recreation and recovery use one boundary: the consumer's safe boundary, capped at the processor's recovery boundary so a moved consumer cannot skip unprocessed messages, and raised to the configured start so a lower boundary does not recreate the consumer on every reconcile.
- A failed replacement rolls back to a consumer the original config accepts. The rollback is capped at the processor's recovery boundary, never moves before the original consumer's own start, and never applies the new configured start. It keeps the original config when its own start is the boundary, otherwise it writes a start sequence with the resume marker.
- After `delete()`, or when the consumer is missing and no recovery boundary applies, the controller creates the consumer from the configured `start` again instead of an earlier adopted start sequence.
- NATSail records the replacement boundary before it deletes an owned consumer for recreation, so a delete that removes the consumer but fails does not lose it.
- If an owned consumer is deleted for recreation and both the replacement and the rollback fail, the controller clears its cached state and the next `reconcile()` recreates from the same boundary. A recovering processor carries that boundary into its next attempt instead of recreating a `start: 'new'` consumer at the current tail. The controller forgets that boundary once it sees a live consumer or deletes it.
- `memoryStorage: false` no longer reports false drift, since the server omits `mem_storage` for file-backed consumers.
- Owned recreation refuses a consumer whose delivery policy has no safe boundary (for example `last`) instead of replaying the whole stream.
- The controller copies its options when created and `inspect()` returns copies, so mutating either no longer causes false drift.

Changes:

- The controller builds its normalized desired configuration once and rebuilds it only when its effective start changes, instead of on every `inspect()`.
