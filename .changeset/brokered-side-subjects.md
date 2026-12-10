---
'@natsail/jetstream': minor
---

A brokered transport can listen to side subjects for a session with `listen(subject, read)` in `open`. Each message can queue a side value in order with deliveries, which a reducer folds with the new optional `reduceSide` and a delivery-level source receives through the new `side` option, or it can refuse the session, restart it from the start, or reopen it after its cursor. A broker can also return a `handle` from `open`: the lease passes the newest one back to later opens and to `close`, which now gets a `reason` of `reopen`, `suspend`, or `close`, and a kept checkpoint carries it into the resumed lease. The close of a failed attempt's consumer now waits until the next attempt opens or the lease ends.
