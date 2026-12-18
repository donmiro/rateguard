# Shares, not counters

A fleet that limits each instance on its own admits about `N` times the limit:
every instance counts only the requests it sees. The usual repairs are a
counter everyone shares, or a request sent to the one node that owns the key.
Both put the network on the path of the request, or, when they try not to,
let the fleet admit more as it grows. rateguard does neither. The measurement
is the [accuracy report](how-it-works.md#accuracy).

## Gossiping the count

Each instance keeps a counter and gossips it. A check adds the counters it
has heard and compares the sum with the limit. Nothing in that sum is the
present: a count arrives after the requests it describes, and a lost message
takes it away until the next round.

While a count is missing, every instance sees a total below the truth. Each
one still has room, and each one uses it. The requests admitted in that gap
are real, and the next round of counts does not undo them. With more
instances the gap is larger — more counters to collect, more of the limit
spent before the sum catches up — so the overshoot grows with `N`. A hot key,
the one every instance is asked for, is where this shows; a key that lives on
one instance barely gossips at all.

That is the shape of an embedded gossip limiter that ships counts (a
G-counter, a CRDT of hits). It is the right shape for a soft cap. It is not
a bound you can write down for a fleet of fifty.

## Asking the owner

Give every key a home instance, by a hash of the key, and send the check
there. The home holds the only counter, so the count is exact, and a lost
reply is a failed check rather than a quiet extra admission. [Gubernator](https://github.com/gubernator-io/gubernator)
works this way: consistent hashing, the request answered by the peer that
owns the key. The cost is the round trip. The home is also a single place
the key's traffic waits on; batching and a cache in front of it exist
because of that.

Its `GLOBAL` behaviour skips the round trip and answers from a local cache,
reconciling afterwards. That is an approximate limit again, closest in spirit
to a gossiped count: fast, and briefly over when the cache is behind.

## Shipping the demand

rateguard never ships a count. Each instance gossips how much traffic it is
*offered* for a hot key — attempts, not admissions, so a small share does not
pretend the demand went away. Every instance then computes the same function
of what it has heard:

```text
share = R·β/N + R·(1 − β)·my_demand / total_demand
```

`β` is `0.05`. The floor `R·β/N` is carved out of `R`, so when every instance
sees the same demands the shares add up to `R`, and an instance with no
traffic yet can still admit its first requests. The check spends that share
on a local GCRA. It does not wait for a peer, and it does not add a number
another instance has already spent.

What is late is the share, not the count. A share that is late by a round is
a share that is a bit wrong, and the error is bounded by the
[partition policy](how-it-works.md#network-partitions): hold the last shares,
let each side run at `R`, or pin a minority to the floor. The accuracy report
runs those on the simulator. On five instances with the traffic piled onto
one of them, the fleet settles at `1.00 R` and no second goes over `1.01 R`.
A split is the table's other rows, not a surprise.

Two costs stay, and they are not the count's costs. Hearing every peer takes
a round trip out and back, so a large fleet is slow to leave the floor — on
the order of `N` rounds, a few seconds at twenty instances. And one key
checked on every core of one instance queues on a single word; the
[performance](how-it-works.md#performance) table is the number. Neither grows
the limit the way a missing count does.

## What this is not

A shared counter in Redis, or a check sent to a key's owner, when an extra
admission is a real loss: billing, a prepaid balance, a cap set by a
regulator. Those want a single count. rateguard is the limit that protects a
backend, an upstream quota, or a noisy tenant, where being over by a measured
margin during a partition is the trade for not calling the network on the
request.
