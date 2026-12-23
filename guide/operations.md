# Operating a fleet

What to watch once more than a handful of instances share a limit.

## Size and learning

A node that has just joined, or a key that has just turned hot, stays at the
floor `R × β / N` until its flow-updating estimate has mixed. That takes on
the order of `3 · log₂(N)` protocol periods, not `N` periods of hearing every
peer. At the default 200 ms, fifty instances leave the floor in a few seconds.

`stats().learning` is true while that hold is on. A node that never hears a
peer still leaves the floor after the stale window, so a silent peer cannot
pin the fleet forever.

## Membership cap

`max_members` defaults to 8192. Size it for the fleet plus every address that
churned in the last 10 minutes. Steady growth of `members_refused` means the
cap is too low or unsigned gossip is flooding the table. While the table is
full every key sits at the floor.

## Signing and salt

Gossip is refused at start unless it is signed or `insecure_gossip(true)` says
the network is trusted. Rotate the secret in three steps; never jump from
`required` to `off`. Change the key salt only by restarting every instance at
once. A mismatched salt fingerprint shows in `rejected_datagrams.mismatched_salt`.

## What to alert on

- `rateguard_running` drops: the background task died, every key is at the floor.
- `rateguard_held{reason="members_full"}`: the member table refused a newcomer.
- `members_refused` grows in a legitimate fleet: raise `max_members`.
- `rejected_datagrams.bad_tag` or `unsigned` grows: a rotation step did not
  reach every pod, or a stranger can speak to the gossip port.

## Rolling deploy

Call `leave()` or send SIGTERM to the sidecar so peers take the share at once.
A crash looks like a failure: suspicion, then HoldDown. Restart one instance
at a time. After a restart the node learns again before it takes a full share.

The Kubernetes example is [`rateguard-sidecar/examples/kubernetes.yaml`](../rateguard-sidecar/examples/kubernetes.yaml):
headless Service for seeds, Secret for the gossip secret and the key salt,
metrics on `--metrics-listen`.
