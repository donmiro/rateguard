# Security policy

## Supported versions

| Version | Supported |
|---|---|
| 0.10.x | yes |
| 0.9.x and older | no |

## Reporting a vulnerability

Please do not open a public issue. Report it privately through GitHub:
**Security → Report a vulnerability** on this repository. You will get an
answer within a week; a fix, if one is needed, goes out as a patch release,
with credit to you unless you prefer otherwise.

## What is and is not a vulnerability

A node refuses to start until gossip is signed, or until it is told to run
without a signature (`insecure_gossip(true)`, or `--insecure-gossip` on the
sidecar). Unsigned, the protocol trusts its network: anyone who can reach
the UDP port can join the cluster, announce demand that shifts the shares, or
declare members dead or gone. That is the documented behaviour of an
unsigned cluster, not a vulnerability. Signing authenticates datagrams and
does not encrypt them: whoever can see the traffic can read it.

Keep the port on a private network or behind a firewall that admits only your
own instances, signed or not.

Worth reporting privately, for example:

- a datagram that makes a node panic, hang, or allocate without bound;
- a way to make `check()` admit far more than the documented bounds without
  access to the gossip port, through the keys of requests alone;
- memory that grows without bound under any traffic.
