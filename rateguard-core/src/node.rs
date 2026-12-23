//! One cluster member: the limiter and the membership protocol behind one
//! sans-I/O interface.
//!
//! [`Node::check`] answers requests directly. [`Node::handle`] takes
//! everything that comes from outside, a tick or a datagram, and returns the
//! datagrams to send.
//!
//! The membership protocol is SWIM (Das, Gupta, Motivala, 2002). Every
//! protocol period a node probes one peer, going round-robin over a shuffled
//! list. With no ACK within `ack_timeout` it asks `indirect_probes` other
//! peers to probe it (PING-REQ). With no answer by the end of the period the
//! peer becomes a suspect, and a suspicion nobody refutes becomes death
//! after `suspicion_timeout`. News rides on every message.
//!
//! On top of the paper:
//!
//! - Every message opens with the sender's own record, so whoever hears from
//!   a node knows it. That is the whole join protocol: a newcomer knocks on a
//!   seed and learns the others as they probe it.
//! - A peer held as suspect or dead hears it on every message sent to it,
//!   not only while the news is in the gossip buffer: it is the one node
//!   that can refute it.
//! - A peer that announces itself alive below the incarnation we hold for
//!   it, restarted at 0 before anyone noticed, hears our record of it the
//!   same way and outbids it. Otherwise its later leave would be older than
//!   what the cluster holds, and dropped.
//! - Every `reconnect_interval` the probe goes to a random dead member or
//!   unknown seed instead. Without it, two sides that buried each other
//!   would never speak again.

use rateguard_proto::{self as proto, Address, DemandReport, KeyDemand, Message, Status, Update};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use crate::{
    aggregate::FlowTable,
    allocation::{self, View},
    boundary::{Action, Event, PeerId},
    gcra::{Decision, Nanos, Quota},
    gossip::{self, Gossip},
    limiter::{Config, KeyRates, Limit, Limiter, Tally},
    member::{Applied, MemberTable},
    membership::{Change, Membership},
    partition::{self, PartitionPolicy, SizeHistory},
    peer_demand::{self, PeerDemand},
    rng::Rng,
};

const ONE_MS: Nanos = 1_000_000;

/// How long a node without a majority keeps counting it against the size it
/// last saw, by default: an hour. See [`PartitionPolicy::Quorum`].
pub const DEFAULT_QUORUM_MEMORY: Nanos = 3_600_000 * ONE_MS;

/// The most members a node keeps in its table by default, the dead not yet
/// forgotten and itself included; see [`Node::set_max_members`]. Room for
/// a fleet of a few thousand with a rolling deploy's churn on top.
pub const DEFAULT_MAX_MEMBERS: usize = 8192;

// How many rounds a share has to stay up before it is applied. A peer
// recomputes its shares once a round, so up to a round after it has heard
// this node's demand; until then it still holds the share it had. Were this
// node to take more at once, the two would overlap: falling at once and
// rising two rounds late, the peers give up first.
const RISE_DELAY_ROUNDS: usize = 2;
/// Computed shares kept behind the one just made. The median of this
/// history plus the new share is what gets applied: a step up still waits
/// until the higher value is the middle, and a slow key's ripple, which
/// swings inside one second, is not pinned to its trough.
const SHARE_HISTORY: usize = RISE_DELAY_ROUNDS * 2;

/// The parameters of the membership protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SwimConfig {
    /// T: one probe per period, and the period of the allocation round.
    pub protocol_period: Nanos,
    /// How long to wait for a direct ACK before asking helpers. Shorter
    /// than the period, which must leave room for the indirect round trip.
    pub ack_timeout: Nanos,
    /// k: how many helpers a PING-REQ goes to.
    pub indirect_probes: usize,
    /// How long a suspect has to refute before it is declared dead.
    pub suspicion_timeout: Nanos,
    /// How often a probe goes to a dead member or an unknown seed instead.
    pub reconnect_interval: Nanos,
    /// How long a dead member is remembered.
    pub tombstone_ttl: Nanos,
}
impl Default for SwimConfig {
    // The ACK gets half the period; the other half is for the PING-REQ round
    // trip through a helper. The suspicion outlasts the 5 s GC pause of the
    // chaos scenarios, with room left for the paused node to hear of it and
    // refute. A reconnect every 2 s takes one round in ten from failure
    // detection.
    fn default() -> Self {
        Self {
            protocol_period: 200 * ONE_MS,
            ack_timeout: 100 * ONE_MS,
            indirect_probes: 3,
            suspicion_timeout: 6_000 * ONE_MS,
            reconnect_interval: 2_000 * ONE_MS,
            tombstone_ttl: 600_000 * ONE_MS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Probe {
    target: PeerId,
    seq: u32,
    sent_at: Nanos,
    helpers: Option<Vec<PeerId>>,
    /// Flow-table generation when the ping left: an ACK is applied only if
    /// no other exchange landed meanwhile.
    flow_gen: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Relay {
    requester: PeerId,
    seq: u32,
    target: PeerId,
    expires_at: Nanos,
}

/// One cluster member.
pub struct Node {
    limiter: Limiter,
    members: MemberTable,
    gossip: Gossip,
    swim: SwimConfig,
    rng: Rng,
    seeds: Vec<(PeerId, Address)>,
    order: Vec<PeerId>,
    next: usize,
    seq: u32,
    probe: Option<Probe>,
    relays: BTreeMap<u32, Relay>,
    next_round_at: Nanos,
    next_reconnect_at: Nanos,
    last_round: Option<Nanos>,
    last_now: Nanos,
    actions: Vec<Action>,
    peer_demand: PeerDemand,
    flows: FlowTable,
    flow_gen: u64,
    last_flow: BTreeMap<PeerId, (u32, u32)>,
    /// Last Ping and Ack rounds whose flow exchange was applied, so a
    /// duplicate or a replay of the same round cannot apply it twice.
    last_flow_ping: BTreeMap<PeerId, (u32, u32)>,
    last_flow_ack: BTreeMap<PeerId, (u32, u32)>,
    round_number: u32,
    epoch: u32,
    own_demand: Vec<KeyDemand>,
    policy: PartitionPolicy,
    sizes: SizeHistory,
    held_size: usize,
    quorum_size: usize,
    quorum_memory: Nanos,
    without_quorum_since: Option<Nanos>,
    floored_until: Nanos,
    joined_at: Option<Nanos>,
    expects_peers: bool,
    last_heard: BTreeMap<PeerId, Nanos>,
    reported: VecDeque<(Nanos, Vec<KeyDemand>)>,
    // Peers whose last message announced them alive at an incarnation
    // below the one we hold: restarted, and nobody told them.
    behind: BTreeSet<PeerId>,
    // Newcomers being told of the live members, with the last one told;
    // see `outgoing`. Live members only: no larger than the table.
    introducing: BTreeMap<PeerId, Option<PeerId>>,
    recent_shares: BTreeMap<u64, [f64; SHARE_HISTORY]>,
    left: bool,
    held: Held,
    identity_conflicts: u64,
    /// Demand reports ignored: the sender's salt fingerprint did not match.
    mismatched_salt: u64,
    /// Fingerprint this node puts on its demand reports.
    key_salt_fp: u32,
    // When the full table last refused news of a live newcomer.
    last_refused_at: Option<Nanos>,
    // When a peer last answered our ping with "my table is full".
    excluded_at: Option<Nanos>,
    // Live newcomers the full table refused, so they can be pinged again.
    // Capped at max_members: a flood cannot grow it. An answer refreshes
    // the hold; silence lets it lapse after tombstone_ttl.
    denied: BTreeMap<PeerId, Address>,
    // The sender just refused, for the reply about to be sent. Gone at the
    // next event: the caller looks the address up before then.
    reply_to: Option<(PeerId, Address)>,
}

/// Why a node holds every key at the floor `R·β/N`, if it does; see
/// [`Node::held`]. More than one reason may hold at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct Held {
    /// It has seeds, or expects peers, and has not joined anyone yet.
    pub joining: bool,
    /// It has joined, but its peers may not have heard its demand yet.
    pub learning: bool,
    /// Under `Quorum`, it has lost its majority, or regained it too
    /// recently to have been heard.
    pub without_quorum: bool,
    /// Its member table refused a live newcomer for being full, or a peer
    /// answered its ping with a full table, within the last
    /// `tombstone_ttl`: there are nodes it cannot count, nor see the
    /// demand of. See [`Node::set_max_members`].
    pub members_full: bool,
}
/// The sizes of a node's collections; see [`Node::footprint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Footprint {
    /// Keys with limiter state, hot or cold.
    pub tracked_keys: usize,
    /// Keys in the hot set.
    pub hot_keys: usize,
    /// Keys the peers reported, over all peers.
    pub peer_demand_keys: usize,
    /// Members known, the dead not yet forgotten and this node included.
    pub members: usize,
    /// Peers with a time of last message.
    pub last_heard: usize,
    /// Membership news waiting to be spread.
    pub gossip: usize,
    /// This node's own past reports, kept to date its demand.
    pub reported_rounds: usize,
    /// Keys over those reports.
    pub reported_keys: usize,
    /// Keys with recent shares, for the delay on a rising share.
    pub recent_shares: usize,
    /// PING-REQs being relayed.
    pub relays: usize,
    /// Peers in the probe order.
    pub probe_order: usize,
    /// Newcomers refused for a full table, kept so they can be probed again.
    pub denied: usize,
}

impl Node {
    /// A node alone in its cluster. `seed` drives its random choices, so the
    /// same seed replays the same run.
    ///
    /// A run's seed must differ from the last run's under the same ID, as
    /// the `rateguard` runtime's does by mixing in wall-clock entropy: the
    /// probe sequence numbers and the epoch of the demand reports are drawn
    /// from it, and with the same seed again the replies an earlier run
    /// was sent, replayed, can match this run's probes and keep a dead peer
    /// alive.
    ///
    /// `incarnation` is where this run starts, and it only rises from
    /// there. The runtime passes seconds since the Unix epoch, so a
    /// restart is newer than any leave the previous run sent: a recording
    /// of that leave cannot remove the new run once its tombstone is
    /// forgotten. `u32::MAX` is held back by one, so a suspicion can still
    /// be refuted. A test that replays one seed passes 0.
    ///
    /// # Panics
    ///
    /// If the timeouts do not fit together, see the messages for each.
    pub fn new(
        config: Config,
        swim: SwimConfig,
        local: PeerId,
        addr: Address,
        seed: u64,
        incarnation: u32,
    ) -> Self {
        assert!(swim.protocol_period > 0, "protocol_period must be > 0");
        assert!(
            swim.ack_timeout > 0 && swim.ack_timeout < swim.protocol_period,
            "the ACK timeout must leave part of the period for the indirect probe"
        );
        assert!(
            swim.suspicion_timeout >= swim.protocol_period,
            "a suspicion shorter than a protocol period expires before anyone can refute it"
        );
        assert!(
            swim.reconnect_interval >= swim.protocol_period,
            "a reconnect more often than once a period would replace every probe"
        );
        assert!(
            swim.tombstone_ttl >= swim.suspicion_timeout,
            "a tombstone must outlive the gossip of the death, or a late echo resurrects it"
        );

        // Drawn apart from `rng`, so as not to shift the random choices a
        // seed replays. The `seq` starts at a random value too, so ACKs
        // recorded from an earlier run (or another node) answer none of this
        // run's probes and cannot keep a dead peer alive.
        let mut apart = Rng::new(!seed);
        let epoch = apart.next_u64() as u32;
        let seq = apart.next_u64() as u32;

        let mut members = MemberTable::new(local, addr);
        members.start_at(incarnation);
        members.set_max(DEFAULT_MAX_MEMBERS);

        Self {
            limiter: Limiter::new(config),
            members,
            gossip: Gossip::new(),
            swim,
            rng: Rng::new(seed),
            seeds: Vec::new(),
            order: Vec::new(),
            next: 0,
            seq,
            probe: None,
            relays: BTreeMap::new(),
            next_round_at: 0,
            next_reconnect_at: 0,
            last_round: None,
            last_now: 0,
            actions: Vec::new(),
            peer_demand: PeerDemand::new(),
            flows: FlowTable::new(),
            flow_gen: 0,
            last_flow: BTreeMap::new(),
            last_flow_ping: BTreeMap::new(),
            last_flow_ack: BTreeMap::new(),
            round_number: 0,
            epoch,
            own_demand: Vec::new(),
            policy: PartitionPolicy::default(),
            sizes: SizeHistory::new(hold_of(PartitionPolicy::default())),
            held_size: 0,
            quorum_size: 1,
            quorum_memory: DEFAULT_QUORUM_MEMORY,
            without_quorum_since: None,
            floored_until: 0,
            joined_at: None,
            expects_peers: false,
            last_heard: BTreeMap::new(),
            reported: VecDeque::new(),
            behind: BTreeSet::new(),
            introducing: BTreeMap::new(),
            recent_shares: BTreeMap::new(),
            left: false,
            held: Held::default(),
            identity_conflicts: 0,
            mismatched_salt: 0,
            key_salt_fp: 0,
            last_refused_at: None,
            excluded_at: None,
            denied: BTreeMap::new(),
            reply_to: None,
        }
    }

    /// Adds a peer as alive without asking it: static membership, for tests
    /// and fixed fleets. A node that does not know the cluster joins it
    /// through [`add_seed`](Node::add_seed) instead.
    pub fn introduce(&mut self, peer: PeerId, addr: Address) {
        assert_ne!(peer, self.members.local(), "a node is not its own peer");
        let now = self.last_now;
        let update = Update {
            member: peer.get(),
            addr,
            incarnation: 0,
            status: Status::Alive,
        };
        if self.members.apply(update, now) == Applied::Refused {
            self.last_refused_at = Some(now);
            self.refresh_cap(now);
        } else {
            // Static membership is not discovered: there is no address to
            // check, and the caller already trusts the peer.
            self.members.confirm(peer);
        }
    }

    /// Adds an address to join through. A seed is not a member until it
    /// answers, carrying its own record like every message does. While the
    /// node has no peers it knocks on a seed every round; later the seeds it
    /// has lost touch with join the reconnect rotation, which heals a split
    /// even after both sides have forgotten each other.
    pub fn add_seed(&mut self, seed: PeerId, addr: Address) {
        assert_ne!(
            seed,
            self.members.local(),
            "a node cannot join through itself"
        );
        if !self.seeds.iter().any(|&(known, _)| known == seed) {
            self.seeds.push((seed, addr));
        }
        self.refresh_cap(self.last_now);
    }

    /// Whether to wait to join even with no seed to join through yet: for
    /// seeds still to be found, such as a DNS name nobody is behind yet.
    /// Until the node joins it holds every key at the floor, as it does with
    /// seeds, rather than take itself for a cluster of one. `false` once it
    /// turns out to be the whole fleet.
    pub fn expect_peers(&mut self, expected: bool) {
        self.expects_peers = expected;
        self.refresh_cap(self.last_now);
    }

    /// Forgets an address to join through, for seeds that come and go, such
    /// as the addresses a DNS name resolves to. A member that was a seed
    /// stays a member.
    pub fn remove_seed(&mut self, seed: PeerId) {
        self.seeds.retain(|&(known, _)| known != seed);
        self.refresh_cap(self.last_now);
    }

    /// Counts what a runtime that enforces in its own table collected for
    /// a key whose limit is `limit`: attempts, denials and shadow denials;
    /// [`quota`](Node::quota) is the way back.
    ///
    /// # Panics
    ///
    /// If `now` is earlier than a time already seen, or the limit is out of
    /// range, as for [`Limiter::check_in`].
    pub fn record(&mut self, key: u64, tally: Tally, limit: Limit, now: Nanos) {
        self.advance(now);
        let cluster_size = self.share_size();
        self.limiter.record(key, tally, limit, now, cluster_size);
    }

    /// The key's requests, denials and shadow denials a second, if it is
    /// tracked; see [`Limiter::key_rates`].
    pub fn key_rates(&self, key: u64) -> Option<KeyRates> {
        self.limiter.key_rates(key)
    }

    /// The quota `key` is held to after the last round, every cap included.
    pub fn quota(&self, key: u64) -> Option<Quota> {
        self.limiter.quota(key)
    }

    /// The quota a key not seen before starts with, at the config's limit.
    pub fn new_key_quota(&self) -> Quota {
        self.new_key_quota_in(self.limiter.config().limit)
    }

    /// The quota a key not seen before starts with in `limit`.
    pub fn new_key_quota_in(&self, limit: Limit) -> Quota {
        self.limiter.new_key_quota(limit, self.share_size())
    }

    /// The rate a key not seen before starts with, as a part of its R, every
    /// cap included: for a runtime that sizes a new key's quota itself.
    pub fn new_key_factor(&self) -> f64 {
        self.limiter.new_key_factor(self.share_size())
    }

    /// Up to `k` keys with the most denials lately, in denials a second,
    /// most denied first; see [`Limiter::most_denied`].
    pub fn most_denied(&self, k: usize) -> Vec<(u64, KeyRates)> {
        self.limiter.most_denied(k)
    }

    /// Up to `k` keys with the most shadow denials lately, most first; see
    /// [`Limiter::most_shadow_denied`].
    pub fn most_shadow_denied(&self, k: usize) -> Vec<(u64, KeyRates)> {
        self.limiter.most_shadow_denied(k)
    }

    /// Whether the key has state on this node.
    pub fn is_tracked(&self, key: u64) -> bool {
        self.limiter.tracked(key)
    }

    /// Where to send to `peer`: a member's own address, a seed's, or one
    /// the full table just refused, so the refusal can be told back.
    pub fn address(&self, peer: PeerId) -> Option<Address> {
        self.members
            .address(peer)
            .or_else(|| {
                self.seeds
                    .iter()
                    .find(|&&(seed, _)| seed == peer)
                    .map(|&(_, addr)| addr)
            })
            .or_else(|| self.denied.get(&peer).copied())
            .or_else(|| {
                self.reply_to
                    .filter(|(id, _)| *id == peer)
                    .map(|(_, addr)| addr)
            })
    }

    /// How many members are live, alive or suspect, this node included.
    /// A peer heard of but not yet answered is live here, so it gets
    /// probed, and is not in N until it answers; see
    /// [`counted_size`](Node::counted_size).
    pub fn cluster_size(&self) -> usize {
        self.members.cluster_size()
    }

    /// What the node does when its cluster shrinks; see [`PartitionPolicy`].
    pub fn set_partition_policy(&mut self, policy: PartitionPolicy) {
        self.policy = policy;
        self.sizes = SizeHistory::new(hold_of(policy));
        self.held_size = 0;
        self.refresh_cap(self.last_now);
    }

    /// How long a node without a majority keeps counting it against the
    /// size it last saw ([`DEFAULT_QUORUM_MEMORY`] unless set); see
    /// [`PartitionPolicy::Quorum`].
    pub fn set_quorum_memory(&mut self, memory: Nanos) {
        self.quorum_memory = memory;
    }

    /// The most members the node keeps, the dead not yet forgotten and
    /// itself included ([`DEFAULT_MAX_MEMBERS`] unless set). News of a
    /// stranger is refused while the table is full, and counted in
    /// [`members_refused`](Node::members_refused); nobody is evicted for
    /// it, under a lower cap either, and news of the members known is
    /// taken as ever. A slot frees when a dead member is forgotten.
    ///
    /// Size it for the fleet plus every address that churned within the
    /// last `tombstone_ttl`: the dead keep their slots until forgotten, so
    /// about twice the fleet for rolling deploys that give pods new
    /// addresses. For a `tombstone_ttl` after it refused a live newcomer,
    /// or after a peer answered its ping with a full table, the node
    /// shares the limit as if `n` nodes were up and holds every key at the
    /// floor `R·β/n` (see [`Held::members_full`]): there are nodes it
    /// cannot count. A ping the full table refuses is answered with
    /// [`Message::Full`], and the refused
    /// addresses are probed again, so the hold lasts while they still
    /// answer and lapses once they do not. Raise the cap when
    /// [`members_refused`](Node::members_refused) grows in a legitimate
    /// fleet: over it the fleet stays within R by sitting at that floor.
    ///
    /// The cap bounds memory, not availability: with unsigned gossip a
    /// stranger can fill the table with made-up members. One that never
    /// answers a ping is not part of N; a host that answers on many ports
    /// is, up to the cap, and the real newcomers then wait for slots.
    /// Only signing keeps strangers out.
    ///
    /// # Panics
    ///
    /// If `n` is 0: the table always holds the node itself.
    pub fn set_max_members(&mut self, n: usize) {
        self.members.set_max(n);
    }

    /// The cap set with [`set_max_members`](Node::set_max_members).
    pub fn max_members(&self) -> usize {
        self.members.max()
    }

    /// How many times news of a stranger was refused because the member
    /// table was full. Steady growth means a cluster bigger than
    /// [`max_members`](Node::max_members), or a flood of made-up members.
    pub fn members_refused(&self) -> u64 {
        self.members.refused()
    }

    /// The policy set with [`set_partition_policy`](Node::set_partition_policy).
    pub fn partition_policy(&self) -> PartitionPolicy {
        self.policy
    }

    // N as allocation sees it: members this node has checked, or under
    // HoldDown the largest of the hold. A peer merely heard of is not in
    // it: naming an address is free, answering a ping sent there is not.
    // It times how long the peers' demand is kept, and how long learning
    // lasts; the limit is shared over `share_size`.
    fn allocation_size(&self) -> usize {
        self.members.verified().max(self.held_size)
    }

    // N as the limit is shared over it, cold and hot keys alike (spec
    // §4.1): `allocation_size`, but at least max_members while a live
    // newcomer refused for a full table may still be up. We know such a
    // node exists, not how many do, and a share over too few nodes admits
    // more than R across the fleet; so the node errs strict and shares as
    // if the table were full of live members. A refused node that is real
    // keeps knocking, so the hold lasts as long as the overflow; one that
    // is gone is forgotten by its peers within a tombstone_ttl, and so is
    // the hold here. The refused node's demand is unseen as well, so every
    // key is held at the floor over this N meanwhile (see refresh_cap).
    //
    // A flood of made-up members no longer moves the shares by being
    // counted: an address that never answers our ping stays out of N.
    // Once the table is full the hold above applies, on a node that was
    // itself refused as well as on one that did the refusing. The refused
    // addresses are probed again, so a newcomer that is still up refreshes
    // the hold by answering, and one that is gone lets it lapse. A host
    // that answers on many ports is confirmed up to the cap. Not used to
    // time staleness: that would keep the peers' demand and this node's
    // past reports as long as a fleet of max_members needs, for a refusal.
    fn share_size(&self) -> usize {
        let size = self.allocation_size();
        if self.refusing(self.last_now) {
            size.max(self.members.max())
        } else {
            size
        }
    }

    // Whether a live newcomer was refused for a full table within the last
    // tombstone_ttl.
    fn refusing(&self, now: Nanos) -> bool {
        let fresh = |at: Option<Nanos>| {
            at.is_some_and(|at| now < at.saturating_add(self.swim.tombstone_ttl))
        };
        fresh(self.last_refused_at) || fresh(self.excluded_at)
    }

    /// The N the limit is shared out over. A peer counts once it has
    /// answered a ping this node sent to its address, or was introduced;
    /// one merely heard of does not, however large
    /// [`cluster_size`](Node::cluster_size) has grown. Under `HoldDown` a
    /// lost member is still held for the hold, and for a `tombstone_ttl`
    /// after the full table refused a live newcomer N is at least
    /// [`max_members`](Node::max_members).
    pub fn counted_size(&self) -> usize {
        self.share_size()
    }

    /// Why every key is held at the floor, as of the last round or change
    /// of seeds.
    pub fn held(&self) -> Held {
        self.held
    }

    /// The member table, read only.
    pub fn members(&self) -> &MemberTable {
        &self.members
    }

    /// The peer probed this period that has not answered yet.
    pub fn awaiting_ack(&self) -> Option<PeerId> {
        self.probe.as_ref().map(|probe| probe.target)
    }

    /// When the last protocol round ran.
    pub fn last_round(&self) -> Option<Nanos> {
        self.last_round
    }

    /// How much the node holds, collection by collection: what guarantee 4
    /// of the spec bounds by the config and the cluster size.
    pub fn footprint(&self) -> Footprint {
        Footprint {
            tracked_keys: self.limiter.tracked_keys(),
            hot_keys: self.limiter.hot_keys(),
            peer_demand_keys: self.peer_demand.len() + self.flows.len(),
            members: self.members.known(),
            last_heard: self.last_heard.len(),
            gossip: self.gossip.len(),
            reported_rounds: self.reported.len(),
            reported_keys: self.reported.iter().map(|(_, keys)| keys.len()).sum(),
            recent_shares: self.recent_shares.len(),
            relays: self.relays.len(),
            probe_order: self.order.len(),
            denied: self.denied.len(),
        }
    }

    /// The limiter, read only.
    pub fn limiter(&self) -> &Limiter {
        &self.limiter
    }

    /// This node's flow-updating estimate of the average demand for `key`.
    pub fn flow_estimate(&self, key: u64) -> f64 {
        self.flows.estimate(key)
    }

    /// Successful flow exchanges so far.
    pub fn flow_exchanges(&self) -> u64 {
        self.flows.exchanges()
    }

    /// What the peers told this node about their demand.
    pub fn peer_demand(&self) -> &PeerDemand {
        &self.peer_demand
    }

    /// The hot path: admits or denies a request for `key`. No I/O, no
    /// locks, and the same latency whatever the state of the cluster.
    ///
    /// # Panics
    ///
    /// If `now` is earlier than a time already seen: time running backwards
    /// would break GCRA silently.
    pub fn check(&mut self, key: u64, now: Nanos) -> Decision {
        self.check_in(key, self.limiter.config().limit, now)
    }

    /// Like [`check`](Self::check), spending `cost` units. See
    /// [`Limiter::check_n`](crate::limiter::Limiter::check_n).
    ///
    /// # Panics
    ///
    /// As [`check`](Self::check), and if `cost` is 0 or above the limit's
    /// burst.
    pub fn check_n(&mut self, key: u64, cost: u32, now: Nanos) -> Decision {
        self.check_in_n(key, self.limiter.config().limit, cost, now)
    }

    /// Like [`check`](Node::check), for a key with a limit of its own.
    ///
    /// # Panics
    ///
    /// As [`check`](Node::check), and if the limit is out of range, as for
    /// [`Limiter::check_in`].
    pub fn check_in(&mut self, key: u64, limit: Limit, now: Nanos) -> Decision {
        self.check_in_n(key, limit, 1, now)
    }

    /// Like [`check_in`](Self::check_in), spending `cost` units.
    ///
    /// # Panics
    ///
    /// As [`check_in`](Self::check_in), and if `cost` is 0 or above
    /// `limit`'s burst.
    pub fn check_in_n(&mut self, key: u64, limit: Limit, cost: u32, now: Nanos) -> Decision {
        self.advance(now);
        self.limiter
            .check_in_n(key, limit, now, self.share_size(), cost)
    }

    /// Like [`check_in`](Node::check_in), with what the limit `shadow`,
    /// only tried out, would have decided, as
    /// [`Limiter::check_in_traced`] tells it: for a caller that enforces
    /// here, as the simulator does. The decision is `check_in`'s.
    ///
    /// # Panics
    ///
    /// As [`check_in`](Node::check_in), for either limit.
    pub fn check_in_traced(
        &mut self,
        key: u64,
        limit: Limit,
        shadow: Option<Limit>,
        now: Nanos,
    ) -> (Decision, Option<Decision>) {
        self.advance(now);
        let cluster_size = self.share_size();
        self.limiter
            .check_in_traced(key, limit, shadow, now, cluster_size)
    }

    /// Handles an event and returns the datagrams to send.
    ///
    /// A tick may, and should, come more often than the protocol period: the
    /// round runs once per period, the timeouts are checked on every tick.
    /// For the ACK timeout to mean anything the tick must come at least that
    /// often, and for rounds to keep their period exactly its interval
    /// should divide the period.
    ///
    /// # Panics
    ///
    /// If `now` is earlier than a time already seen.
    pub fn handle(&mut self, event: Event<'_>, now: Nanos) -> &[Action] {
        self.advance(now);
        self.actions.clear();
        // The address of a sender refused during the previous event has
        // been used, or was never needed.
        self.reply_to = None;
        if self.left {
            return &self.actions;
        }

        match event {
            Event::Tick => {
                for dead in self
                    .members
                    .expire_suspects(now, self.swim.suspicion_timeout)
                {
                    self.gossip.push(dead);
                }
                let members = &self.members;
                self.introducing.retain(|&peer, _| {
                    matches!(members.status(peer), Some(Status::Alive | Status::Suspect))
                });
                if self.members.forget_dead(now, self.swim.tombstone_ttl) > 0 {
                    let members = &self.members;
                    self.last_heard
                        .retain(|&peer, _| members.status(peer).is_some());
                    self.behind.retain(|&peer| members.status(peer).is_some());
                }
                self.relays.retain(|_, relay| relay.expires_at > now);
                if now >= self.next_round_at {
                    self.round(now);
                }
                self.escalate(now);
            }
            Event::MessageReceived { from, bytes } => self.receive(from, bytes, now),
        }

        &self.actions
    }

    /// Leaves the cluster for good: tells every live peer that this
    /// node is stopping, so that they take its share at once instead of
    /// first suspecting it and then, under
    /// [`HoldDown`](PartitionPolicy::HoldDown), holding its share for a
    /// split that is not one. A peer the datagram does not reach finds the
    /// death by probing, as after a crash.
    ///
    /// The node is done afterwards: [`handle`](Node::handle) does nothing
    /// more, lest it refute its own death. Whatever it still admits comes
    /// on top of the limit, since its peers no longer count it.
    pub fn leave(&mut self, now: Nanos) -> &[Action] {
        self.advance(now);
        self.actions.clear();
        if self.left {
            return &self.actions;
        }
        self.left = true;
        // Dead beats Alive within one incarnation, so no new one is needed.
        let own = Update {
            status: Status::Dead,
            ..self
                .members
                .update_about(self.members.local())
                .expect("a node always knows itself")
        };
        // Twice: a lost datagram only falls back to the crash path, but a
        // second costs nothing, and a repeat changes nothing at the peer.
        let peers = self.members.peers().to_vec();
        for peer in peers {
            for _ in 0..2 {
                self.send(peer, &Message::Leave { updates: vec![own] });
            }
        }
        &self.actions
    }

    /// How many times this node has had to outbid an `Alive` record of
    /// itself that it did not make: a newer incarnation of its own ID,
    /// spread by someone else. A restart that starts above the incarnation
    /// the cluster still holds is taken as this node and adds nothing.
    /// Steady growth means two instances advertise one address.
    pub fn identity_conflicts(&self) -> u64 {
        self.identity_conflicts
    }

    /// Demand reports refused for a mismatched salt fingerprint.
    pub fn mismatched_salt(&self) -> u64 {
        self.mismatched_salt
    }

    /// The fingerprint placed on this node's demand reports. Zero if unsalted.
    pub fn set_key_salt_fp(&mut self, fp: u32) {
        self.key_salt_fp = fp;
    }

    /// Whether the node has [left](Node::leave).
    pub fn has_left(&self) -> bool {
        self.left
    }

    fn round(&mut self, now: Nanos) {
        self.next_round_at = now + self.swim.protocol_period;
        self.last_round = Some(now);

        if let Some(missed) = self.probe.take()
            && let Some(suspicion) = self.members.suspect(missed.target, now)
        {
            self.gossip.push(suspicion);
        }
        self.apply_policy(now);
        self.sync_flows();
        self.apply_shares(now);
        self.sync_flows();
        self.report_demand(now);
        self.follow_changes(now);
        let stale = peer_demand::stale_after_rounds(self.allocation_size());
        self.peer_demand.expire(
            now,
            (stale * self.swim.protocol_period).saturating_add(hold_of(self.policy)),
        );

        // Reconnect: once in a while the probe goes to someone we have lost
        // instead. Nobody probes the dead, so after a mutual burial nothing
        // would ever be said that one side could refute. A node with no one
        // to probe spends every round on it: that is how it joins.
        let target = if now >= self.next_reconnect_at
            && let Some(lost) = self.random_lost()
        {
            self.next_reconnect_at = now + self.swim.reconnect_interval;
            Some(lost)
        } else if let Some(target) = self.next_target() {
            Some(target)
        } else {
            self.random_lost()
        };
        if let Some(target) = target {
            self.ping(target, now);
        }
    }

    fn random_lost(&mut self) -> Option<PeerId> {
        let lost: Vec<PeerId> = self
            .members
            .dead()
            .chain(
                self.seeds
                    .iter()
                    .map(|&(seed, _)| seed)
                    .filter(|&seed| self.members.status(seed).is_none()),
            )
            .chain(
                self.denied
                    .keys()
                    .copied()
                    .filter(|&peer| self.members.status(peer).is_none()),
            )
            .collect();
        if lost.is_empty() {
            return None;
        }
        let pick = self.rng.up_to(lost.len() as u64 - 1) as usize;
        Some(lost[pick])
    }

    fn ping(&mut self, target: PeerId, now: Nanos) {
        let seq = self.next_seq();
        self.probe = Some(Probe {
            target,
            seq,
            sent_at: now,
            helpers: None,
            flow_gen: self.flow_gen,
        });
        let updates = self.outgoing(target);
        let demand = self.outgoing_demand(target);
        self.send(
            target,
            &Message::Ping {
                seq,
                updates,
                demand,
            },
        );
    }

    // SWIM's indirect probe: a target that did not answer us may still answer
    // others, and then the fault is in our link, not in the target.
    fn escalate(&mut self, now: Nanos) {
        let Some(probe) = &self.probe else {
            return;
        };
        if probe.helpers.is_some() || now < probe.sent_at + self.swim.ack_timeout {
            return;
        }
        let (target, seq) = (probe.target, probe.seq);

        let mut helpers: Vec<PeerId> = self
            .members
            .peers()
            .iter()
            .copied()
            .filter(|&peer| {
                peer != target
                    && self.members.status(peer) == Some(Status::Alive)
                    && self.members.is_confirmed(peer)
            })
            .collect();
        self.rng.shuffle(&mut helpers);
        helpers.truncate(self.swim.indirect_probes);

        for &helper in &helpers {
            let updates = self.outgoing(helper);
            let demand = self.outgoing_demand(helper);
            self.send(
                helper,
                &Message::PingReq {
                    seq,
                    target: target.get(),
                    updates,
                    demand,
                },
            );
        }
        if let Some(probe) = &mut self.probe {
            probe.helpers = Some(helpers);
        }
    }

    // SWIM inserts a newcomer at a random place among the peers still to be
    // probed this round, so it is probed within the round it joined.
    fn follow_changes(&mut self, now: Nanos) {
        for change in self.members.drain_changes() {
            match change {
                Change::Joined(peer) if !self.order[self.next..].contains(&peer) => {
                    let remaining = (self.order.len() - self.next) as u64;
                    let at = self.next + self.rng.up_to(remaining) as usize;
                    self.order.insert(at, peer);
                }
                Change::Joined(_) => {}
                // A peer that left on purpose has nothing to hold, even a
                // report that reached us after its leave.
                Change::Left(peer) if self.members.has_departed(peer) => {
                    self.peer_demand.forget(peer);
                    self.flows.drop_peer(peer.get());
                }
                Change::Left(peer) => {
                    self.peer_demand.leave(peer, now, hold_of(self.policy));
                    self.flows.drop_peer(peer.get());
                }
            }
        }
    }

    fn next_target(&mut self) -> Option<PeerId> {
        if let Some(target) = self.take_live() {
            return Some(target);
        }
        self.order.clear();
        self.order.extend_from_slice(self.members.peers());
        self.rng.shuffle(&mut self.order);
        self.next = 0;
        self.take_live()
    }

    fn take_live(&mut self) -> Option<PeerId> {
        while let Some(&peer) = self.order.get(self.next) {
            self.next += 1;
            if self.members.peers().binary_search(&peer).is_ok() {
                return Some(peer);
            }
        }
        None
    }

    // News is applied before the reply is built: a suspect answers the PING
    // that told it of the suspicion with an ACK that already refutes it.
    fn receive(&mut self, from: PeerId, bytes: &[u8], now: Nanos) {
        // A node may hear itself, through a seed list that names it under
        // another address or a transport that loops back; it is not its
        // own peer.
        if from == self.members.local() {
            return;
        }
        let Ok(message) = proto::decode(bytes) else {
            return;
        };
        // A leave says one thing, about its own sender; anything else in
        // that shape is not one.
        if let Message::Leave { updates } = &message
            && !matches!(updates.as_slice(), [own] if own.member == from.get() && own.status == Status::Dead)
        {
            return;
        }
        // A peer that opens with an `Alive` older than the one we hold for
        // it came back below that record: a clock that went backwards, or
        // a run that started at 0. Unless told, its next leave is older
        // than our record and dropped as stale. Any other opening clears
        // the mark: the peer caught up, or says something else of itself.
        let held = self.members.update_about(from);
        let behind = matches!(
            (message.updates().first(), held),
            (Some(own), Some(held))
                if own.member == from.get()
                    && own.status == Status::Alive
                    && held.status == Status::Alive
                    && held.incarnation > own.incarnation
        );
        if behind {
            self.behind.insert(from);
        } else {
            self.behind.remove(&from);
        }
        let newcomer = !matches!(
            self.members.status(from),
            Some(Status::Alive | Status::Suspect)
        );
        let mut refused_sender = false;
        for &update in message.updates() {
            if self.learn(update, now) == Applied::Refused
                && update.member == from.get()
                && update.status != Status::Dead
            {
                refused_sender = true;
                self.reply_to = Some((from, update.addr));
            }
        }
        if let Message::Leave { .. } = message {
            self.depart(from);
            return;
        }
        // A newcomer, or a member back from the dead, heard first hand. News
        // of a join is sent a few times and dropped: the members that joined
        // while it was away may be news it will never hear, and it would
        // count the cluster short, take the share of a smaller one, and
        // never ping them to be counted in turn. It is told of them all.
        if newcomer && self.members.status(from) == Some(Status::Alive) {
            self.introducing.insert(from, None);
        }
        // Only members are heard of: a stranger that does not introduce
        // itself would grow the table without bound.
        if self.members.status(from).is_some() {
            self.last_heard.insert(from, now);
        }
        // Demand comes first hand and whole, in every message; an empty
        // report says the peer has no hot key. A message with no report
        // has no round to order it by, and changes nothing. One sent before
        // a leave may arrive after it, and is too late. A sender the full
        // table refused is not a member and leaves nothing behind.
        // An ACK to our own ping is the check that `from` receives at the
        // address we sent it to. It has to land before the demand below:
        // the same datagram both proves the peer and carries its report.
        // A peer merely heard of stays out, or one opening under a new ID
        // every datagram would lower every share.
        if let Message::Ack { seq, .. } = &message
            && self.direct_probe_ack(from, *seq)
        {
            self.members.confirm(from);
        }
        // Only a checked peer's demand moves a share. A report from an
        // address we have not reached would otherwise hand it part of R.
        let snapshot_before = self.peer_demand.snapshot_id(from);
        // A replay of a previous run carries an older incarnation. Its
        // demand epoch looks like a restart this node never saw, and the
        // estimate in it is from that run.
        if !behind
            && self.members.is_confirmed(from)
            && !self.members.has_departed(from)
            && let Some(report) = message
                .demand()
                .iter()
                .find(|report| report.origin == from.get())
        {
            self.apply_peer_demand(from, report, now);
        }
        let snapshot_taken = self.peer_demand.snapshot_id(from) != snapshot_before;
        match message {
            Message::Ping { seq, .. } if refused_sender => self.tell_full(from, seq),
            Message::Ping {
                seq, ref demand, ..
            } => {
                let snapshot = self.outgoing_demand(from);
                if !behind && snapshot_taken && self.take_flow_round(from, demand, true) {
                    self.apply_flows(from, demand);
                }
                self.ack_with(from, seq, snapshot);
            }
            Message::Ack {
                seq, ref demand, ..
            } => {
                if self.direct_probe_ack(from, seq)
                    && self
                        .probe
                        .as_ref()
                        .is_some_and(|probe| probe.flow_gen == self.flow_gen)
                    && !behind
                    && self.report_is_current(from, demand)
                    && self.take_flow_round(from, demand, false)
                {
                    self.apply_flows(from, demand);
                }
                self.acknowledged(from, seq, demand, now);
            }
            Message::PingReq { seq, target, .. } => self.relay(from, seq, PeerId::new(target), now),
            Message::Full { seq, .. } => self.told_full(from, seq),
            Message::Leave { .. } => unreachable!("handled above"),
            // A message this version does not know changes nothing.
            _ => {}
        }
    }

    // A peer that left on purpose admits nothing more: whatever HoldDown
    // would hold for it, its demand and its place in the cluster size, is
    // released at once, and Quorum no longer counts it among the dead. Its
    // death itself was learned with the message and is gossiped on; the
    // peers that hear of it only that way hold it as after a crash.
    fn depart(&mut self, peer: PeerId) {
        // Not dead: we know of a later incarnation, the leave is old news.
        if !self.members.depart(peer) {
            return;
        }
        self.behind.remove(&peer);
        self.introducing.remove(&peer);
        self.peer_demand.forget(peer);
        self.flows.drop_peer(peer.get());
        self.last_flow.remove(&peer);
        self.last_flow_ping.remove(&peer);
        self.last_flow_ack.remove(&peer);
        self.last_heard.remove(&peer);
        if let Some(since) = self.members.joined_at(peer) {
            self.sizes.forget_one(since);
        }
        // The size a majority is counted against counted it too.
        let known = self.known_for_quorum();
        self.quorum_size = self.quorum_size.saturating_sub(1).max(known);
    }

    // The members a majority is counted against: the live, and the dead
    // that may yet be serving on the other side of a split.
    fn known_for_quorum(&self) -> usize {
        self.members.verified()
            + self
                .members
                .dead()
                .filter(|&peer| !self.members.has_departed(peer) && self.members.is_confirmed(peer))
                .count()
    }

    // The ACK in hand answers the ping we sent to `from` itself, not one a
    // helper forwarded. A helper can invent that answer; the address we
    // pinged cannot hide that it saw the sequence.
    fn direct_probe_ack(&self, from: PeerId, seq: u32) -> bool {
        self.probe
            .as_ref()
            .is_some_and(|probe| probe.target == from && probe.seq == seq)
    }

    // An ACK relayed by a helper carries the target's report: the one way
    // its demand reaches a requester that cannot hear it directly, on a
    // link that fails one way only.
    fn acknowledged(&mut self, from: PeerId, seq: u32, demand: &[DemandReport], now: Nanos) {
        if let Some(probe) = &self.probe
            && probe.seq == seq
        {
            let target = probe.target;
            let by_helper = probe
                .helpers
                .as_ref()
                .is_some_and(|helpers| helpers.contains(&from));
            if from == target || by_helper {
                if by_helper
                    && self.members.is_confirmed(target)
                    && !self.members.has_departed(target)
                    && let Some(report) = demand.iter().find(|r| r.origin == target.get())
                {
                    self.apply_peer_demand(target, report, now);
                }
                self.probe = None;
                return;
            }
        }
        if self
            .relays
            .get(&seq)
            .is_some_and(|relay| relay.target == from)
            && let Some(relay) = self.relays.remove(&seq)
        {
            // The target's report in place of ours: two full reports would
            // not fit one datagram, and a message without ours changes
            // nothing at the requester.
            let theirs = demand
                .iter()
                .filter(|report| report.origin == from.get())
                .cloned()
                .collect();
            let updates = self.outgoing(relay.requester);
            self.send(
                relay.requester,
                &Message::Ack {
                    seq: relay.seq,
                    updates,
                    demand: theirs,
                },
            );
        }
    }

    fn relay(&mut self, requester: PeerId, seq: u32, target: PeerId, now: Nanos) {
        if target == self.members.local() {
            self.ack(requester, seq);
            return;
        }
        let own = self.next_seq();
        self.relays.insert(
            own,
            Relay {
                requester,
                seq,
                target,
                expires_at: now + self.swim.protocol_period,
            },
        );
        let updates = self.outgoing(target);
        let demand = self.outgoing_demand(target);
        self.send(
            target,
            &Message::Ping {
                seq: own,
                updates,
                demand,
            },
        );
    }

    fn ack(&mut self, to: PeerId, seq: u32) {
        let demand = self.outgoing_demand(to);
        self.ack_with(to, seq, demand);
    }

    fn ack_with(&mut self, to: PeerId, seq: u32, demand: Vec<DemandReport>) {
        let updates = self.outgoing(to);
        self.send(
            to,
            &Message::Ack {
                seq,
                updates,
                demand,
            },
        );
    }

    fn next_seq(&mut self) -> u32 {
        self.seq = self.seq.wrapping_add(1);
        self.seq
    }

    fn learn(&mut self, update: Update, now: Nanos) -> Applied {
        let applied = self.members.apply(update, now);
        match applied {
            Applied::Ignored => {}
            // A refused stranger is not passed on either: the peers have
            // tables of their own to keep. A live one may be serving
            // requests this node cannot count, and from now on N is held
            // up for it (see `share_size`). A dead one serves nothing, and
            // a tombstone echoed past its forgetting must not hold N up.
            // The address is kept, capped, so a later probe can see whether
            // it is still up and refresh the hold.
            Applied::Refused => {
                if update.status != Status::Dead {
                    self.last_refused_at = Some(now);
                    self.remember_denied(PeerId::new(update.member), update.addr);
                    if !self.held.members_full {
                        self.refresh_cap(now);
                    }
                }
            }
            Applied::Accepted { .. } => {
                self.denied.remove(&PeerId::new(update.member));
                self.gossip.push(update);
            }
            Applied::Refuted(alive) => {
                // An `Alive` of ours we did not make: another instance under
                // our ID, now or before a restart.
                if update.status == Status::Alive {
                    self.identity_conflicts += 1;
                }
                self.gossip.push(alive);
            }
        }
        applied
    }

    // At most max_members refused addresses: the table bounds memory, and
    // this list must not become a second unbounded one. One already kept is
    // updated. Past the cap a new one is still answered, through `reply_to`,
    // but not probed again.
    fn remember_denied(&mut self, peer: PeerId, addr: Address) {
        if peer == self.members.local() {
            return;
        }
        if self.denied.contains_key(&peer) || self.denied.len() < self.members.max() {
            self.denied.insert(peer, addr);
        }
    }

    // "My table is full." Echoes the ping's seq, so only the node we probed
    // can say it. The probe is done: they are alive, and not to be suspected
    // for skipping the Ack.
    fn tell_full(&mut self, to: PeerId, seq: u32) {
        let own = self
            .members
            .update_about(self.members.local())
            .expect("a node always knows itself");
        self.send(
            to,
            &Message::Full {
                seq,
                updates: vec![own],
            },
        );
    }

    fn told_full(&mut self, from: PeerId, seq: u32) {
        if !self.direct_probe_ack(from, seq) {
            return;
        }
        self.excluded_at = Some(self.last_now);
        self.probe = None;
        if !self.held.members_full {
            self.refresh_cap(self.last_now);
        }
    }

    // Every message opens with the sender's own record: whoever hears from us
    // learns that we exist and in which incarnation. That is how a newcomer
    // joins and how a forgotten member comes back.
    //
    // Whoever we hold as suspect or dead hears it from us on every message,
    // not only while the news is in the buffer: it is the one node that can
    // refute it, and a death nobody repeats to the dead is never undone. A
    // peer behind its own incarnation hears the `Alive` we hold in the same
    // slot: it outbids it, as a 0.7.0 node does too, and its leave counts
    // again.
    fn outgoing(&mut self, to: PeerId) -> Vec<Update> {
        let own = self
            .members
            .update_about(self.members.local())
            .expect("a node always knows itself");
        let accusation = self
            .members
            .update_about(to)
            .filter(|update| update.status != Status::Alive || self.behind.contains(&to));
        let room = proto::MAX_UPDATES - 1 - usize::from(accusation.is_some());
        let limit = gossip::retransmit_limit(self.members.cluster_size());

        let mut updates = vec![own];
        updates.extend(
            self.gossip
                .take(room, limit)
                .into_iter()
                .filter(|&update| update != own),
        );
        if let Some(accusation) = accusation
            && !updates.contains(&accusation)
        {
            updates.push(accusation);
        }
        // A newcomer hears of every live member, in the room the message
        // has left, from where the last message to it stopped.
        if let Some(&start) = self.introducing.get(&to) {
            let mut last = start;
            let mut all_told = false;
            while updates.len() < proto::MAX_UPDATES {
                let Some(update) = self.members.next_live_after(last) else {
                    all_told = true;
                    break;
                };
                last = Some(PeerId::new(update.member));
                if update.member != to.get() && updates.iter().all(|u| u.member != update.member) {
                    updates.push(update);
                }
            }
            if all_told {
                self.introducing.remove(&to);
            } else {
                self.introducing.insert(to, last);
            }
        }
        updates
    }

    // A key some peer holds hot by its own demand is hot here too (spec
    // §4.1), and every hot key gets its share of the limit from the demand
    // the peers reported (spec §4.3). Until the node has been up long enough to hear
    // from every peer, what it has not heard may be demand: it learns, and
    // takes no more than an even split.
    // Spec §5.1. HoldDown holds the cluster size here, and the demand of
    // the peers that left in follow_changes. Quorum caps every key at the
    // floor while this node sees no majority of the cluster it knows: the
    // live peers, suspects not counted, against all of them, the dead too,
    // and those dead long enough to be forgotten as well.
    //
    // A node that regains its quorum stays at the floor until every peer
    // has had time to hear it: the majority forgot its demand during the
    // split and, until it hears it again, still hands all of R out among
    // itself.
    fn apply_policy(&mut self, now: Nanos) {
        let size = self.members.verified();
        self.held_size = self.sizes.record(now, size);
        if size > 1 && self.joined_at.is_none() {
            self.joined_at = Some(now);
        }

        // The dead are forgotten after tombstone_ttl, and a minority that
        // forgot them would take itself for the whole cluster. So the size a
        // majority is counted against grows at once but shrinks only while
        // this node has a majority of it.
        let alive = 1 + self
            .members
            .peers()
            .iter()
            .filter(|&&peer| {
                self.members.status(peer) == Some(Status::Alive) && self.members.is_confirmed(peer)
            })
            .count();
        let known = self.known_for_quorum();
        let mut counted = known.max(self.quorum_size);
        let mut quorum = partition::has_quorum(alive, counted);
        // Not forever, though: nodes that crashed and came back under new
        // addresses look the same as a split, and would hold the cluster at
        // the floor for good. Members missing for the quorum memory are
        // taken for gone.
        if quorum {
            self.without_quorum_since = None;
        } else {
            let since = *self.without_quorum_since.get_or_insert(now);
            if now.saturating_sub(since) >= self.quorum_memory {
                counted = known;
                quorum = partition::has_quorum(alive, counted);
            }
        }
        self.quorum_size = if quorum { known } else { counted };
        if self.policy == PartitionPolicy::Quorum && !quorum {
            let heard_within = peer_demand::stale_after_rounds(counted) * self.swim.protocol_period;
            self.floored_until = now + heard_within;
        }
        self.refresh_cap(now);
    }

    // The cap every key is held to, if any: the floor `R·β/N`, the one part
    // of the limit the rest of the cluster keeps for this node whatever it
    // knows of it.
    //
    // - Learning (spec §10.5): the peers have not heard this node's demand
    //   yet, so they hand all but its floor out among themselves.
    // - Waiting to join: a node with seeds, or told to expect peers, and no
    //   peer yet does not even know N. Taking itself for a cluster of one,
    //   it would hand out up to R on top of what the cluster it is about to
    //   join already shares. N is taken as itself and its seeds.
    //   Optimistic serves anyway, by definition.
    // - Quorum without a majority, see apply_policy.
    // - A full member table that refused a live newcomer, see share_size.
    fn refresh_cap(&mut self, now: Nanos) {
        // As a part of each key's own R.
        let beta = self.limiter.config().floor_factor;
        let floor = |known: usize| beta / known as f64;

        let waiting = self.joined_at.is_none() && (self.expects_peers || !self.seeds.is_empty());
        let held = Held {
            joining: waiting && self.policy != PartitionPolicy::Optimistic,
            learning: !waiting && !self.informed_since(self.joined_at.unwrap_or(0), now),
            without_quorum: self.policy == PartitionPolicy::Quorum && now < self.floored_until,
            members_full: self.refusing(now),
        };
        let mut caps = Vec::with_capacity(3);
        if held.joining {
            caps.push(floor(1 + self.seeds.len()));
        }
        if held.learning {
            caps.push(floor(self.share_size()));
        }
        if held.without_quorum {
            caps.push(floor(self.quorum_size));
        }
        // A node the full table refused has demand this one cannot see. A
        // slice of R in proportion to the demand seen leaves it out, and
        // the hot shares add up to more than R across the fleet, whatever
        // N they are taken over. The floor over max_members is the least
        // this node can take, and the fleet runs under the limit unless one
        // of the two gaps named at share_size lets it through: this softens
        // an overflow and does not guarantee R.
        if held.members_full {
            caps.push(floor(self.share_size()));
        }
        self.limiter.set_cap(caps.into_iter().reduce(f64::min));
        self.held = held;
    }

    // Learning (spec §10.5): whether every live peer has been heard since
    // `since`, and so, a message going each way, has most likely heard this
    // node's latest demand too. After stale_after_rounds it is taken as
    // done in any case, lest a peer that never gets through keep the node
    // learning forever.
    fn informed_since(&self, since: Nanos, now: Nanos) -> bool {
        let stale = peer_demand::stale_after_rounds(self.allocation_size());
        now >= since + stale * self.swim.protocol_period
            || self
                .members
                .peers()
                .iter()
                .all(|peer| self.last_heard.get(peer).is_some_and(|&at| at > since))
            || self.mixed_since(since, now)
    }

    // Flow updating mixes in O(log N) rounds. After that window, and after
    // at least one successful exchange when there is a peer, the floor can
    // lift even if some peer has not been heard first hand.
    fn mixed_since(&self, since: Nanos, now: Nanos) -> bool {
        let n = self.allocation_size();
        if n <= 1 {
            return true;
        }
        let need = aggregation_rounds(n);
        let elapsed = now.saturating_sub(since) / self.swim.protocol_period;
        elapsed >= need && self.flows.exchanges() > 0
    }

    // A key that has just turned hot here learns too: the peers have not
    // heard its demand here, and if it turned hot there at the same time,
    // this node has not heard theirs. Until every peer has been heard since
    // it turned hot, it gets the floor; a key that turns hot in this very
    // tick is not in the list yet and gets the floor as well, unless there
    // is nobody to wait for.
    fn apply_shares(&mut self, now: Nanos) {
        let cluster_size = self.share_size();
        let config = *self.limiter.config();
        let joined_at = self.joined_at.unwrap_or(0);
        let stale_window =
            peer_demand::stale_after_rounds(self.allocation_size()) * self.swim.protocol_period;
        let informed: BTreeSet<u64> = self
            .limiter
            .hot_demand()
            .into_iter()
            .map(|(key, ..)| key)
            .filter(|&key| {
                let since = self.limiter.hot_since(key).unwrap_or(now).max(joined_at);
                now >= since + stale_window || self.mixed_since(since, now)
            })
            .collect();
        let stale_done: BTreeSet<u64> = self
            .limiter
            .hot_demand()
            .into_iter()
            .map(|(key, ..)| key)
            .filter(|&key| {
                let since = self.limiter.hot_since(key).unwrap_or(now).max(joined_at);
                now >= since + stale_window
            })
            .collect();
        let alone = self.informed_since(now, now);
        let peers = &self.peer_demand;
        let flows = &self.flows;
        let previous = std::mem::take(&mut self.recent_shares);
        let mut recent = BTreeMap::new();
        self.limiter.tick_with_shares(
            now,
            cluster_size,
            |key| peers.hot_elsewhere(key),
            |key, own, limit| {
                let share = if !alone
                    && (!informed.contains(&key)
                        || (flows.exchanges() == 0 && !stale_done.contains(&key)))
                {
                    limit * config.floor_factor / cluster_size as f64
                } else {
                    allocation::share(View {
                        limit,
                        cluster_size,
                        floor_factor: config.floor_factor,
                        own,
                        others: {
                            if cluster_size <= 1
                                || (flows.exchanges() == 0 && stale_done.contains(&key))
                            {
                                0.0
                            } else {
                                let n = cluster_size as f64;
                                // A low estimate understates Σd and overshares.
                                let sum = (flows.estimate(key) * n).max(own);
                                (sum - own).max(0.0)
                            }
                        },
                    })
                };
                // The median of this round and the last few is the steady
                // share: a slow key's demand ripples inside a second, and
                // the minimum of that ripple would sit under the mean for
                // good. A step up still waits until the higher value is the
                // middle. A fall larger than the recent ripple is taken at
                // once, so a peer that has just been heard gives its share
                // up before the newcomer has risen into it.
                let past = previous
                    .get(&key)
                    .copied()
                    .unwrap_or([share; SHARE_HISTORY]);
                let mut samples = [share; SHARE_HISTORY + 1];
                samples[1..].copy_from_slice(&past);
                samples.sort_by(f64::total_cmp);
                let median = samples[SHARE_HISTORY / 2];
                let ripple = past.iter().copied().fold(0.0_f64, f64::max)
                    - past.iter().copied().fold(f64::MAX, f64::min);
                let applied = if share + ripple < median {
                    share
                } else {
                    median
                };
                let mut kept = [share; SHARE_HISTORY];
                kept[1..].copy_from_slice(&past[..SHARE_HISTORY - 1]);
                recent.insert(key, kept);
                applied
            },
        );
        self.recent_shares = recent;
    }

    // Once a round, right after the limiter has decided which keys are hot.
    // The whole hot set fits one report: hot_set_size is capped at
    // MAX_DEMAND_KEYS.
    fn report_demand(&mut self, now: Nanos) {
        self.round_number = self.round_number.wrapping_add(1);
        let local: HashMap<u64, bool> = self
            .limiter
            .hot_demand()
            .into_iter()
            .map(|(key, _, primary)| (key, primary))
            .collect();
        let mut keys: Vec<KeyDemand> = self
            .flows
            .keys()
            .filter(|&key_hash| {
                local.contains_key(&key_hash) || self.peer_demand.hot_elsewhere(key_hash)
            })
            .map(|key_hash| KeyDemand {
                key_hash,
                estimate: self.flows.estimate(key_hash) as f32,
                flow: 0.0,
                primary: local.get(&key_hash).copied().unwrap_or(false),
            })
            .collect();
        keys.sort_by(|a, b| {
            b.estimate
                .total_cmp(&a.estimate)
                .then(a.key_hash.cmp(&b.key_hash))
        });
        keys.truncate(rateguard_proto::MAX_DEMAND_KEYS);
        self.own_demand = keys;

        let kept =
            peer_demand::stale_after_rounds(self.allocation_size()) * self.swim.protocol_period;
        self.reported.push_back((now, self.own_demand.clone()));
        while self
            .reported
            .front()
            .is_some_and(|&(at, _)| at + kept < now)
        {
            self.reported.pop_front();
        }
    }

    // Every message carries our own demand, and only ours: demand is
    // exchanged first hand (spec §10.8). With no hot key the report is
    // empty, not left out: its round orders it against the older ones.
    fn outgoing_demand(&self, to: PeerId) -> Vec<DemandReport> {
        let keys = self
            .own_demand
            .iter()
            .map(|key| KeyDemand {
                key_hash: key.key_hash,
                estimate: self.flows.estimate(key.key_hash) as f32,
                flow: self.flows.flow_toward(key.key_hash, to.get()) as f32,
                primary: key.primary,
            })
            .collect();
        vec![DemandReport {
            origin: self.members.local().get(),
            epoch: self.epoch,
            round: self.round_number,
            keys,
            salt_fp: self.key_salt_fp,
        }]
    }

    fn sync_flows(&mut self) {
        // A size change does not clear the table: the estimate is an
        // average, and Σd is that average times the new N. Peers that left
        // are dropped where membership reports the leave.
        let mut keep: HashSet<u64> = HashSet::new();
        let local: HashMap<u64, (f64, bool)> = self
            .limiter
            .hot_demand()
            .into_iter()
            .map(|(key, rate, primary)| (key, (rate, primary)))
            .collect();
        for (&key, &(rate, _)) in &local {
            self.flows.set_local(key, rate);
            keep.insert(key);
        }
        // A key a peer still holds stays in the table with this node's own
        // demand, often zero. Dropping it would drop the mass this node
        // holds for the fleet average.
        for key in self.peer_demand.keys() {
            if keep.len() >= rateguard_proto::MAX_DEMAND_KEYS {
                break;
            }
            if keep.insert(key) {
                let own = local.get(&key).map(|(rate, _)| *rate).unwrap_or(0.0);
                self.flows.set_local(key, own);
            }
        }
        self.flows.retain_keys(&keep);
    }

    fn report_is_current(&self, from: PeerId, demand: &[DemandReport]) -> bool {
        let Some(report) = demand.iter().find(|report| report.origin == from.get()) else {
            return false;
        };
        self.peer_demand.snapshot_id(from) == Some((report.epoch, report.round))
    }

    fn take_flow_round(&mut self, from: PeerId, demand: &[DemandReport], ping: bool) -> bool {
        let Some(report) = demand.iter().find(|report| report.origin == from.get()) else {
            return false;
        };
        let slot = if ping {
            &mut self.last_flow_ping
        } else {
            &mut self.last_flow_ack
        };
        if let Some(&(epoch, round)) = slot.get(&from)
            && epoch == report.epoch
            && !peer_demand::round_is_newer(report.round, round)
        {
            return false;
        }
        slot.insert(from, (report.epoch, report.round));
        true
    }

    fn apply_flows(&mut self, from: PeerId, demand: &[DemandReport]) {
        let Some(report) = demand.iter().find(|report| report.origin == from.get()) else {
            return;
        };
        if report.salt_fp != self.key_salt_fp {
            return;
        }
        // A later message of the same round still carries the Ack half of
        // the exchange: the snapshot is a duplicate, but the pair is not
        // done until both sides have applied. An older round is a replay.
        // A new epoch is a restart, or a replay of a run this node never
        // saw: the first report of it resets the pair and does not exchange.
        if let Some(&(epoch, round)) = self.last_flow.get(&from) {
            if epoch != report.epoch {
                self.last_flow.insert(from, (report.epoch, report.round));
                return;
            }
            if peer_demand::round_is_newer(round, report.round) {
                return;
            }
        }
        self.last_flow.insert(from, (report.epoch, report.round));
        let mut seen = HashSet::new();
        for key in &report.keys {
            if !key.estimate.is_finite() || !key.flow.is_finite() {
                continue;
            }
            seen.insert(key.key_hash);
            if self.flows.estimate(key.key_hash) == 0.0
                && self
                    .limiter
                    .hot_demand()
                    .iter()
                    .all(|(k, ..)| *k != key.key_hash)
            {
                self.flows.set_local(key.key_hash, 0.0);
            }
            self.flows.exchange(
                key.key_hash,
                from.get(),
                f64::from(key.flow),
                f64::from(key.estimate),
            );
        }
        // A peer with no report for a key we hold hot has cooled it: its
        // demand there is 0, and the average must hear that.
        for (key, ..) in self.limiter.hot_demand() {
            if !seen.contains(&key) {
                self.flows.exchange(key, from.get(), 0.0, 0.0);
            }
        }
        self.flow_gen = self.flow_gen.wrapping_add(1);
    }

    fn apply_peer_demand(&mut self, from: PeerId, report: &DemandReport, now: Nanos) {
        if report.salt_fp != self.key_salt_fp {
            self.mismatched_salt += 1;
            return;
        }
        let before = self.peer_demand.snapshot_id(from);
        self.peer_demand.apply(from, report, now);
        if let (Some((epoch, _)), Some((now_epoch, _))) =
            (before, self.peer_demand.snapshot_id(from))
            && epoch != now_epoch
        {
            // A restart invalidates that peer's flows only. Resetting the
            // whole table throws away a mixed estimate, and a replay that
            // briefly looks like a restart would do the same.
            self.flows.drop_peer(from.get());
            self.flow_gen = self.flow_gen.wrapping_add(1);
        }
        for key in &report.keys {
            if key.primary {
                let own = self
                    .limiter
                    .hot_demand()
                    .into_iter()
                    .find(|(k, ..)| *k == key.key_hash)
                    .map(|(_, rate, _)| rate)
                    .unwrap_or(0.0);
                self.flows.set_local(key.key_hash, own);
            }
        }
    }

    fn send(&mut self, peer: PeerId, message: &Message) {
        let bytes = proto::encode(message)
            .expect("a message within the proto limits always fits a datagram");
        self.actions.push(Action::SendTo { peer, bytes });
    }

    fn advance(&mut self, now: Nanos) {
        assert!(
            now >= self.last_now,
            "time must not run backwards: {now} < {}",
            self.last_now
        );
        self.last_now = now;
    }
}

// How long HoldDown holds; nothing for the other policies.
fn aggregation_rounds(cluster_size: usize) -> u64 {
    let log = usize::BITS - cluster_size.max(1).leading_zeros();
    (3 * u64::from(log)).max(8)
}

fn hold_of(policy: PartitionPolicy) -> Nanos {
    match policy {
        PartitionPolicy::HoldDown(hold) => hold,
        PartitionPolicy::Optimistic | PartitionPolicy::Quorum => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition::PartitionPolicy;
    use crate::peer_demand::stale_after_rounds;
    use Status::{Alive, Dead, Suspect};
    use proto::{DemandReport, KeyDemand};
    use std::collections::BTreeSet;

    const ONE_SEC: Nanos = 1_000_000_000;
    const KEY: u64 = 42;
    const LOCAL: PeerId = PeerId::new(0);
    const PERIOD: Nanos = 200 * ONE_MS;
    const TICK: Nanos = 50 * ONE_MS;
    const SWIM: SwimConfig = SwimConfig {
        protocol_period: PERIOD,
        ack_timeout: PERIOD / 2,
        indirect_probes: 3,
        suspicion_timeout: 5 * PERIOD,
        reconnect_interval: 5 * PERIOD,
        tombstone_ttl: 50 * PERIOD,
    };

    fn config() -> Config {
        Config {
            limit: Limit {
                rate: 1000.0,
                burst: 10,
            },
            alpha: 0.5,
            floor_factor: 0.1,
            cooldown: 5 * ONE_SEC,
            hot_set_size: 4,
            max_tracked_keys: 8,
            demand_time_constant: ONE_SEC,
        }
    }

    fn node() -> Node {
        Node::new(config(), SWIM, LOCAL, addr(LOCAL.get()), 1, 0)
    }

    fn node_with(peers: impl IntoIterator<Item = u64>) -> Node {
        let mut n = node();
        for peer in peers {
            n.introduce(PeerId::new(peer), addr(peer));
        }
        n
    }

    fn measured_interval(node: &mut Node, now: Nanos) -> Nanos {
        measured_interval_of(node, KEY, now)
    }

    fn measured_interval_of(node: &mut Node, key: u64, now: Nanos) -> Nanos {
        assert_eq!(node.check(key, now), Decision::Allow);
        let burst = node.quota(key).expect("the check tracked the key").burst();
        for _ in 1..burst {
            assert_eq!(node.check(key, now), Decision::Allow, "burst {burst}");
        }
        let Decision::Deny { retry_at } = node.check(key, now) else {
            panic!("burst {burst} must be exhausted");
        };
        retry_at - now
    }

    fn sent(actions: &[Action]) -> Vec<(PeerId, Message)> {
        actions
            .iter()
            .map(|Action::SendTo { peer, bytes }| (*peer, proto::decode(bytes).unwrap()))
            .collect()
    }

    fn deliver(node: &mut Node, from: u64, message: Message, now: Nanos) -> Vec<(PeerId, Message)> {
        let bytes = proto::encode(&message).unwrap();
        sent(node.handle(
            Event::MessageReceived {
                from: PeerId::new(from),
                bytes: &bytes,
            },
            now,
        ))
    }

    fn ack(seq: u32) -> Message {
        Message::Ack {
            seq,
            updates: Vec::new(),
            demand: Vec::new(),
        }
    }

    // 500 attempts at once: the key is hot from the next round on, the EWMA
    // well over the hot threshold of a two-node cluster, 250. Returns a time
    // safely past that.
    fn heat(node: &mut Node) -> Nanos {
        node.handle(Event::Tick, 0);
        for _ in 0..500 {
            node.check(KEY, 0);
        }
        5 * PERIOD
    }

    fn empty_report(n: &Node) -> Vec<DemandReport> {
        vec![DemandReport {
            origin: LOCAL.get(),
            epoch: n.epoch,
            round: 0,
            keys: Vec::new(),
            ..Default::default()
        }]
    }

    fn own_report(message: &Message) -> &DemandReport {
        match message.demand() {
            [report] if report.origin == LOCAL.get() => report,
            other => panic!("expected the node's own report alone, got {other:?}"),
        }
    }

    // Runs round `k` of the protocol, which starts at k * PERIOD.
    fn round(node: &mut Node, k: u64) -> (PeerId, u32) {
        let (target, seq, _) = round_with_news(node, k);
        (target, seq)
    }

    fn round_with_news(node: &mut Node, k: u64) -> (PeerId, u32, Vec<Update>) {
        match sent(node.handle(Event::Tick, k * PERIOD)).as_slice() {
            [(peer, Message::Ping { seq, updates, .. })] => (*peer, *seq, updates.clone()),
            other => panic!("a round must send exactly one PING, sent {other:?}"),
        }
    }

    fn addr(member: u64) -> Address {
        Address::V4([10, 0, 0, member as u8], 7946)
    }

    fn news(member: u64, incarnation: u32, status: Status) -> Update {
        Update {
            member,
            addr: addr(member),
            incarnation,
            status,
        }
    }

    fn answered_round(node: &mut Node, k: u64) -> PeerId {
        let (target, seq) = round(node, k);
        deliver(node, target.get(), ack(seq), k * PERIOD + ONE_MS);
        target
    }

    #[test]
    fn a_freash_node_is_a_cluster_of_one() {
        assert_eq!(node().cluster_size(), 1);
    }

    #[test]
    fn check_delegates_to_the_limiter_at_the_cold_share() {
        assert_eq!(measured_interval(&mut node(), 0), 2_000_000);
    }

    #[test]
    fn the_cluster_size_comes_from_the_members() {
        let mut n = node_with([1]);
        assert_eq!(n.cluster_size(), 2);
        assert_eq!(measured_interval(&mut n, 0), 4_000_000);
    }

    #[test]
    #[should_panic(expected = "not its own peer")]
    fn a_node_cannot_introduce_itself() {
        node().introduce(LOCAL, addr(LOCAL.get()));
    }

    #[test]
    #[should_panic(expected = "expires before anyone can refute it")]
    fn a_suspicion_shorter_than_a_period_is_rejected() {
        let swim = SwimConfig {
            suspicion_timeout: PERIOD - 1,
            ..SWIM
        };
        Node::new(config(), swim, LOCAL, addr(LOCAL.get()), 1, 0);
    }

    #[test]
    fn a_tick_drives_promotion() {
        let mut n = node();
        for _ in 0..5000 {
            n.check(KEY, 0);
        }

        assert_eq!(
            measured_interval(&mut n, 100_000_000),
            2_000_000,
            "promotion belongs to the tick, not the check()"
        );

        n.handle(Event::Tick, ONE_SEC);
        assert_eq!(
            measured_interval(&mut n, 2 * ONE_SEC),
            1_000_000,
            "a hot key gets the full share, not the alphs one"
        );
    }

    #[test]
    fn a_lone_node_pings_nobody() {
        let mut n = node();
        assert!(n.handle(Event::Tick, 0).is_empty());
        assert_eq!(n.awaiting_ack(), None);
    }

    #[test]
    fn a_round_runs_once_per_period_however_often_it_ticks() {
        let mut n = node_with([1]);
        let mut pings_at = Vec::new();
        for k in 0..=8 {
            let now = k * TICK;
            if !n.handle(Event::Tick, now).is_empty() {
                pings_at.push(now);
            }
        }
        assert_eq!(pings_at, [0, PERIOD, 2 * PERIOD]);
        assert_eq!(n.last_round(), Some(2 * PERIOD));
    }

    #[test]
    fn a_round_pings_one_peer_and_waits_for_it() {
        let mut n = node_with([1, 2]);
        let (target, _) = round(&mut n, 0);
        assert!([PeerId::new(1), PeerId::new(2)].contains(&target));
        assert_eq!(n.awaiting_ack(), Some(target));
    }

    #[test]
    fn every_peer_is_probed_once_per_round() {
        let peers = [1, 2, 3, 4, 5];
        let mut n = node_with(peers);
        let expected: BTreeSet<PeerId> = peers.into_iter().map(PeerId::new).collect();

        let mut circuits = BTreeSet::new();
        for circuit in 0..20 {
            let order: Vec<PeerId> = (0..peers.len() as u64)
                .map(|i| answered_round(&mut n, circuit * peers.len() as u64 + i))
                .collect();
            assert_eq!(
                order.iter().copied().collect::<BTreeSet<_>>(),
                expected,
                "circuit {circuit} went {order:?}"
            );
            circuits.insert(order);
        }
        assert!(
            circuits.len() > 1,
            "the order is reshuffled between circuits, or failures correlate"
        );
    }

    #[test]
    fn a_newcomer_is_probed_within_the_current_circuit() {
        let mut n = node_with([1, 2, 3]);
        let first = answered_round(&mut n, 0);
        n.introduce(PeerId::new(9), addr(9));

        let rest: Vec<PeerId> = (1..4).map(|k| answered_round(&mut n, k)).collect();
        assert!(rest.contains(&PeerId::new(9)), "{rest:?}");
        assert!(
            !rest.contains(&first),
            "the circuit must not restart: {rest:?}"
        );
    }

    #[test]
    fn a_ping_is_answered_with_an_ack_of_the_same_seq() {
        let mut n = node();
        let no_hot_key = empty_report(&n);
        let ping = Message::Ping {
            seq: 77,
            updates: Vec::new(),
            demand: Vec::new(),
        };
        assert_eq!(
            deliver(&mut n, 5, ping, 0),
            [(
                PeerId::new(5),
                Message::Ack {
                    seq: 77,
                    updates: vec![news(0, 0, Alive)],
                    demand: no_hot_key,
                }
            )],
            "liveness is answered even to a stranger"
        );
    }

    #[test]
    fn the_matching_ack_ends_the_wait() {
        let mut n = node_with([1]);
        let (target, seq) = round(&mut n, 0);

        assert!(deliver(&mut n, target.get(), ack(seq), 1).is_empty());
        assert_eq!(n.awaiting_ack(), None);
    }

    #[test]
    fn a_stray_ack_does_not_end_the_wait() {
        let mut n = node_with([1, 2]);
        let (target, seq) = round(&mut n, 0);
        let other = if target == PeerId::new(1) { 2 } else { 1 };

        deliver(&mut n, other, ack(seq), 1);
        assert_eq!(n.awaiting_ack(), Some(target), "an ACK from someone else");
        deliver(&mut n, target.get(), ack(seq.wrapping_sub(1)), 1);
        assert_eq!(n.awaiting_ack(), Some(target), "an ACK to an older PING");
    }

    #[test]
    fn a_late_ack_does_not_end_the_next_wait() {
        let mut n = node_with([1]);
        let (_, old) = round(&mut n, 0);
        let (target, new) = round(&mut n, 1);
        assert_ne!(old, new, "every PING has its own seq");

        deliver(&mut n, target.get(), ack(old), PERIOD + 1);
        assert_eq!(n.awaiting_ack(), Some(target));
    }

    #[test]
    fn an_answered_probe_raises_no_suspicion() {
        let mut n = node_with([1]);
        for k in 0..10 {
            answered_round(&mut n, k);
        }
        assert_eq!(n.members().status(PeerId::new(1)), Some(Alive));
    }

    #[test]
    fn a_probe_unanswered_by_the_next_round_makes_a_suspect() {
        let mut n = node_with([1, 2]);
        let (target, _) = round(&mut n, 0);

        n.handle(Event::Tick, TICK);
        assert_eq!(
            n.members().status(target),
            Some(Alive),
            "the ACK still has until the end of the period"
        );

        round(&mut n, 1);
        assert_eq!(n.members().status(target), Some(Suspect));
        assert_eq!(n.cluster_size(), 3, "a suspect still counts");
    }

    #[test]
    fn an_unrefuted_suspect_is_declared_dead_and_leaves() {
        let mut n = node_with([1]);
        let peer = PeerId::new(1);
        round(&mut n, 0);
        round(&mut n, 1);
        assert_eq!(n.members().status(peer), Some(Suspect));
        let suspected_at = PERIOD;

        let mut now = suspected_at;
        while now < suspected_at + SWIM.suspicion_timeout - TICK {
            now += TICK;
            n.handle(Event::Tick, now);
            assert_eq!(n.members().status(peer), Some(Suspect), "at {now}");
        }

        n.handle(Event::Tick, suspected_at + SWIM.suspicion_timeout);
        assert_eq!(n.members().status(peer), Some(Dead));
        assert_eq!(n.cluster_size(), 1);
    }

    #[test]
    fn missing_again_does_not_restart_the_suspicion() {
        let mut n = node_with([1]);
        round(&mut n, 0);
        round(&mut n, 1);
        for k in 2..=5 {
            round(&mut n, k);
        }
        n.handle(Event::Tick, PERIOD + SWIM.suspicion_timeout);
        assert_eq!(
            n.members().status(PeerId::new(1)),
            Some(Dead),
            "the timer runs from the first suspicion, not the latest miss"
        );
    }

    #[test]
    fn a_suspect_is_still_probed() {
        let mut n = node_with([1]);
        round(&mut n, 0);
        let (target, _) = round(&mut n, 1);
        assert_eq!(n.members().status(target), Some(Suspect));
        assert_eq!(target, PeerId::new(1), "only an answer can save it");
    }

    fn bury_peer_one(n: &mut Node) -> u64 {
        let mut k = 0;
        while n.members().status(PeerId::new(1)) != Some(Dead) {
            let (target, seq) = round(n, k);
            if target == PeerId::new(2) {
                deliver(n, 2, ack(seq), k * PERIOD + ONE_MS);
            }
            k += 1;
            assert!(k < 100, "peer 1 never died");
        }
        k
    }

    #[test]
    fn the_dead_are_probed_only_to_reconnect() {
        let mut n = node_with([1, 2]);
        let buried = bury_peer_one(&mut n);

        let mut reconnects = Vec::new();
        for k in buried..buried + 20 {
            let (target, seq, updates) = round_with_news(&mut n, k);
            if target == PeerId::new(1) {
                assert!(
                    updates.contains(&news(1, 0, Dead)),
                    "the dead must hear of its death to refute it"
                );
                reconnects.push(k);
            } else {
                deliver(&mut n, 2, ack(seq), k * PERIOD + ONE_MS);
            }
        }
        assert_eq!(
            reconnects.len(),
            (20 * PERIOD / SWIM.reconnect_interval) as usize,
            "one round per reconnect_interval: {reconnects:?}"
        );
        assert_eq!(n.members().status(PeerId::new(1)), Some(Dead));
    }

    #[test]
    fn a_dead_peer_that_answers_a_reconnect_comes_back() {
        let mut n = node_with([1]);
        let obituary = Message::Ack {
            seq: 999,
            updates: vec![news(1, 0, Dead)],
            demand: Vec::new(),
        };
        deliver(&mut n, 5, obituary, 0);
        assert_eq!(n.cluster_size(), 1);

        let (target, seq, updates) = round_with_news(&mut n, 0);
        assert_eq!(target, PeerId::new(1));
        assert!(updates.contains(&news(1, 0, Dead)));

        let refuting = Message::Ack {
            seq,
            updates: vec![news(1, 1, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 1, refuting, ONE_MS);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Alive));
        assert_eq!(n.cluster_size(), 2);
    }

    #[test]
    fn a_forgotten_tombstone_is_no_longer_reconnected() {
        let mut n = node_with([2]);
        let obituary = Message::Ack {
            seq: 999,
            updates: vec![news(1, 0, Dead)],
            demand: Vec::new(),
        };
        deliver(&mut n, 2, obituary, 0);

        let first = SWIM.tombstone_ttl / PERIOD;
        for k in first..first + 20 {
            assert_eq!(
                answered_round(&mut n, k),
                PeerId::new(2),
                "round {k} probed a forgotten member"
            );
        }
        assert_eq!(n.members().status(PeerId::new(1)), None);
    }

    #[test]
    fn a_suspicion_rides_on_the_next_ping() {
        let mut n = node_with([1]);
        round(&mut n, 0);
        let (target, _, updates) = round_with_news(&mut n, 1);
        assert_eq!(target, PeerId::new(1));
        assert_eq!(
            updates,
            [news(0, 0, Alive), news(1, 0, Suspect)],
            "the suspect itself must hear of it to refute"
        );
    }

    #[test]
    fn a_suspect_refutes_in_the_ack_to_the_ping_that_accused_it() {
        let mut n = node();
        let no_hot_key = empty_report(&n);
        let ping = Message::Ping {
            seq: 5,
            updates: vec![news(0, 0, Suspect)],
            demand: Vec::new(),
        };
        assert_eq!(
            deliver(&mut n, 3, ping, 0),
            [(
                PeerId::new(3),
                Message::Ack {
                    seq: 5,
                    updates: vec![news(0, 1, Alive)],
                    demand: no_hot_key,
                }
            )]
        );
        assert_eq!(n.members().incarnation(), 1);
    }

    #[test]
    fn a_refutation_lifts_the_suspicion() {
        let mut n = node_with([1]);
        round(&mut n, 0);
        let (_, seq) = round(&mut n, 1);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Suspect));

        let refuting = Message::Ack {
            seq,
            updates: vec![news(1, 1, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 1, refuting, PERIOD + ONE_MS);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Alive));
        assert_eq!(n.awaiting_ack(), None);
        n.handle(Event::Tick, PERIOD + SWIM.suspicion_timeout);
        assert_eq!(
            n.members().status(PeerId::new(1)),
            Some(Alive),
            "a lifted suspicion does not expire"
        );
    }

    #[test]
    fn news_heard_from_anyone_is_learned_and_passed_on() {
        let mut n = node_with([1]);
        let stray = Message::Ack {
            seq: 999,
            updates: vec![news(7, 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 1, stray, 0);
        assert_eq!(n.cluster_size(), 3, "a peer learned by gossip joins");

        let (_, _, updates) = round_with_news(&mut n, 0);
        assert_eq!(updates, [news(0, 0, Alive), news(7, 0, Alive)]);
    }

    // A datagram can name any address. Until that address answers a ping we
    // sent there, it is not in N: otherwise one stranger, naming members by
    // the thousand, would shrink every share toward zero. Hearing of it
    // still puts it in the table, so it gets probed.
    #[test]
    fn a_peer_heard_of_counts_only_after_it_answers_our_ping() {
        let mut n = node_with([1]);
        let heard = Message::Ack {
            seq: 999,
            updates: vec![news(7, 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 1, heard, 0);
        assert_eq!(n.cluster_size(), 3, "heard of, so it will be probed");
        assert_eq!(n.counted_size(), 2, "not in N until it answers us");
        assert_eq!(
            measured_interval(&mut n, 0),
            4_000_000,
            "the cold share of the two nodes already checked"
        );

        let claiming = Message::Ping {
            seq: 4,
            updates: vec![news(7, 0, Alive)],
            demand: vec![DemandReport {
                origin: 7,
                epoch: 1,
                round: 1,
                keys: vec![KeyDemand {
                    key_hash: KEY,
                    estimate: 10_000.0,
                    flow: 0.0,
                    primary: true,
                }],
                ..Default::default()
            }],
        };
        deliver(&mut n, 7, claiming, ONE_MS);
        assert_eq!(
            n.peer_demand().get(PeerId::new(7), KEY),
            None,
            "demand from an address we have not reached is not a peer's"
        );
        assert_eq!(n.counted_size(), 2);

        let mut answered = false;
        for k in 1..9 {
            let (target, seq) = round(&mut n, k);
            let at = k * PERIOD + ONE_MS;
            if target == PeerId::new(7) {
                deliver(&mut n, 7, ack(seq), at);
                answered = true;
                break;
            }
            deliver(&mut n, target.get(), ack(seq), at);
        }
        assert!(answered, "a peer we have heard of is probed");
        assert_eq!(n.counted_size(), 3, "its answer puts it in N");
    }

    #[test]
    fn news_is_passed_on_a_limited_number_of_times() {
        let quiet = SwimConfig {
            reconnect_interval: 1000 * PERIOD,
            tombstone_ttl: 1000 * PERIOD,
            ..SWIM
        };
        let mut n = Node::new(config(), quiet, LOCAL, addr(LOCAL.get()), 1, 0);
        n.introduce(PeerId::new(1), addr(1));
        let death = news(7, 0, Dead);
        let carrying = |updates: Vec<Update>| Message::Ack {
            seq: 999,
            updates,
            demand: Vec::new(),
        };
        deliver(&mut n, 1, carrying(vec![death]), 0);
        deliver(&mut n, 1, carrying(vec![death]), 0);

        let mut times = 0;
        for k in 0..20 {
            let (target, seq, updates) = round_with_news(&mut n, k);
            times += updates.iter().filter(|&&u| u == death).count();
            deliver(&mut n, target.get(), ack(seq), k * PERIOD + ONE_MS);
        }
        assert_eq!(
            times,
            gossip::retransmit_limit(2) as usize,
            "an echo of known news must not restart the count, \
             and the one reconnect to the dead carries the buffered copy"
        );
    }

    // A node that knows `peers`, with every piece of news about them spent:
    // what a newcomer would find after the news of the others' joins has
    // run out.
    fn settled_with(peers: impl IntoIterator<Item = u64>) -> Node {
        let quiet = SwimConfig {
            reconnect_interval: 1000 * PERIOD,
            tombstone_ttl: 1000 * PERIOD,
            ..SWIM
        };
        let mut n = Node::new(config(), quiet, LOCAL, addr(LOCAL.get()), 1, 0);
        for peer in peers {
            n.introduce(PeerId::new(peer), addr(peer));
        }
        for k in 0..100 {
            answered_round(&mut n, k);
        }
        assert_eq!(n.gossip.len(), 0, "the news is spent");
        n
    }

    fn opening(seq: u32, from: u64) -> Message {
        Message::Ping {
            seq,
            updates: vec![news(from, 0, Alive)],
            demand: Vec::new(),
        }
    }

    // The members that `messages` to `to` name, the sender and `to` left out.
    fn told(messages: &[(PeerId, Message)], to: u64) -> Vec<u64> {
        let mut members: Vec<u64> = messages
            .iter()
            .filter(|(peer, _)| peer.get() == to)
            .flat_map(|(_, message)| message.updates())
            .map(|update| update.member)
            .filter(|&member| member != LOCAL.get() && member != to)
            .collect();
        members.sort_unstable();
        members
    }

    // News of a join is sent a few times and then dropped: a node that
    // joins after it has run out would never hear of the members that
    // joined before it, and would count the cluster short. Whoever first
    // hears from a newcomer tells it of every member it knows.
    #[test]
    fn a_newcomer_is_told_of_the_members_whose_news_ran_out() {
        let mut n = settled_with([1, 2]);
        let answer = deliver(&mut n, 9, opening(1, 9), 100 * PERIOD + ONE_MS);
        assert_eq!(told(&answer, 9), [1, 2]);
    }

    #[test]
    fn a_member_already_known_is_told_nothing_it_knows() {
        let mut n = settled_with([1, 2]);
        let answer = deliver(&mut n, 1, opening(1, 1), 100 * PERIOD + ONE_MS);
        assert_eq!(told(&answer, 1), [] as [u64; 0]);
    }

    // More members than a message has room for: they go out over the
    // messages to the newcomer, each once, and then no more.
    #[test]
    fn a_long_roster_goes_out_over_several_messages_each_member_once() {
        let peers: Vec<u64> = (1..=30).collect();
        let mut n = settled_with(peers.clone());
        let mut messages = deliver(&mut n, 99, opening(1, 99), 100 * PERIOD + ONE_MS);
        for seq in 2..=10 {
            messages.extend(deliver(&mut n, 99, opening(seq, 99), 100 * PERIOD + ONE_MS));
        }
        assert_eq!(told(&messages, 99), peers, "each member once");
    }

    // A newcomer that leaves before it has heard all is told no more, and
    // nothing of it is kept.
    #[test]
    fn a_newcomer_that_leaves_is_told_no_more() {
        let peers: Vec<u64> = (1..=30).collect();
        let mut n = settled_with(peers);
        deliver(&mut n, 99, opening(1, 99), 100 * PERIOD + ONE_MS);
        assert!(
            n.introducing.contains_key(&PeerId::new(99)),
            "still telling"
        );
        let leave = Message::Leave {
            updates: vec![news(99, 0, Dead)],
        };
        deliver(&mut n, 99, leave, 100 * PERIOD + 2 * ONE_MS);
        assert!(n.introducing.is_empty());
    }

    #[test]
    fn a_death_by_timeout_is_announced() {
        let mut n = node_with([1, 2]);
        let mut k = 0;
        loop {
            let (target, seq, updates) = round_with_news(&mut n, k);
            if updates.contains(&news(1, 0, Dead)) {
                break;
            }
            if target == PeerId::new(2) {
                deliver(&mut n, 2, ack(seq), k * PERIOD + ONE_MS);
            }
            k += 1;
            assert!(k < 100, "the death of peer 1 was never announced");
        }
    }

    fn ping_req(seq: u32, target: u64) -> Message {
        Message::PingReq {
            seq,
            target,
            updates: Vec::new(),
            demand: Vec::new(),
        }
    }

    fn tick(node: &mut Node, now: Nanos) -> Vec<(PeerId, Message)> {
        sent(node.handle(Event::Tick, now))
    }

    #[test]
    fn an_unanswered_ping_turns_to_k_helpers_after_the_ack_timeout() {
        let mut n = node_with(1..=5);
        let (target, seq) = round(&mut n, 0);

        assert!(tick(&mut n, SWIM.ack_timeout - 1).is_empty());
        let asked = tick(&mut n, SWIM.ack_timeout);
        assert_eq!(asked.len(), SWIM.indirect_probes);

        let helpers: BTreeSet<PeerId> = asked
            .iter()
            .map(|(helper, message)| {
                assert!(
                    matches!(message, Message::PingReq { seq: s, target: t, .. }
                        if *s == seq && *t == target.get()),
                    "{message:?}"
                );
                *helper
            })
            .collect();
        assert_eq!(helpers.len(), SWIM.indirect_probes, "distinct helpers");
        assert!(
            !helpers.contains(&target),
            "the target cannot vouch for itself"
        );

        assert!(
            tick(&mut n, SWIM.ack_timeout + TICK).is_empty(),
            "helpers are asked once per probe"
        );
    }

    #[test]
    fn with_fewer_peers_than_k_every_other_peer_helps() {
        let mut n = node_with([1, 2]);
        let (target, _) = round(&mut n, 0);
        let asked = tick(&mut n, SWIM.ack_timeout);
        assert_eq!(asked.len(), 1);
        assert_ne!(asked[0].0, target);
    }

    #[test]
    fn a_suspect_is_not_asked_to_help() {
        let mut n = node_with([1, 2, 3]);
        let rumor = Message::Ack {
            seq: 999,
            updates: vec![news(2, 0, Suspect)],
            demand: Vec::new(),
        };
        deliver(&mut n, 3, rumor, 0);

        for k in 0..6 {
            let (target, _) = round(&mut n, k);
            let asked = tick(&mut n, k * PERIOD + SWIM.ack_timeout);
            assert!(
                asked.iter().all(|(helper, _)| *helper != PeerId::new(2)),
                "round {k}: probing {target:?} asked a suspect {asked:?}"
            );
        }
    }

    #[test]
    fn an_ack_relayed_by_a_helper_ends_the_wait() {
        let mut n = node_with([1, 2, 3]);
        let (target, seq) = round(&mut n, 0);
        let (helper, _) = tick(&mut n, SWIM.ack_timeout)[0].clone();

        deliver(&mut n, helper.get(), ack(seq), SWIM.ack_timeout + ONE_MS);
        assert_eq!(n.awaiting_ack(), None);

        round(&mut n, 1);
        assert_eq!(
            n.members().status(target),
            Some(Alive),
            "reachable through a helper is alive"
        );
    }

    #[test]
    fn the_right_seq_from_a_bystander_does_not_end_the_wait() {
        let mut n = node_with([1, 2]);
        let (target, seq) = round(&mut n, 0);
        let other = if target == PeerId::new(1) { 2 } else { 1 };

        deliver(&mut n, other, ack(seq), ONE_MS);
        assert_eq!(n.awaiting_ack(), Some(target), "not yet asked to help");
    }

    #[test]
    fn a_helper_pings_the_target_and_relays_its_ack() {
        let mut n = node();
        let forwarded = deliver(&mut n, 3, ping_req(40, 9), 0);
        let [(to, Message::Ping { seq: own, .. })] = forwarded.as_slice() else {
            panic!("a PING-REQ must turn into one PING, got {forwarded:?}");
        };
        assert_eq!(*to, PeerId::new(9));

        let relayed = deliver(&mut n, 9, ack(*own), ONE_MS);
        let [(to, Message::Ack { seq, .. })] = relayed.as_slice() else {
            panic!("the target's ACK must be relayed, got {relayed:?}");
        };
        assert_eq!(
            (*to, *seq),
            (PeerId::new(3), 40),
            "with the requester's seq"
        );

        assert!(
            deliver(&mut n, 9, ack(*own), 2 * ONE_MS).is_empty(),
            "a duplicate ACK is relayed once"
        );
    }

    // A report of `origin`'s, on an ACK of `seq`.
    fn ack_reporting(seq: u32, origin: u64) -> Message {
        let Message::Ping { demand, .. } = reporting(origin, 3) else {
            unreachable!()
        };
        Message::Ack {
            seq,
            updates: Vec::new(),
            demand,
        }
    }

    // Demand goes first hand, but a requester that cannot hear the target
    // directly hears it through the helper: the relayed ACK carries the
    // target's report, in place of the helper's own.
    #[test]
    fn a_helper_relays_the_targets_report() {
        let mut n = node();
        let forwarded = deliver(&mut n, 3, ping_req(40, 9), 0);
        let own = forwarded[0].1.seq().unwrap();
        let relayed = deliver(&mut n, 9, ack_reporting(own, 9), ONE_MS);
        let [(_, answer)] = relayed.as_slice() else {
            panic!("the target's ACK must be relayed, got {relayed:?}");
        };
        let origins: Vec<u64> = answer.demand().iter().map(|r| r.origin).collect();
        assert_eq!(origins, [9], "the target's report, not the helper's");
    }

    #[test]
    fn a_requester_takes_the_targets_report_from_its_helper() {
        let mut n = node_with([1, 2, 3]);
        let (target, seq) = round(&mut n, 0);
        let (helper, _) = tick(&mut n, SWIM.ack_timeout)[0].clone();
        deliver(
            &mut n,
            helper.get(),
            ack_reporting(seq, target.get()),
            SWIM.ack_timeout + ONE_MS,
        );
        assert!(n.peer_demand().get(target, KEY).is_some());
    }

    // Anyone else's word about a third node's demand is still ignored.
    #[test]
    fn a_report_about_a_third_node_is_ignored_off_the_relay_path() {
        let mut n = node_with([1, 2, 3]);
        let (target, seq) = round(&mut n, 0);
        let other = (1..=3).map(PeerId::new).find(|&p| p != target).unwrap();
        deliver(
            &mut n,
            other.get(),
            ack_reporting(seq, target.get()),
            ONE_MS,
        );
        assert!(
            n.peer_demand().get(target, KEY).is_none(),
            "not a helper yet"
        );
    }

    #[test]
    fn a_relay_is_answered_only_by_its_target() {
        let mut n = node();
        let forwarded = deliver(&mut n, 3, ping_req(40, 9), 0);
        let own = forwarded[0].1.seq().unwrap();
        assert!(deliver(&mut n, 8, ack(own), ONE_MS).is_empty());
    }

    #[test]
    fn an_unanswered_relay_expires_after_a_period() {
        let mut n = node();
        let forwarded = deliver(&mut n, 3, ping_req(40, 9), 0);
        let own = forwarded[0].1.seq().unwrap();

        n.handle(Event::Tick, PERIOD);
        assert!(
            deliver(&mut n, 9, ack(own), PERIOD + ONE_MS).is_empty(),
            "the requester gave up at its next round"
        );
    }

    #[test]
    fn every_message_opens_with_the_senders_own_record() {
        let mut n = node_with([1]);
        let (_, _, updates) = round_with_news(&mut n, 0);
        assert_eq!(updates.first(), Some(&news(0, 0, Alive)));
    }

    #[test]
    fn anyone_who_writes_to_us_becomes_known() {
        let mut n = node();
        let hello = Message::Ping {
            seq: 1,
            updates: vec![news(8, 2, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 8, hello, 0);
        assert_eq!(
            n.members().update_about(PeerId::new(8)),
            Some(news(8, 2, Alive))
        );
        assert_eq!(n.cluster_size(), 2);
    }

    #[test]
    fn a_lone_node_knocks_on_its_seed_every_round() {
        let mut n = node();
        n.add_seed(PeerId::new(5), addr(5));
        for k in 0..4 {
            assert_eq!(round(&mut n, k).0, PeerId::new(5), "round {k}");
        }
        assert_eq!(n.cluster_size(), 1, "an unanswered seed is no member");
    }

    #[test]
    fn a_seed_that_answers_becomes_a_member() {
        let mut n = node();
        n.add_seed(PeerId::new(5), addr(5));
        let (_, seq) = round(&mut n, 0);

        let answer = Message::Ack {
            seq,
            updates: vec![news(5, 3, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 5, answer, ONE_MS);
        assert_eq!(
            n.members().update_about(PeerId::new(5)),
            Some(news(5, 3, Alive))
        );
        assert_eq!(n.cluster_size(), 2);
    }

    #[test]
    fn an_unknown_seed_joins_the_reconnect_rotation() {
        let mut n = node_with([1]);
        n.add_seed(PeerId::new(5), addr(5));

        let mut knocks = 0;
        for k in 0..20 {
            let (target, seq) = round(&mut n, k);
            if target == PeerId::new(5) {
                knocks += 1;
            } else {
                deliver(&mut n, 1, ack(seq), k * PERIOD + ONE_MS);
            }
        }
        assert_eq!(knocks, (20 * PERIOD / SWIM.reconnect_interval) as usize);
    }

    #[test]
    #[should_panic(expected = "cannot join through itself")]
    fn a_node_is_not_its_own_seed() {
        node().add_seed(LOCAL, addr(LOCAL.get()));
    }

    #[test]
    #[should_panic(expected = "leave part of the period")]
    fn an_ack_timeout_as_long_as_the_period_is_rejected() {
        let swim = SwimConfig {
            ack_timeout: PERIOD,
            ..SWIM
        };
        Node::new(config(), swim, LOCAL, addr(LOCAL.get()), 1, 0);
    }

    #[test]
    fn garbage_is_dropped_without_a_reply() {
        let mut n = node_with([7]);
        let bytes = [0xde, 0xad, 0xbe, 0xef];

        assert!(
            n.handle(
                Event::MessageReceived {
                    from: PeerId::new(7),
                    bytes: &bytes
                },
                0
            )
            .is_empty()
        );
    }

    #[test]
    fn the_same_seed_probes_in_the_same_order() {
        let order = |seed| {
            let mut n = Node::new(config(), SWIM, LOCAL, addr(LOCAL.get()), seed, 0);
            for peer in 1..=6 {
                n.introduce(PeerId::new(peer), addr(peer));
            }
            (0..12)
                .map(|k| answered_round(&mut n, k))
                .collect::<Vec<_>>()
        };
        assert_eq!(order(5), order(5));
        assert_ne!(order(5), order(6));
    }

    #[test]
    #[should_panic(expected = "time must not run backwards")]
    fn an_event_may_not_arrive_in_the_past() {
        let mut n = node();
        n.handle(Event::Tick, ONE_SEC);
        n.handle(Event::Tick, 0);
    }

    #[test]
    #[should_panic(expected = "time must not run backwards")]
    fn a_request_may_not_arrive_in_the_past() {
        let mut n = node();
        n.handle(Event::Tick, ONE_SEC);
        n.check(KEY, 0);
    }

    #[test]
    fn a_round_reports_the_demand_of_hot_keys() {
        let mut n = node_with([1]);
        let now = heat(&mut n);
        let out = sent(n.handle(Event::Tick, now));
        let [(_, ping @ Message::Ping { .. })] = out.as_slice() else {
            panic!("a round must send exactly one PING, sent {out:?}");
        };
        let [key] = own_report(ping).keys.as_slice() else {
            panic!("one hot key, one entry");
        };
        assert_eq!(key.key_hash, KEY);
        assert!(key.primary, "hot by its own demand");
        assert!(
            (250.0..=500.0).contains(&key.estimate),
            "the EWMA of 500 attempts a second, a second in: {}",
            key.estimate
        );
    }

    #[test]
    fn each_round_reports_under_a_new_round_number() {
        let mut n = node_with([1]);
        let now = heat(&mut n);
        let first = own_report(&sent(n.handle(Event::Tick, now))[0].1).round;
        let second = own_report(&sent(n.handle(Event::Tick, now + PERIOD))[0].1).round;
        assert_eq!(second, first.wrapping_add(1));
    }

    #[test]
    fn answers_and_relayed_probes_carry_the_report_too() {
        let mut n = node_with([1, 2]);
        let now = heat(&mut n);
        n.handle(Event::Tick, now);

        let ping = Message::Ping {
            seq: 7,
            updates: Vec::new(),
            demand: Vec::new(),
        };
        let [(_, answer)] = deliver(&mut n, 1, ping, now).try_into().unwrap();
        own_report(&answer);

        let [(_, relayed)] = deliver(&mut n, 1, ping_req(8, 2), now).try_into().unwrap();
        own_report(&relayed);
    }

    // An empty report, not none: it carries a round, so a late message
    // cannot undo a newer report (spec §5.2).
    #[test]
    fn without_hot_keys_an_empty_report_is_sent() {
        let mut n = node_with([1]);
        n.check(KEY, 0);
        let out = sent(n.handle(Event::Tick, 0));
        assert!(own_report(&out[0].1).keys.is_empty(), "{out:?}");
    }

    #[test]
    fn each_start_reports_under_an_epoch_of_its_own() {
        let epoch = |seed: u64| {
            let mut n = Node::new(config(), SWIM, LOCAL, addr(LOCAL.get()), seed, 0);
            n.introduce(PeerId::new(1), addr(1));
            let out = sent(n.handle(Event::Tick, 0));
            own_report(&out[0].1).epoch
        };
        assert_ne!(epoch(1), epoch(2));
    }

    fn reporting(from: u64, round: u32) -> Message {
        Message::Ping {
            seq: 7,
            updates: Vec::new(),
            demand: vec![DemandReport {
                origin: from,
                epoch: 0,
                round,
                keys: vec![KeyDemand {
                    key_hash: KEY,
                    estimate: 75.0,
                    flow: 0.0,
                    primary: true,
                }],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn a_demand_report_with_a_different_salt_fingerprint_is_ignored() {
        let mut n = node_with([1]);
        n.set_key_salt_fp(1);
        let mut msg = reporting(1, 3);
        if let Message::Ping { demand, .. } = &mut msg {
            demand[0].salt_fp = 2;
        }
        deliver(&mut n, 1, msg, 0);
        assert_eq!(n.mismatched_salt(), 1);
        assert!(n.peer_demand().is_empty());
    }

    #[test]
    fn an_empty_report_means_the_sender_has_no_hot_key() {
        let mut n = node_with([1]);
        deliver(&mut n, 1, reporting(1, 3), 0);
        assert!(!n.peer_demand().is_empty());

        let mut cooled = reporting(1, 4);
        if let Message::Ping { demand, .. } = &mut cooled {
            demand[0].keys.clear();
        }
        deliver(&mut n, 1, cooled, 1);
        assert!(n.peer_demand().is_empty());
    }

    // A message with no report has no round to tell how old it is.
    #[test]
    fn a_message_without_a_report_changes_nothing() {
        let mut n = node_with([1]);
        deliver(&mut n, 1, reporting(1, 3), 0);

        let silent = Message::Ping {
            seq: 8,
            updates: Vec::new(),
            demand: Vec::new(),
        };
        deliver(&mut n, 1, silent, 1);
        assert!(!n.peer_demand().is_empty());
    }

    // Pods come and go, each under a new address and so a new ID: what the
    // node remembers of them must go once the member table forgets them.
    #[test]
    fn members_come_and_go_and_leave_no_trace() {
        let mut n = node();
        let mut now = 0;
        for peer in 1..=20 {
            let hello = Message::Ping {
                seq: 1,
                updates: vec![news(peer, 0, Alive)],
                demand: Vec::new(),
            };
            deliver(&mut n, peer, hello, now);
            while n.members().status(PeerId::new(peer)).is_some() {
                now += TICK;
                n.handle(Event::Tick, now);
            }
        }
        assert!(n.last_heard.is_empty(), "{:?}", n.last_heard);
    }

    #[test]
    fn a_stranger_that_does_not_introduce_itself_leaves_no_trace() {
        let mut n = node_with([1]);
        let anonymous = Message::Ping {
            seq: 1,
            updates: Vec::new(),
            demand: Vec::new(),
        };
        deliver(&mut n, 9, anonymous, 0);
        assert!(!n.last_heard.contains_key(&PeerId::new(9)));
    }

    #[test]
    fn a_peer_that_leaves_the_cluster_is_forgotten() {
        let mut n = node_with([1]);
        // HoldDown would keep counting it; see the partition tests.
        n.set_partition_policy(PartitionPolicy::Optimistic);
        deliver(&mut n, 1, reporting(1, 3), 0);
        // Peer 1 never answers: suspected after a round, dead once the
        // suspicion times out, well before its demand would go stale.
        let mut now = 0;
        while n.members().status(PeerId::new(1)) != Some(Dead) {
            now += TICK;
            n.handle(Event::Tick, now);
        }
        assert!(now < stale_after_rounds(2) * PERIOD, "{now}");
        assert!(n.peer_demand().is_empty());
    }

    #[test]
    fn under_hold_down_a_peer_that_left_still_counts_until_the_hold_ends() {
        let hold = 30 * PERIOD;
        let mut n = node_with([1]);
        n.set_partition_policy(PartitionPolicy::HoldDown(hold));
        deliver(&mut n, 1, reporting(1, 3), 0);
        let mut now = 0;
        while n.members().status(PeerId::new(1)) != Some(Dead) {
            now += TICK;
            n.handle(Event::Tick, now);
        }
        n.handle(Event::Tick, now + hold - PERIOD);
        assert!(!n.peer_demand().is_empty(), "held");
        n.handle(Event::Tick, now + hold + PERIOD);
        assert!(n.peer_demand().is_empty(), "released");
    }

    #[test]
    fn a_peer_not_heard_from_for_too_long_goes_stale() {
        let patient = SwimConfig {
            suspicion_timeout: 1000 * PERIOD,
            tombstone_ttl: 1000 * PERIOD,
            ..SWIM
        };
        let mut n = Node::new(config(), patient, LOCAL, addr(LOCAL.get()), 1, 0);
        n.set_partition_policy(PartitionPolicy::Optimistic);
        n.introduce(PeerId::new(1), addr(1));
        deliver(&mut n, 1, reporting(1, 3), 0);

        let stale = stale_after_rounds(2);
        for k in 0..stale {
            n.handle(Event::Tick, k * PERIOD);
        }
        assert!(!n.peer_demand().is_empty(), "still within the threshold");
        n.handle(Event::Tick, stale * PERIOD);
        assert!(n.peer_demand().is_empty());
    }

    // A two-node cluster where peer 1 stays alive however silent it is,
    // and KEY is hot here from round 5 on.
    fn hot_pair() -> Node {
        let patient = SwimConfig {
            suspicion_timeout: 1000 * PERIOD,
            tombstone_ttl: 1000 * PERIOD,
            ..SWIM
        };
        let mut n = Node::new(config(), patient, LOCAL, addr(LOCAL.get()), 1, 0);
        n.introduce(PeerId::new(1), addr(1));
        heat(&mut n);
        n
    }

    // Runs rounds `from..=to`, peer 1 reporting `demand` for KEY before
    // each, or nothing at all.
    fn rounds_with_peer(n: &mut Node, from: u64, to: u64, demand: Option<f32>) {
        for k in from..=to {
            if let Some(demand) = demand {
                let mut report = reporting(1, k as u32);
                if let Message::Ping { demand: d, .. } = &mut report {
                    d[0].keys[0].estimate = demand;
                }
                deliver(n, 1, report, k * PERIOD);
            }
            n.handle(Event::Tick, k * PERIOD);
        }
    }

    fn rate_of(n: &mut Node, now: Nanos) -> f64 {
        ONE_SEC as f64 / measured_interval(n, now) as f64
    }

    #[test]
    fn a_new_node_stays_at_the_floor_until_it_has_heard_its_peers() {
        let mut n = hot_pair();
        rounds_with_peer(&mut n, 1, 6, None);
        assert!(n.limiter().is_hot(KEY));
        // Its peers have not heard its demand either: they keep for it no
        // more than the floor, R × β / 2.
        assert_eq!(rate_of(&mut n, 6 * PERIOD + 1), 50.0);
    }

    #[test]
    fn hearing_every_peer_ends_the_learning() {
        let mut n = hot_pair();
        rounds_with_peer(&mut n, 1, 2, Some(100.0));
        // Learned well before stale_after_rounds: a cold key gets α × R / 2.
        assert_eq!(cold_rate_after_round(&mut n, 2 * PERIOD + 1), 250.0);
    }

    #[test]
    fn a_key_that_turns_hot_stays_at_the_floor_until_every_peer_is_heard_again() {
        let mut n = hot_pair();
        // The key turns hot in round 1, after that round's report.
        rounds_with_peer(&mut n, 1, 1, Some(100.0));
        assert_eq!(n.limiter().hot_since(KEY), Some(PERIOD));
        assert_eq!(
            rate_of(&mut n, PERIOD + 1),
            50.0,
            "the peer may not know yet"
        );

        // Mixed after aggregation_rounds(2) = 8, then the median rises.
        let up = 1 + aggregation_rounds(2) + RISE_DELAY_ROUNDS as u64;
        rounds_with_peer(&mut n, 2, up - 1, Some(100.0));
        assert_eq!(rate_of(&mut n, (up - 1) * PERIOD + 1), 50.0, "not yet");
        rounds_with_peer(&mut n, up, up + RISE_DELAY_ROUNDS as u64, Some(100.0));
        assert!(
            rate_of(&mut n, (up + RISE_DELAY_ROUNDS as u64) * PERIOD + 1) > 100.0,
            "mixed since"
        );
    }

    #[test]
    fn a_peer_never_heard_from_does_not_keep_a_node_learning_forever() {
        let mut n = hot_pair();
        let up = stale_after_rounds(2) + 1 + RISE_DELAY_ROUNDS as u64;
        rounds_with_peer(&mut n, 1, up, None);
        assert!(rate_of(&mut n, up * PERIOD + 1) > 100.0);
    }

    #[test]
    fn alone_with_demand_a_node_takes_all_but_its_peers_floor() {
        let mut n = hot_pair();
        let up = stale_after_rounds(2) + 1 + RISE_DELAY_ROUNDS as u64;
        rounds_with_peer(&mut n, 1, up, None);
        // 1000 × 0.1 / 2 = 50 left as the peer's floor.
        let rate = rate_of(&mut n, up * PERIOD + 1);
        assert!((rate - 950.0).abs() < 1.0, "{rate}");
    }

    const PRO: Limit = Limit {
        rate: 200.0,
        burst: 4,
    };

    fn rate_in(node: &mut Node, key: u64, limit: Limit, now: Nanos) -> f64 {
        assert_eq!(node.check_in(key, limit, now), Decision::Allow);
        let burst = node.quota(key).expect("the check tracked the key").burst();
        for _ in 1..burst {
            assert_eq!(
                node.check_in(key, limit, now),
                Decision::Allow,
                "burst {burst}"
            );
        }
        let Decision::Deny { retry_at } = node.check_in(key, limit, now) else {
            panic!("burst {burst} must be exhausted");
        };
        ONE_SEC as f64 / (retry_at - now) as f64
    }

    #[test]
    fn a_hot_key_with_a_limit_of_its_own_is_shared_out_of_it() {
        let mut n = hot_pair();
        for _ in 0..500 {
            n.check_in(KEY + 1, PRO, 0);
        }
        let up = stale_after_rounds(2) + 1 + RISE_DELAY_ROUNDS as u64;
        rounds_with_peer(&mut n, 1, up, None);
        assert!(n.limiter().is_hot(KEY + 1));
        // 200 × 0.1 / 2 = 10 left as the peer's floor, not 1000's 50.
        let rate = rate_in(&mut n, KEY + 1, PRO, up * PERIOD + 1);
        assert!((rate - 190.0).abs() < 1.0, "{rate}");
    }

    #[test]
    fn a_waiting_node_holds_a_key_to_the_floor_of_its_own_limit() {
        let mut n = waiting_for(PartitionPolicy::default());
        n.handle(Event::Tick, 0);
        // R × β over itself and its one seed: 200 × 0.1 / 2.
        assert_eq!(rate_in(&mut n, KEY + 1, PRO, 0), 10.0, "a new key");
        // Once the debt of the first measure is paid off.
        let later = ONE_SEC.next_multiple_of(PERIOD);
        n.handle(Event::Tick, later);
        assert_eq!(rate_in(&mut n, KEY + 1, PRO, later), 10.0, "known");
        assert_eq!(n.new_key_quota_in(PRO).rate_per_sec(), 10.0);
        assert_eq!(n.new_key_factor(), 0.05, "β / 2");
    }

    // The shadow's quota is the applied one scaled by the ratio of the two
    // limits: alone, a new key's is α × R = 500 of 1000, so a shadow of 100
    // gets 50 a second, an interval of 20 ms, and its burst of 2: half would
    // round to 1, and 50 a second keeps the extra interval of slack. The
    // decision is the limit's, whatever the shadow says.
    #[test]
    fn a_traced_check_tells_the_shadow_scaled_from_the_applied_quota() {
        let mut n = node();
        n.handle(Event::Tick, 0);
        let shadow = Limit {
            rate: 100.0,
            burst: 2,
        };
        let limit = config().limit;
        for _ in 0..2 {
            assert_eq!(
                n.check_in_traced(KEY, limit, Some(shadow), 0),
                (Decision::Allow, Some(Decision::Allow))
            );
        }
        assert_eq!(
            n.check_in_traced(KEY, limit, Some(shadow), 0),
            (
                Decision::Allow,
                Some(Decision::Deny {
                    retry_at: 20 * ONE_MS
                })
            )
        );
        assert_eq!(
            n.check_in_traced(KEY, limit, None, 0),
            (Decision::Allow, None),
            "no shadow, none told"
        );
        n.handle(Event::Tick, PERIOD);
        assert!(n.key_rates(KEY).unwrap().shadow_denied_per_sec > 0.0);
        assert!(n.most_denied(10).is_empty(), "the limit denied nothing");
    }

    #[test]
    fn denials_recorded_by_a_runtime_list_the_key() {
        let mut n = node();
        n.handle(Event::Tick, 0);
        n.record(
            KEY,
            Tally {
                attempts: 100,
                denials: 60,
                shadow_denials: 0,
            },
            PRO,
            0,
        );
        n.handle(Event::Tick, PERIOD);
        let denied = n.most_denied(10);
        assert_eq!(denied.len(), 1);
        assert_eq!(denied[0].0, KEY);
        assert_eq!(n.limiter().limit(KEY), Some(PRO));
    }

    #[test]
    fn a_busy_peer_leaves_a_node_little_more_than_its_floor() {
        let mut n = hot_pair();
        let learned = stale_after_rounds(2);
        rounds_with_peer(&mut n, 1, learned + 1, Some(1e6));
        let rate = rate_of(&mut n, (learned + 1) * PERIOD + 1);
        assert!((rate - 50.0).abs() < 1.0, "{rate}");
    }

    // Peer 1 holds KEY primary, or only secondary; this node sees 50
    // attempts a second, under its hot threshold of 250.
    fn lukewarm_with_peer(primary: bool) -> Node {
        let mut n = node_with([1]);
        n.handle(Event::Tick, 0);
        for k in 1..=5u64 {
            for _ in 0..10 {
                n.check(KEY, k * PERIOD - 1);
            }
            let mut report = reporting(1, k as u32);
            if let Message::Ping { demand, .. } = &mut report {
                demand[0].keys[0].primary = primary;
            }
            deliver(&mut n, 1, report, k * PERIOD - 1);
            n.handle(Event::Tick, k * PERIOD);
        }
        n
    }

    #[test]
    fn a_key_a_peer_holds_hot_is_hot_here_and_reported_secondary() {
        let mut n = lukewarm_with_peer(true);
        assert!(n.limiter().is_hot(KEY));
        let out = sent(n.handle(Event::Tick, 6 * PERIOD));
        let [key] = own_report(&out[0].1).keys.as_slice() else {
            panic!("one hot key, one entry");
        };
        assert_eq!(key.key_hash, KEY);
        assert!(!key.primary, "hot here only because of the peer");
    }

    #[test]
    fn a_key_a_peer_holds_only_secondary_stays_cold_here() {
        let n = lukewarm_with_peer(false);
        assert!(!n.limiter().is_hot(KEY));
    }

    // Four peers that never answer: all of them dead once the suspicion
    // times out. Returns the time they are all buried.
    fn abandoned(policy: PartitionPolicy) -> (Node, Nanos) {
        let mut n = node_with([1, 2, 3, 4]);
        n.set_partition_policy(policy);
        let mut now = 0;
        while n.cluster_size() > 1 {
            now += TICK;
            n.handle(Event::Tick, now);
        }
        (n, now)
    }

    // The rate a key new at `now` gets: after the next round, to let the
    // policy see the latest membership.
    fn cold_rate_after_round(n: &mut Node, now: Nanos) -> f64 {
        let round = now.next_multiple_of(PERIOD);
        n.handle(Event::Tick, round);
        ONE_SEC as f64 / measured_interval_of(n, KEY + 7, round) as f64
    }

    #[test]
    fn a_node_that_regains_its_quorum_stays_at_the_floor_until_it_is_heard() {
        let (mut n, buried) = abandoned(PartitionPolicy::Quorum);
        // The peers come back: every one of them says so.
        let back = buried.next_multiple_of(PERIOD) + PERIOD;
        for peer in 1..=4 {
            let hello = Message::Ping {
                seq: 1,
                updates: vec![news(peer, 1, Alive)],
                demand: Vec::new(),
            };
            deliver(&mut n, peer, hello, back);
        }
        assert_eq!(cold_rate_after_round(&mut n, back), 20.0, "just regained");

        // From now on the peers answer every probe, refuting any suspicion
        // the unanswered rounds above raised.
        let mut now = back.next_multiple_of(PERIOD);
        while now < back + stale_after_rounds(5) * PERIOD {
            now += PERIOD;
            for (peer, message) in sent(n.handle(Event::Tick, now)) {
                if let Message::Ping { seq, .. } = message {
                    let answer = Message::Ack {
                        seq,
                        updates: vec![news(peer.get(), 5, Alive)],
                        demand: Vec::new(),
                    };
                    deliver(&mut n, peer.get(), answer, now + 1);
                }
            }
        }
        assert_eq!(n.cluster_size(), 5);
        assert_eq!(cold_rate_after_round(&mut n, now + 1), 100.0, "α × R / 5");
    }

    fn waiting_for(policy: PartitionPolicy) -> Node {
        let mut n = node();
        n.set_partition_policy(policy);
        n.add_seed(PeerId::new(1), addr(1));
        n
    }

    #[test]
    fn a_node_that_has_not_joined_yet_keeps_every_key_at_the_floor() {
        let mut n = waiting_for(PartitionPolicy::default());
        // R × β over itself and its one seed, not α × R alone.
        assert_eq!(rate_of(&mut n, 0), 50.0, "before any round");
        assert_eq!(cold_rate_after_round(&mut n, 3 * PERIOD), 50.0);
    }

    #[test]
    fn an_optimistic_node_serves_before_it_joins() {
        let mut n = waiting_for(PartitionPolicy::Optimistic);
        assert_eq!(cold_rate_after_round(&mut n, 0), 500.0, "α × R alone");
    }

    #[test]
    fn joining_lifts_the_floor() {
        let mut n = waiting_for(PartitionPolicy::default());
        let ping = sent(n.handle(Event::Tick, 0));
        let (peer, seq) = match ping.as_slice() {
            [(peer, Message::Ping { seq, .. })] => (*peer, *seq),
            other => panic!("a round must send exactly one PING, sent {other:?}"),
        };
        let hello = Message::Ack {
            seq,
            updates: vec![news(peer.get(), 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, peer.get(), hello, 1);
        assert_eq!(n.cluster_size(), 2);
        assert_eq!(
            cold_rate_after_round(&mut n, 1),
            50.0,
            "joined, but the peer not heard since: R × β / 2"
        );

        deliver(&mut n, 1, ack(9), PERIOD + 1);
        assert_eq!(
            cold_rate_after_round(&mut n, PERIOD + 1),
            250.0,
            "α × R / 2"
        );
    }

    #[test]
    fn a_node_alone_without_seeds_is_a_cluster_of_one() {
        let mut n = node();
        assert_eq!(cold_rate_after_round(&mut n, 0), 500.0);
    }

    #[test]
    fn the_default_policy_is_a_ten_second_hold_down() {
        assert_eq!(
            node().partition_policy(),
            PartitionPolicy::HoldDown(10 * ONE_SEC)
        );
    }

    #[test]
    fn optimistic_follows_the_surviving_cluster_at_once() {
        let (mut n, buried) = abandoned(PartitionPolicy::Optimistic);
        // Alone: α × R / 1.
        assert_eq!(cold_rate_after_round(&mut n, buried), 500.0);
    }

    #[test]
    fn hold_down_keeps_the_old_size_for_its_duration() {
        let hold = 20 * PERIOD;
        let (mut n, buried) = abandoned(PartitionPolicy::HoldDown(hold));
        assert_eq!(cold_rate_after_round(&mut n, buried), 100.0, "α × R / 5");
        assert_eq!(
            cold_rate_after_round(&mut n, buried + hold + PERIOD),
            500.0,
            "α × R / 1"
        );
    }

    #[test]
    fn without_a_quorum_every_key_drops_to_the_floor() {
        let (mut n, buried) = abandoned(PartitionPolicy::Quorum);
        // R × β / 5, the five the node knows of, the dead included.
        assert_eq!(cold_rate_after_round(&mut n, buried), 20.0);
    }

    #[test]
    fn held_says_a_node_waits_to_join_then_learns_then_is_free() {
        let mut n = waiting_for(PartitionPolicy::default());
        let ping = sent(n.handle(Event::Tick, 0));
        assert_eq!(
            n.held(),
            Held {
                joining: true,
                ..Held::default()
            }
        );
        let (peer, seq) = match ping.as_slice() {
            [(peer, Message::Ping { seq, .. })] => (*peer, *seq),
            other => panic!("a round must send exactly one PING, sent {other:?}"),
        };
        let hello = Message::Ack {
            seq,
            updates: vec![news(peer.get(), 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, peer.get(), hello, 1);
        n.handle(Event::Tick, PERIOD);
        assert_eq!(
            n.held(),
            Held {
                learning: true,
                ..Held::default()
            }
        );

        deliver(&mut n, 1, ack(9), PERIOD + 1);
        n.handle(Event::Tick, 2 * PERIOD);
        assert_eq!(n.held(), Held::default());
    }

    #[test]
    fn held_says_a_node_is_without_a_quorum() {
        let (mut n, buried) = abandoned(PartitionPolicy::Quorum);
        n.handle(Event::Tick, buried.next_multiple_of(PERIOD));
        assert!(n.held().without_quorum);
    }

    #[test]
    fn the_counted_size_keeps_a_lost_member_for_the_hold() {
        let hold = 20 * PERIOD;
        let (mut n, buried) = abandoned(PartitionPolicy::HoldDown(hold));
        n.handle(Event::Tick, buried.next_multiple_of(PERIOD));
        assert_eq!((n.cluster_size(), n.counted_size()), (1, 5));
        n.handle(
            Event::Tick,
            (buried + hold + PERIOD).next_multiple_of(PERIOD),
        );
        assert_eq!((n.cluster_size(), n.counted_size()), (1, 1));
    }

    // Forgetting the dead must not hand the minority a majority of itself:
    // it cannot tell a split from a death, so it keeps counting them.
    #[test]
    fn a_node_without_a_quorum_stays_at_the_floor_after_the_dead_are_forgotten() {
        let (mut n, buried) = abandoned(PartitionPolicy::Quorum);
        let mut now = buried;
        while n.members().dead().count() > 0 {
            now += TICK;
            n.handle(Event::Tick, now);
        }
        assert_eq!(cold_rate_after_round(&mut n, now), 20.0, "R × β / 5");
    }

    // A split and a fleet whose nodes all crashed and came back under new
    // addresses look the same from inside. The size a majority is counted
    // against is held for the quorum memory, not forever: past it, the
    // node counts what it knows.
    #[test]
    fn a_node_without_a_quorum_for_the_quorum_memory_counts_what_it_knows() {
        let (mut n, buried) = abandoned(PartitionPolicy::Quorum);
        let memory = SWIM.tombstone_ttl + 100 * PERIOD;
        n.set_quorum_memory(memory);
        // Held at the floor past the tombstones, as
        // a_node_without_a_quorum_stays_at_the_floor_after_the_dead_are_forgotten
        // shows; then let go, once the last floor has run out: 3 × 5 rounds.
        let mut now = buried;
        while now < buried + memory + 15 * PERIOD {
            now += TICK;
            n.handle(Event::Tick, now);
        }
        assert_eq!(cold_rate_after_round(&mut n, now), 500.0, "α × R / 1");
    }

    // Ticks until `until`, answering the probes to the `answering` peers;
    // the others are gone.
    fn run_answering(n: &mut Node, answering: &[u64], from: Nanos, until: Nanos) {
        let mut now = from;
        while now < until {
            now += TICK;
            for (peer, message) in sent(n.handle(Event::Tick, now)) {
                if let Message::Ping { seq, .. } = message
                    && answering.contains(&peer.get())
                {
                    let answer = Message::Ack {
                        seq,
                        updates: vec![news(peer.get(), 0, Alive)],
                        demand: Vec::new(),
                    };
                    deliver(n, peer.get(), answer, now + 1);
                }
            }
        }
    }

    // A majority may shrink the cluster it counts: a cluster scaled down
    // less than half at a time keeps its quorum all the way.
    #[test]
    fn a_cluster_shrunk_a_minority_at_a_time_keeps_its_quorum() {
        let mut n = node_with([1, 2, 3, 4]);
        n.set_partition_policy(PartitionPolicy::Quorum);
        // 3 and 4 go for good: three of five, then, once they are
        // forgotten, a cluster of three.
        let forgotten = SWIM.suspicion_timeout + SWIM.tombstone_ttl + 10 * PERIOD;
        run_answering(&mut n, &[1, 2], 0, forgotten);
        assert_eq!(n.members().dead().count(), 0);

        // Then 2 goes as well: two of three.
        let end = forgotten + SWIM.suspicion_timeout + 10 * PERIOD;
        run_answering(&mut n, &[1], forgotten, end);
        assert_eq!(n.cluster_size(), 2);
        assert_eq!(cold_rate_after_round(&mut n, end), 250.0, "α × R / 2");
    }

    #[test]
    fn a_member_heard_of_through_gossip_is_reachable() {
        let mut n = node_with([1]);
        let rumor = Message::Ack {
            seq: 9,
            updates: vec![news(1, 0, Alive), news(5, 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 1, rumor, 0);
        assert_eq!(n.address(PeerId::new(5)), Some(addr(5)));
    }

    #[test]
    fn a_seed_is_reachable_before_it_answers() {
        let mut n = node();
        n.add_seed(PeerId::new(3), addr(3));
        assert_eq!(n.address(PeerId::new(3)), Some(addr(3)));
    }

    #[test]
    fn a_node_fed_attempts_hands_out_quotas() {
        let mut n = node();
        n.handle(Event::Tick, 0);
        n.record(
            KEY,
            Tally {
                attempts: 2000,
                ..Tally::default()
            },
            config().limit,
            0,
        );
        assert!(n.is_tracked(KEY));
        n.handle(Event::Tick, ONE_SEC);
        assert!(n.limiter().is_hot(KEY));
        // Alone, nobody to learn from: the share is the whole limit.
        assert_eq!(n.quota(KEY), Some(Quota::new(1000, config().limit.burst)));
    }

    #[test]
    fn a_waiting_node_starts_new_keys_at_the_floor() {
        let mut n = node();
        n.add_seed(PeerId::new(1), addr(1));
        // R × β over itself and its seed; the test config has β = 0.1.
        assert_eq!(n.new_key_quota(), Quota::new(50, 2));
    }

    #[test]
    fn a_node_expecting_peers_waits_with_no_seed_at_all() {
        let mut n = node();
        n.expect_peers(true);
        // R × β over itself alone; the test config has β = 0.1.
        assert_eq!(n.new_key_quota(), Quota::new(100, 2));
        n.add_seed(PeerId::new(1), addr(1));
        n.remove_seed(PeerId::new(1));
        assert_eq!(n.new_key_quota(), Quota::new(100, 2), "still");
        n.expect_peers(false);
        assert_eq!(cold_rate_after_round(&mut n, 0), 500.0, "a fleet of one");
    }

    #[test]
    fn a_node_expecting_peers_stops_waiting_once_it_joins() {
        let mut n = node();
        n.expect_peers(true);
        n.add_seed(PeerId::new(5), addr(5));
        let (_, seq) = round(&mut n, 0);
        let answer = Message::Ack {
            seq,
            updates: vec![news(5, 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 5, answer, ONE_MS);
        n.handle(Event::Tick, PERIOD);
        assert_ne!(n.new_key_quota(), Quota::new(100, 2));
    }

    #[test]
    fn a_removed_seed_is_neither_reached_nor_waited_for() {
        let mut n = node();
        n.add_seed(PeerId::new(1), addr(1));
        n.add_seed(PeerId::new(2), addr(2));
        n.remove_seed(PeerId::new(1));
        assert_eq!(n.address(PeerId::new(1)), None);
        // R × β over itself and the seed left.
        assert_eq!(n.new_key_quota(), Quota::new(50, 2));
        n.remove_seed(PeerId::new(2));
        assert_eq!(cold_rate_after_round(&mut n, 0), 500.0, "alone again");
    }

    #[test]
    fn a_removed_seed_that_answered_stays_a_member() {
        let mut n = node();
        n.add_seed(PeerId::new(5), addr(5));
        let (_, seq) = round(&mut n, 0);
        let answer = Message::Ack {
            seq,
            updates: vec![news(5, 0, Alive)],
            demand: Vec::new(),
        };
        deliver(&mut n, 5, answer, ONE_MS);
        n.remove_seed(PeerId::new(5));
        assert_eq!(n.cluster_size(), 2);
        assert_eq!(n.address(PeerId::new(5)), Some(addr(5)));
    }

    // A node can hear itself: a seed list naming it under another address,
    // or a transport that loops back. It is not its own peer.
    // A hold-down as long as time itself: nothing may overflow.
    #[test]
    fn an_endless_hold_down_overflows_nothing() {
        let (mut n, buried) = abandoned(PartitionPolicy::HoldDown(u64::MAX));
        assert_eq!(
            cold_rate_after_round(&mut n, buried),
            100.0,
            "α × R / 5, held"
        );
    }

    #[test]
    fn a_message_from_the_node_itself_is_ignored() {
        let mut n = node_with([1]);
        let echo = reporting(LOCAL.get(), 3);
        assert!(
            deliver(&mut n, LOCAL.get(), echo, 0).is_empty(),
            "no answer to itself"
        );
        assert!(n.peer_demand().is_empty(), "its own demand is not a peer's");
        assert_eq!(n.cluster_size(), 2);
    }

    #[test]
    fn a_peer_reporting_its_own_demand_is_heard() {
        let mut n = node_with([1]);
        let report = |origin: u64| DemandReport {
            origin,
            epoch: 0,
            round: 3,
            keys: vec![KeyDemand {
                key_hash: KEY,
                estimate: 75.0,
                flow: 0.0,
                primary: true,
            }],
            ..Default::default()
        };
        let ping = |origin| Message::Ping {
            seq: 7,
            updates: Vec::new(),
            demand: vec![report(origin)],
        };
        deliver(&mut n, 1, ping(1), 0);
        let heard = n.peer_demand().get(PeerId::new(1), KEY).unwrap();
        assert_eq!((heard.demand, heard.round), (75.0, 3));

        deliver(&mut n, 1, ping(2), 0);
        assert_eq!(
            n.peer_demand().get(PeerId::new(2), KEY),
            None,
            "demand is taken first hand only"
        );
    }

    fn leave_of(peer: u64) -> Message {
        Message::Leave {
            updates: vec![news(peer, 0, Dead)],
        }
    }

    fn hello(peer: u64, incarnation: u32) -> Message {
        Message::Ping {
            seq: 1,
            updates: vec![news(peer, incarnation, Alive)],
            demand: Vec::new(),
        }
    }

    #[test]
    fn a_run_starts_at_the_incarnation_it_is_given_and_leaves_there() {
        let started = 1_700_000_000;
        let mut n = Node::new(config(), SWIM, LOCAL, addr(LOCAL.get()), 1, started);
        n.introduce(PeerId::new(1), addr(1));
        assert_eq!(n.members().incarnation(), started);
        let told = sent(n.leave(ONE_MS));
        assert!(
            told.iter().all(|(_, message)| *message
                == Message::Leave {
                    updates: vec![news(0, started, Dead)]
                }),
            "a leave is this run's death, not a zero any earlier run could have signed"
        );
    }

    #[test]
    fn a_leave_from_an_earlier_run_does_not_remove_the_restarted_node() {
        let mut peer = node();
        let previous = 1_700_000_000;
        let restarted = previous + 1;
        deliver(&mut peer, 1, hello(1, restarted), ONE_MS);
        deliver(
            &mut peer,
            1,
            Message::Leave {
                updates: vec![news(1, previous, Dead)],
            },
            2 * ONE_MS,
        );
        assert_eq!(peer.members().status(PeerId::new(1)), Some(Alive));
        assert!(!peer.members().has_departed(PeerId::new(1)));
    }

    #[test]
    fn a_node_that_leaves_tells_every_live_peer_and_stops() {
        let mut n = node_with([1, 2, 3]);
        n.handle(Event::Tick, 0);
        let told = sent(n.leave(ONE_MS));
        let mut to: Vec<u64> = told.iter().map(|(peer, _)| peer.get()).collect();
        to.sort();
        assert_eq!(to, [1, 1, 2, 2, 3, 3], "twice, in case one is lost");
        assert!(told.iter().all(|(_, message)| *message == leave_of(0)));
        assert!(n.has_left());

        assert!(n.leave(2 * ONE_MS).is_empty(), "once");
        assert!(n.handle(Event::Tick, PERIOD).is_empty(), "no more rounds");
        let accused = Message::Ping {
            seq: 1,
            updates: vec![news(0, 0, Dead)],
            demand: Vec::new(),
        };
        assert!(
            deliver(&mut n, 1, accused, PERIOD + ONE_MS).is_empty(),
            "its own death is not refuted"
        );
    }

    #[test]
    fn a_peer_that_leaves_is_dead_at_once_and_the_news_passed_on() {
        let mut n = node_with([1, 2]);
        assert!(
            deliver(&mut n, 1, leave_of(1), ONE_MS).is_empty(),
            "unanswered"
        );
        assert_eq!(n.members().status(PeerId::new(1)), Some(Dead));
        assert!(n.members().has_departed(PeerId::new(1)));
        assert_eq!(n.cluster_size(), 2);
        let (_, _, updates) = round_with_news(&mut n, 1);
        assert!(updates.contains(&news(1, 0, Dead)));
    }

    #[test]
    fn under_hold_down_a_peer_that_leaves_is_not_held() {
        let mut n = node_with([1, 2, 3, 4]);
        n.set_partition_policy(PartitionPolicy::HoldDown(30 * PERIOD));
        n.handle(Event::Tick, 0);
        deliver(&mut n, 1, reporting(1, 3), ONE_MS);
        for peer in 2..=4 {
            deliver(&mut n, peer, hello(peer, 0), ONE_MS);
        }
        assert_eq!(cold_rate_after_round(&mut n, PERIOD), 100.0, "α × R / 5");

        deliver(&mut n, 1, leave_of(1), PERIOD + ONE_MS);
        deliver(&mut n, 1, leave_of(1), PERIOD + 2 * ONE_MS);
        assert!(n.peer_demand().is_empty(), "its demand is not held");
        assert_eq!(
            cold_rate_after_round(&mut n, 2 * PERIOD),
            125.0,
            "α × R / 4 at once"
        );
    }

    // A report the peer sent before its leave may arrive after it, reordered
    // on the way: it is too late, and nothing is held for it.
    #[test]
    fn a_report_that_arrives_after_a_leave_is_not_held() {
        let mut n = node_with([1, 2, 3, 4]);
        n.set_partition_policy(PartitionPolicy::HoldDown(30 * PERIOD));
        n.handle(Event::Tick, 0);
        for peer in 2..=4 {
            deliver(&mut n, peer, hello(peer, 0), ONE_MS);
        }
        deliver(&mut n, 1, leave_of(1), ONE_MS);
        deliver(&mut n, 1, reporting(1, 3), 2 * ONE_MS);
        assert_eq!(
            cold_rate_after_round(&mut n, PERIOD),
            125.0,
            "α × R / 4 at once"
        );
        assert!(n.peer_demand().is_empty(), "its demand is not held");

        // Later still, once the leave has been followed: not taken either.
        deliver(&mut n, 1, reporting(1, 4), PERIOD + ONE_MS);
        assert!(n.peer_demand().is_empty(), "nor taken after the round");
    }

    #[test]
    fn a_relayed_report_that_arrives_after_a_leave_is_not_held() {
        let mut n = node_with([1, 2, 3, 4]);
        n.set_partition_policy(PartitionPolicy::HoldDown(30 * PERIOD));
        let (target, seq) = round(&mut n, 0);
        let (helper, _) = tick(&mut n, SWIM.ack_timeout)[0].clone();
        deliver(
            &mut n,
            target.get(),
            leave_of(target.get()),
            SWIM.ack_timeout + ONE_MS,
        );
        deliver(
            &mut n,
            helper.get(),
            ack_reporting(seq, target.get()),
            SWIM.ack_timeout + 2 * ONE_MS,
        );
        n.handle(Event::Tick, PERIOD);
        assert!(n.peer_demand().is_empty(), "its demand is not held");
    }

    #[test]
    fn under_quorum_a_peer_that_leaves_is_not_counted_among_the_dead() {
        let mut n = node_with([1]);
        n.set_partition_policy(PartitionPolicy::Quorum);
        n.handle(Event::Tick, 0);
        deliver(&mut n, 1, leave_of(1), ONE_MS);
        assert_eq!(
            cold_rate_after_round(&mut n, PERIOD),
            500.0,
            "α × R alone, not the floor of a minority"
        );
    }

    #[test]
    fn a_leave_that_is_not_its_senders_own_is_ignored() {
        let mut n = node_with([1, 2]);
        let forged = [
            leave_of(2),
            Message::Leave {
                updates: vec![news(1, 0, Dead), news(2, 0, Dead)],
            },
            Message::Leave {
                updates: vec![news(1, 0, Alive)],
            },
            Message::Leave {
                updates: Vec::new(),
            },
        ];
        for message in forged {
            deliver(&mut n, 1, message, ONE_MS);
        }
        assert_eq!(n.cluster_size(), 3);
    }

    #[test]
    fn a_leave_older_than_the_peers_incarnation_changes_nothing() {
        let mut n = node_with([1]);
        deliver(&mut n, 1, hello(1, 2), ONE_MS);
        deliver(&mut n, 1, leave_of(1), 2 * ONE_MS);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Alive));
        assert!(!n.members().has_departed(PeerId::new(1)));
    }

    #[test]
    fn a_peer_that_left_and_comes_back_is_a_member_again() {
        let mut n = node_with([1]);
        deliver(&mut n, 1, leave_of(1), ONE_MS);
        deliver(&mut n, 1, hello(1, 1), 2 * ONE_MS);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Alive));
        assert!(!n.members().has_departed(PeerId::new(1)));
        assert_eq!(n.cluster_size(), 2);
    }

    // What `node` tells `peer` about it in its answer to `message`.
    fn told_about(node: &mut Node, peer: u64, message: Message, now: Nanos) -> Option<Update> {
        let replies = deliver(node, peer, message, now);
        let [(to, reply)] = replies.as_slice() else {
            panic!("expected one reply, got {replies:?}");
        };
        assert_eq!(to.get(), peer);
        reply.updates().iter().copied().find(|u| u.member == peer)
    }

    // Node 0 holds peer 1 alive at incarnation 2, and the news of it has
    // been spent: from here on, gossip no longer carries it.
    fn holding_peer_one_at_2() -> Node {
        let mut n = node_with([1]);
        for k in 1..=20 {
            deliver(&mut n, 1, hello(1, 2), k * ONE_MS);
        }
        assert_eq!(told_about(&mut n, 1, hello(1, 2), 21 * ONE_MS), None);
        n
    }

    #[test]
    fn a_peer_behind_its_own_incarnation_hears_the_record_we_hold() {
        let mut n = holding_peer_one_at_2();
        // A restart starts it again at 0, and nobody noticed.
        assert_eq!(
            told_about(&mut n, 1, hello(1, 0), 30 * ONE_MS),
            Some(news(1, 2, Alive))
        );
        // Every message says it, not only the reply, while the peer is behind.
        let (target, _, updates) = round_with_news(&mut n, 1);
        assert_eq!(target, PeerId::new(1));
        assert!(updates.contains(&news(1, 2, Alive)), "{updates:?}");
    }

    #[test]
    fn a_peer_that_caught_up_is_told_no_more() {
        let mut n = holding_peer_one_at_2();
        assert!(told_about(&mut n, 1, hello(1, 0), 31 * ONE_MS).is_some());
        assert_eq!(told_about(&mut n, 1, hello(1, 2), 32 * ONE_MS), None);
        assert!(n.behind.is_empty());
    }

    #[test]
    fn the_record_of_a_peer_behind_takes_the_accusations_slot() {
        let mut n = holding_peer_one_at_2();
        // A buffer full of news, as much as one datagram carries.
        let crowd = Message::Ack {
            seq: 999,
            updates: (10..10 + proto::MAX_UPDATES as u64)
                .map(|member| news(member, 0, Alive))
                .collect(),
            demand: Vec::new(),
        };
        deliver(&mut n, 9, crowd, 30 * ONE_MS);
        let replies = deliver(&mut n, 1, hello(1, 0), 31 * ONE_MS);
        let [(_, reply)] = replies.as_slice() else {
            panic!("expected one reply, got {replies:?}");
        };
        assert_eq!(reply.updates().len(), proto::MAX_UPDATES);
        assert!(reply.updates().contains(&news(1, 2, Alive)));
    }

    fn hello_with(peer: u64, extra: Update) -> Message {
        Message::Ping {
            seq: 1,
            updates: vec![news(peer, 0, Alive), extra],
            demand: Vec::new(),
        }
    }

    #[test]
    fn a_forgotten_peer_is_no_longer_behind() {
        let mut n = node_with([1, 2]);
        deliver(&mut n, 1, hello(1, 2), ONE_MS);
        deliver(&mut n, 1, hello(1, 0), 2 * ONE_MS);
        assert!(n.behind.contains(&PeerId::new(1)));
        let obituary = Message::Ack {
            seq: 999,
            updates: vec![news(1, 2, Dead)],
            demand: Vec::new(),
        };
        deliver(&mut n, 2, obituary, 3 * ONE_MS);
        let first = SWIM.tombstone_ttl / PERIOD + 1;
        for k in first..first + 3 {
            let (target, seq) = round(&mut n, k);
            deliver(&mut n, target.get(), ack(seq), k * PERIOD + ONE_MS);
        }
        assert_eq!(n.members().status(PeerId::new(1)), None);
        assert!(n.behind.is_empty());
    }

    #[test]
    fn a_0_7_0_peer_refutes_the_reply_too() {
        // A node of 0.7.0 has no notion of being behind, only the member
        // table: an `Alive` about itself above its own incarnation is news
        // it outbids, and the cluster learns the higher one.
        let mut old = MemberTable::new(PeerId::new(2), addr(2));
        assert_eq!(
            old.apply(news(2, 1, Alive), ONE_MS),
            Applied::Refuted(news(2, 2, Alive))
        );
        assert_eq!(old.incarnation(), 2);
    }

    #[test]
    fn a_node_outbid_on_its_own_record_counts_an_identity_conflict() {
        let mut n = node_with([1]);
        assert_eq!(n.identity_conflicts(), 0);
        deliver(&mut n, 1, hello_with(1, news(0, 3, Alive)), ONE_MS);
        assert_eq!(n.identity_conflicts(), 1);
        assert_eq!(n.members().incarnation(), 4);
        // An accusation refuted is not one: it says nothing of a second
        // instance.
        deliver(&mut n, 1, hello_with(1, news(0, 4, Suspect)), 2 * ONE_MS);
        assert_eq!(n.identity_conflicts(), 1);
        assert_eq!(n.members().incarnation(), 5);
        // Nor is our own record repeated back.
        deliver(&mut n, 1, hello_with(1, news(0, 5, Alive)), 3 * ONE_MS);
        assert_eq!(n.identity_conflicts(), 1);
        deliver(&mut n, 1, hello_with(1, news(0, 6, Alive)), 4 * ONE_MS);
        deliver(&mut n, 1, hello_with(1, news(0, 6, Alive)), 5 * ONE_MS);
        assert_eq!(n.identity_conflicts(), 2);
    }

    #[test]
    fn two_nodes_on_one_address_count_identity_conflicts() {
        // Nodes 0 and 1 both run as peer 0, as when two instances are given
        // one address: a datagram to peer 0 reaches either, by turns. Peers
        // 1 and 2 are nodes 2 and 3.
        let ids = [0u64, 0, 1, 2];
        let mut nodes: Vec<Node> = ids
            .iter()
            .enumerate()
            .map(|(i, &id)| Node::new(config(), SWIM, PeerId::new(id), addr(id), i as u64 + 1, 0))
            .collect();
        for (i, node) in nodes.iter_mut().enumerate() {
            for peer in [0u64, 1, 2].into_iter().filter(|&peer| peer != ids[i]) {
                node.introduce(PeerId::new(peer), addr(peer));
            }
        }
        // Two instances that agree on everything never conflict. One
        // refuted a suspicion before the other came up: it is a step
        // ahead, and from then on each outbids the other.
        let suspicion = Message::Ping {
            seq: 1,
            updates: vec![news(2, 0, Alive), news(0, 0, Suspect)],
            demand: Vec::new(),
        };
        deliver(&mut nodes[0], 2, suspicion, 0);
        assert_eq!(nodes[0].members().incarnation(), 1);
        let mut turn = 0;
        let mut in_flight: Vec<(u64, PeerId, Vec<u8>)> = Vec::new();
        for ms in 0..10_000u64 {
            let now = ms * ONE_MS;
            let mut sent = Vec::new();
            for (from, to, bytes) in std::mem::take(&mut in_flight) {
                let index = match to.get() {
                    0 => {
                        turn += 1;
                        turn % 2
                    }
                    peer => peer as usize + 1,
                };
                let event = Event::MessageReceived {
                    from: PeerId::new(from),
                    bytes: &bytes,
                };
                for Action::SendTo { peer, bytes } in nodes[index].handle(event, now) {
                    sent.push((ids[index], *peer, bytes.clone()));
                }
            }
            if now.is_multiple_of(TICK) {
                for (index, node) in nodes.iter_mut().enumerate() {
                    for Action::SendTo { peer, bytes } in node.handle(Event::Tick, now) {
                        sent.push((ids[index], *peer, bytes.clone()));
                    }
                }
            }
            in_flight = sent;
        }
        for twin in &nodes[..2] {
            assert!(
                twin.identity_conflicts() >= 5,
                "{} conflicts in 10 s",
                twin.identity_conflicts()
            );
        }
        for other in &nodes[2..] {
            assert_eq!(other.identity_conflicts(), 0);
        }
    }

    // Plays 300 rounds against a silent peer X, either recording its ACKs or
    // replaying the ones recorded by another run.
    fn run_with(
        record: Option<&std::collections::HashMap<(u64, u32), Message>>,
    ) -> (
        Option<Status>,
        std::collections::HashMap<(u64, u32), Message>,
    ) {
        let mut seen = std::collections::HashMap::new();
        let seed = if record.is_some() { 0xDEAD_BEEF } else { 1 };
        let mut n = Node::new(config(), SWIM, LOCAL, addr(LOCAL.get()), seed, 0);
        n.introduce(PeerId::new(1), addr(1));
        n.introduce(PeerId::new(2), addr(2));
        const X: u64 = 1;
        for k in 0..300u64 {
            let t = k * PERIOD;
            let sent = sent(n.handle(Event::Tick, t));
            for (peer, m) in &sent {
                if let Message::Ping { seq, .. } = m {
                    let reply = Message::Ack {
                        seq: *seq,
                        updates: vec![news(peer.get(), 0, Alive)],
                        demand: Vec::new(),
                    };
                    match record {
                        // First run: everybody answers, and the attacker records.
                        None => {
                            seen.insert((peer.get(), *seq), reply.clone());
                            deliver(&mut n, peer.get(), reply, t + ONE_MS);
                        }
                        // Second run: X is dead; Y answers; attacker replays.
                        Some(rec) => {
                            if peer.get() != X {
                                deliver(&mut n, peer.get(), reply, t + ONE_MS);
                            } else if let Some(old) = rec.get(&(X, *seq)) {
                                deliver(&mut n, X, old.clone(), t + ONE_MS);
                            }
                        }
                    }
                }
            }
            // Past the ack timeout: escalation to helpers.
            let t2 = t + PERIOD / 2 + ONE_MS;
            for (peer, m) in sent_tick(&mut n, t2) {
                if let (Message::PingReq { seq, .. }, Some(rec)) = (&m, record)
                    && let Some(old) = rec.get(&(peer.get(), *seq))
                {
                    deliver(&mut n, peer.get(), old.clone(), t2 + ONE_MS);
                }
            }
        }
        (n.members().status(PeerId::new(X)), seen)
    }

    fn sent_tick(n: &mut Node, t: Nanos) -> Vec<(PeerId, Message)> {
        sent(n.handle(Event::Tick, t))
    }

    #[test]
    fn recorded_acks_of_a_previous_run_do_not_keep_a_dead_peer_alive() {
        let (_, recorded) = run_with(None);
        let (control, _) = run_with(Some(&std::collections::HashMap::new()));
        let (replayed, _) = run_with(Some(&recorded));
        // Dead, or already forgotten once its tombstone expired.
        let gone = |s: Option<Status>| matches!(s, None | Some(Dead));
        assert!(gone(control), "control: {control:?}");
        assert!(gone(replayed), "replayed: {replayed:?}");
    }

    fn first_seq(seed: u64) -> u32 {
        let mut n = Node::new(config(), SWIM, LOCAL, addr(LOCAL.get()), seed, 0);
        n.introduce(PeerId::new(1), addr(1));
        round(&mut n, 0).1
    }

    #[test]
    fn two_runs_start_their_seq_apart() {
        assert_ne!(first_seq(1), first_seq(2));
    }

    #[test]
    fn the_same_seed_starts_the_same_seq() {
        assert_eq!(first_seq(7), first_seq(7));
    }

    fn gossip(n: &mut Node, from: u64, updates: Vec<Update>, now: Nanos) {
        let mut all = vec![news(from, 0, Alive)];
        all.extend(updates);
        deliver(
            n,
            from,
            Message::Ack {
                seq: 999,
                updates: all,
                demand: Vec::new(),
            },
            now,
        );
    }

    #[test]
    fn the_member_cap_is_8192_unless_set() {
        let mut n = node();
        assert_eq!(n.max_members(), DEFAULT_MAX_MEMBERS);
        assert_eq!(DEFAULT_MAX_MEMBERS, 8192);
        n.set_max_members(4);
        assert_eq!(n.max_members(), 4);
        assert_eq!(n.members_refused(), 0);
    }

    #[test]
    #[should_panic(expected = "max_members")]
    fn a_cap_of_no_member_is_refused() {
        node().set_max_members(0);
    }

    #[test]
    fn a_full_table_refuses_strangers_and_counts_them() {
        let mut n = node_with([1, 2, 3]);
        n.set_max_members(4);
        assert_eq!(n.members().known(), 4);
        gossip(&mut n, 1, vec![news(5, 0, Alive)], 0);
        assert_eq!(n.members().status(PeerId::new(5)), None);
        assert_eq!(n.members_refused(), 1);
        assert_eq!(n.members().known(), 4);
        assert_eq!(n.cluster_size(), 4);
        // A stranger knocking itself is a newcomer like any other.
        gossip(&mut n, 6, Vec::new(), ONE_MS);
        assert_eq!(n.members().status(PeerId::new(6)), None);
        assert_eq!(n.members_refused(), 2);
        assert_eq!(n.footprint().last_heard, 1, "only member 1 is heard of");
    }

    // Review Focus 3: a refusal blocks only newcomers.
    #[test]
    fn a_full_table_still_tracks_its_members() {
        let mut n = node_with([1, 2, 3]);
        n.set_max_members(4);
        gossip(&mut n, 2, vec![news(1, 0, Suspect)], 0);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Suspect));
        gossip(&mut n, 2, vec![news(1, 0, Dead)], ONE_MS);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Dead));
        gossip(&mut n, 1, vec![news(1, 1, Alive)], 2 * ONE_MS);
        assert_eq!(n.members().status(PeerId::new(1)), Some(Alive), "back");
        gossip(&mut n, 2, vec![news(1, 1, Dead)], 3 * ONE_MS);
        assert_eq!(n.members_refused(), 0);

        // Past its tombstone the dead member is forgotten, and its slot is
        // free for whoever comes first: a newcomer here.
        let forgotten_at = 3 * ONE_MS + SWIM.tombstone_ttl;
        n.handle(Event::Tick, forgotten_at);
        assert_eq!(n.members().status(PeerId::new(1)), None);
        assert_eq!(n.members().known(), 3);
        gossip(&mut n, 2, vec![news(5, 0, Alive)], forgotten_at + ONE_MS);
        assert_eq!(n.members().status(PeerId::new(5)), Some(Alive));
        assert_eq!(n.members().known(), 4);
        assert_eq!(n.members_refused(), 0);

        // The forgotten one is a stranger now, and the table is full again.
        gossip(
            &mut n,
            2,
            vec![news(1, 2, Alive)],
            forgotten_at + 2 * ONE_MS,
        );
        assert_eq!(n.members().status(PeerId::new(1)), None);
        assert_eq!(n.members_refused(), 1);
    }

    // A sender refused by the full table is no member, and its demand is
    // not kept: a stranger opening each datagram under a new ID would
    // otherwise grow the peers' demand with the flood and lower every
    // share.
    #[test]
    fn a_refused_senders_demand_is_not_kept() {
        let mut n = node_with([1, 2, 3]);
        n.set_max_members(4);
        let report = |origin: u64| DemandReport {
            origin,
            epoch: 1,
            round: 1,
            keys: vec![KeyDemand {
                key_hash: KEY,
                estimate: 500.0,
                flow: 0.0,
                primary: true,
            }],
            ..Default::default()
        };
        let ping = |origin: u64| Message::Ping {
            seq: 7,
            updates: vec![news(origin, 0, Alive)],
            demand: vec![report(origin)],
        };
        deliver(&mut n, 9, ping(9), 0);
        assert_eq!(n.members_refused(), 1);
        assert_eq!(n.peer_demand().len(), 0);
        assert_eq!(n.peer_demand().total(KEY), 0.0);
        assert_eq!(n.footprint().peer_demand_keys, 0);

        // A member's demand is kept as ever.
        deliver(&mut n, 1, ping(1), ONE_MS);
        assert_eq!(n.peer_demand().total(KEY), 500.0);
    }

    // A newcomer's opening record makes it a member, so it can be probed.
    // The demand in that same datagram waits: an address counts, and its
    // report is kept, only once it answers a ping we sent there.
    #[test]
    fn a_newcomers_report_waits_until_it_answers_our_ping() {
        let mut n = node_with([1]);
        let report = DemandReport {
            origin: 5,
            epoch: 1,
            round: 1,
            keys: vec![KeyDemand {
                key_hash: KEY,
                estimate: 300.0,
                flow: 0.0,
                primary: true,
            }],
            ..Default::default()
        };
        let announcing = Message::Ping {
            seq: 7,
            updates: vec![news(5, 0, Alive)],
            demand: vec![report.clone()],
        };
        deliver(&mut n, 5, announcing, 0);
        assert_eq!(n.members().status(PeerId::new(5)), Some(Alive));
        assert_eq!(n.peer_demand().total(KEY), 0.0, "not checked yet");

        let mut answered = false;
        for k in 1..9 {
            let (target, seq) = round(&mut n, k);
            let at = k * PERIOD + ONE_MS;
            if target == PeerId::new(5) {
                deliver(
                    &mut n,
                    5,
                    Message::Ack {
                        seq,
                        updates: vec![news(5, 0, Alive)],
                        demand: vec![report],
                    },
                    at,
                );
                answered = true;
                break;
            }
            deliver(&mut n, target.get(), ack(seq), at);
        }
        assert!(answered, "the newcomer is probed");
        assert_eq!(n.peer_demand().total(KEY), 300.0);
    }

    #[test]
    fn a_lower_cap_evicts_nobody() {
        let mut n = node_with([1, 2, 3]);
        n.set_max_members(2);
        assert_eq!(n.members().known(), 4);
        assert_eq!(n.cluster_size(), 4);
        gossip(&mut n, 2, vec![news(5, 0, Alive)], 0);
        assert_eq!(n.members_refused(), 1);
    }

    // A refused newcomer is a node this one cannot count, and a share over
    // too small an N admits more than R across the fleet. So for a
    // tombstone_ttl after a live newcomer was refused, the limit is shared
    // over at least max_members, and every key is held at its floor.
    #[test]
    fn a_full_table_shares_over_at_least_max_members() {
        let mut n = node_with([1, 2, 3]);
        n.set_partition_policy(PartitionPolicy::Optimistic);
        n.set_max_members(4);
        // A dead member keeps its slot until it is forgotten, but is not
        // counted in N.
        gossip(&mut n, 1, vec![news(3, 0, Dead)], 0);
        assert_eq!(n.counted_size(), 3);

        let refused_at = ONE_MS;
        gossip(&mut n, 1, vec![news(5, 0, Alive)], refused_at);
        assert_eq!(n.members_refused(), 1);
        assert_eq!(n.counted_size(), 4);
        assert!(n.held().members_full);
        // Every key at the floor over max_members: the hot shares leave the
        // refused node's demand out, whatever N they are taken over.
        assert!(n.new_key_factor() <= config().floor_factor / 4.0);

        // News of a dead stranger says nobody is serving unseen: it is
        // refused all the same, but holds nothing.
        let mut quiet = node_with([1, 2, 3]);
        quiet.set_partition_policy(PartitionPolicy::Optimistic);
        quiet.set_max_members(4);
        gossip(&mut quiet, 1, vec![news(3, 0, Dead), news(5, 0, Dead)], 0);
        assert_eq!(quiet.members_refused(), 1);
        assert_eq!(quiet.counted_size(), 3);
        assert!(!quiet.held().members_full);

        // Up to a tombstone_ttl after the refusal, whatever else the
        // rounds find out meanwhile.
        let mut now = refused_at;
        while now + PERIOD < refused_at + SWIM.tombstone_ttl {
            now += PERIOD;
            n.handle(Event::Tick, now);
            assert!(n.counted_size() >= 4, "at {} ms", now / ONE_MS);
        }
        // Then, with no refusal since, back to the live count.
        n.handle(Event::Tick, refused_at + SWIM.tombstone_ttl);
        assert_eq!(n.counted_size(), n.cluster_size());
        assert!(n.counted_size() < 4);
        assert!(!n.held().members_full);
    }

    #[test]
    fn a_full_table_tells_the_sender_its_ping_was_refused() {
        let mut n = node_with([1]);
        n.set_max_members(2);
        let ping = Message::Ping {
            seq: 7,
            updates: vec![news(3, 0, Alive)],
            demand: Vec::new(),
        };
        let replies = deliver(&mut n, 3, ping, 0);
        assert_eq!(
            replies,
            [(
                PeerId::new(3),
                Message::Full {
                    seq: 7,
                    updates: vec![news(0, 0, Alive)],
                }
            )]
        );
        assert_eq!(n.address(PeerId::new(3)), Some(addr(3)));
        assert!(n.held().members_full);
        assert!(n.footprint().denied <= n.max_members());
    }

    #[test]
    fn a_node_told_the_table_is_full_holds_every_key_at_the_floor() {
        let mut n = node_with([1]);
        n.set_max_members(4);
        let (target, seq) = round(&mut n, 0);
        assert_eq!(target, PeerId::new(1));

        let ignored = Message::Full {
            seq: seq.wrapping_add(1),
            updates: vec![news(1, 0, Alive)],
        };
        deliver(&mut n, 1, ignored, ONE_MS);
        assert!(
            !n.held().members_full,
            "a seq we did not send proves nothing"
        );

        let notice = Message::Full {
            seq,
            updates: vec![news(1, 0, Alive)],
        };
        deliver(&mut n, 1, notice, 2 * ONE_MS);
        assert!(n.held().members_full);
        assert_eq!(n.counted_size(), 4);
        assert!(n.new_key_factor() <= config().floor_factor / 4.0);
        assert_eq!(
            n.awaiting_ack(),
            None,
            "they answered, so they are not suspected"
        );
    }
}
