//! The builder: what a node is told, checked before anything starts.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use rateguard_core::gcra::MAX_BURST;
use rateguard_core::limiter::Config;
use rateguard_core::node::SwimConfig;
use rateguard_core::partition;
use rateguard_proto::auth::{Auth, AuthError, GossipAuth, Secret};

use crate::key::KeySalt;

/// α: the part of the per-node rate a cold key gets, and the hot threshold.
const ALPHA: f64 = 0.5;
/// β: the floor of a hot key's share; calibrated in the simulator (spec
/// §10.3).
const BETA: f64 = 0.05;
const ONE_SEC: u64 = 1_000_000_000;
/// The most keys one node keeps state for: a table of 2²¹ slots, 64 MB.
const MAX_TRACKED_KEYS: usize = 1 << 20;

/// The longest list of the keys denied most.
const MAX_MOST_DENIED: usize = 1024;

/// The largest member table a node may be given.
const MAX_MAX_MEMBERS: usize = 65_536;

/// A duration in nanoseconds, the longest ones held at `u64::MAX` (584
/// years) rather than cut down to whatever their low bits say.
fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// What a node does when its cluster shrinks: the CAP trade-off as a
/// setting. When the network splits into k groups, each sees only itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PartitionPolicy {
    /// Shares follow the surviving cluster at once: up to k times the limit
    /// during a split, nothing ever left unused.
    Optimistic,
    /// For this long after the cluster shrinks, shares are computed as if it
    /// had not: about the limit for that long, k times it after. Most
    /// apparent splits are a GC pause or a restart lasting seconds.
    HoldDown(Duration),
    /// A node that cannot see a majority of the cluster it knows drops every
    /// key to a small floor: the limit plus the minority's floors during a
    /// split, and the minority all but stops serving. For as long as
    /// [`Builder::quorum_memory`], an hour by default.
    Quorum,
}
impl Default for PartitionPolicy {
    /// A 10-second hold-down.
    fn default() -> Self {
        PartitionPolicy::HoldDown(Duration::from_secs(10))
    }
}
impl PartitionPolicy {
    fn to_core(self) -> partition::PartitionPolicy {
        match self {
            PartitionPolicy::Optimistic => partition::PartitionPolicy::Optimistic,
            PartitionPolicy::HoldDown(hold) => partition::PartitionPolicy::HoldDown(nanos(hold)),
            PartitionPolicy::Quorum => partition::PartitionPolicy::Quorum,
        }
    }
}

/// Configures and starts a node; see [`Guard::builder`](crate::Guard).
#[derive(Debug, Clone, Default)]
pub struct Builder {
    bind: Option<String>,
    advertise: Option<String>,
    seeds: Vec<String>,
    limit: Option<crate::Limit>,
    burst: Option<u32>,
    policy: Option<PartitionPolicy>,
    quorum_memory: Option<Duration>,
    period: Option<Duration>,
    hot_keys: Option<usize>,
    tracked_keys: Option<usize>,
    dry_run: bool,
    classes: Vec<(String, crate::Limit)>,
    max_classes: Option<usize>,
    max_key_limits: Option<usize>,
    most_denied: Option<usize>,
    max_members: Option<usize>,
    // Secret's Debug shows none of its bytes, so the derived Debug of the
    // builder shows none either.
    gossip_auth: GossipAuth,
    secrets: Vec<Secret>,
    insecure_gossip: bool,
    // Taken in at once, the bytes not kept: KeySalt's Debug shows none of
    // its own, and a salt too short is only its length until it is refused.
    salt: Option<Result<KeySalt, usize>>,
}

impl Builder {
    /// A builder with nothing set; the same as [`Guard::builder`](crate::Guard::builder).
    pub fn new() -> Self {
        Self::default()
    }

    /// The UDP address to listen on, as `ip:port`.
    pub fn bind(mut self, addr: impl Into<String>) -> Self {
        self.bind = Some(addr.into());
        self
    }

    /// The address the other nodes reach this one at. Required when binding
    /// to an unspecified IP (`0.0.0.0`, `::`); in Kubernetes, the pod IP.
    pub fn advertise(mut self, addr: impl Into<String>) -> Self {
        self.advertise = Some(addr.into());
        self
    }

    /// Peers to join through, as `ip:port` or `host:port`; any live member
    /// is enough. A name is looked up when the node starts and again while
    /// it runs, every address it resolves to a seed: a DNS name for the
    /// whole fleet, such as a Kubernetes headless service, keeps up with
    /// instances that come and go. The names are looked up all at once,
    /// each given up on after 20 s; a name whose lookup fails or times out
    /// keeps its last addresses. Until the node joins someone, every key is
    /// held at the floor `R × β`, even while a name resolves to nobody yet.
    /// Once its names resolve to this node alone three lookups in a row,
    /// about 4 s, it takes itself for the whole fleet, a single replica,
    /// and gets the whole limit: replicas that become ready further apart
    /// than that may admit over the limit until they find each other.
    pub fn seeds<S: Into<String>>(mut self, seeds: impl IntoIterator<Item = S>) -> Self {
        self.seeds = seeds.into_iter().map(Into::into).collect();
        self
    }

    /// Requests per second per key, across the whole cluster: the same as
    /// [`default_limit`](Builder::default_limit) with
    /// [`Limit::per_second`](crate::Limit::per_second).
    pub fn limit(self, per_sec: u32) -> Self {
        self.default_limit(crate::Limit::per_second(per_sec))
    }

    /// The limit of every key in no class, in any form: per second, minute
    /// or hour. The last of [`limit`](Builder::limit) and this wins.
    pub fn default_limit(mut self, limit: crate::Limit) -> Self {
        self.limit = Some(limit);
        self
    }

    /// How many requests the fleet may admit back to back, whichever of
    /// [`limit`](Builder::limit) and [`default_limit`](Builder::default_limit)
    /// set the limit, and in whatever order: it replaces the limit's own
    /// burst. Each instance gets its share of it, the same fraction as its
    /// share of the rate, at least 1, and at least 2 when the share is above
    /// zero and this burst allows it. Defaults to a twentieth of the
    /// count, and never less than 1.
    pub fn burst(mut self, burst: u32) -> Self {
        self.burst = Some(burst);
        self
    }

    /// What to do when the cluster shrinks; defaults to a 10 s hold-down.
    pub fn partition_policy(mut self, policy: PartitionPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Under [`PartitionPolicy::Quorum`], how long a node without a majority
    /// keeps counting it against the cluster it last saw; defaults to an
    /// hour. Past it the members it misses are taken for gone: nodes that
    /// crashed and came back under new addresses look the same as a split,
    /// and would otherwise hold the cluster at the floor for good. A split
    /// that lasts longer is served as under `Optimistic`.
    pub fn quorum_memory(mut self, memory: Duration) -> Self {
        self.quorum_memory = Some(memory);
        self
    }

    /// How often nodes exchange membership and demand; defaults to 200 ms.
    pub fn protocol_period(mut self, period: Duration) -> Self {
        self.period = Some(period);
        self
    }

    /// How many keys one node coordinates at once; at most 64, the default.
    pub fn hot_keys(mut self, n: usize) -> Self {
        self.hot_keys = Some(n);
        self
    }

    /// Starts the node in a dry run: every request is admitted, and those
    /// that would have been denied are counted in
    /// [`Stats::denied`](crate::Stats::denied). Off by default; see
    /// [`Guard::set_dry_run`](crate::Guard::set_dry_run).
    pub fn dry_run(mut self, on: bool) -> Self {
        self.dry_run = on;
        self
    }

    /// Adds a class of limits: keys checked with
    /// [`Guard::check_in`](crate::Guard::check_in) in the class `name` are
    /// held to `limit` instead of [`limit`](Builder::limit). Named again,
    /// a class takes the last limit given. Classes change on the fly too,
    /// see [`Guard::set_class`](crate::Guard::set_class).
    pub fn class(mut self, name: impl Into<String>, limit: crate::Limit) -> Self {
        self.classes.push((name.into(), limit));
        self
    }

    /// The most named classes the node keeps, the default class aside;
    /// defaults to 64, at most 4096.
    pub fn max_classes(mut self, n: usize) -> Self {
        self.max_classes = Some(n);
        self
    }

    /// The most key limits the node keeps, see
    /// [`Guard::set_key_limit`](crate::Guard::set_key_limit); defaults to
    /// 4096, at most 1048576 ([`Error::TooLargeMaxKeyLimits`] over that).
    /// Each is two short strings and a limit, so the default is some half
    /// a megabyte.
    pub fn max_key_limits(mut self, n: usize) -> Self {
        self.max_key_limits = Some(n);
        self
    }

    /// Signs the gossip with a secret every node of the cluster shares, so
    /// that under [`GossipAuth::Required`] a node holding none can neither
    /// join nor speak for its members: how in `mode`, with `secrets`, at
    /// most two. The first signs, any of
    /// them verifies a peer's; a rotation from secret A to B goes `[A, B]`,
    /// `[B, A]`, `[B]`, each step on every node before the next. The gossip
    /// is not encrypted all the same: whoever sees the traffic reads it.
    ///
    /// [`GossipAuth::Off`] sends the bytes of 0.5 and keeps no secret it
    /// is given. It does not start unless
    /// [`insecure_gossip`](Builder::insecure_gossip) is set: anyone who can
    /// reach the port could otherwise join. A cluster starts signing in
    /// two steps, every node on 0.6 first:
    /// [`GossipAuth::Transitional`], then [`GossipAuth::Required`]. What
    /// is refused is counted in
    /// [`Stats::rejected_datagrams`](crate::Stats::rejected_datagrams).
    /// Changed on the fly with
    /// [`Guard::set_gossip_auth`](crate::Guard::set_gossip_auth).
    ///
    /// A mode other than `Off` with no secret, or more than two secrets, is
    /// [`Error::GossipAuth`] when the node starts. Make each secret with
    /// [`Secret::new`]: at least 32 bytes, random ones.
    pub fn gossip_auth(mut self, mode: GossipAuth, secrets: Vec<Secret>) -> Self {
        self.gossip_auth = mode;
        self.secrets = secrets;
        self
    }

    /// Starts with unsigned gossip. Without this, and without a secret in
    /// [`gossip_auth`](Builder::gossip_auth), [`Builder::spawn`] refuses:
    /// the port would otherwise trust whoever can reach it.
    pub fn insecure_gossip(mut self, yes: bool) -> Self {
        self.insecure_gossip = yes;
        self
    }

    /// Hashes keys with a salt, so that a client who picks the keys, an IP
    /// address or a tenant ID, cannot find one that shares another's slot,
    /// and its limit, here and in the gossip: SipHash-1-3 keyed by the
    /// salt instead of xxh3. At least 16 bytes, random ones, the same on
    /// every node; a longer salt is cut down to 128 bits through SHA-256.
    /// Without one, the hashes are those of 0.5. Match the hashes of
    /// [`Stats::most_denied`](crate::Stats::most_denied) with
    /// [`Guard::key_hash_in`](crate::Guard::key_hash_in) then, not
    /// [`key_hash_in`](crate::key_hash_in).
    ///
    /// Set it when the cluster is created. Nodes whose salts differ do not
    /// know each other's keys, and nothing tells: each takes its share as
    /// if the others' demand were for other keys, up to N times the limit
    /// for N nodes. A salt is set or changed by restarting every node at
    /// once, never by a rolling update: one would admit up to that much for
    /// as long as it lasts. Not changed on the fly.
    ///
    /// Fewer than 16 bytes are [`Error::ShortSalt`] when the node starts.
    pub fn key_salt(mut self, salt: impl Into<Vec<u8>>) -> Self {
        let salt = salt.into();
        self.salt = Some(KeySalt::new(&salt).map_err(|_| salt.len()));
        self
    }

    /// How many keys [`Stats::most_denied`](crate::Stats::most_denied) and
    /// [`Stats::most_shadow_denied`](crate::Stats::most_shadow_denied) list:
    /// 10 unless set, 0 for none. At most 1024, or [`Error::TooManyMostDenied`]
    /// when the node starts. The lists are made once a tick over every
    /// tracked key, whatever their length.
    pub fn most_denied(mut self, k: usize) -> Self {
        self.most_denied = Some(k);
        self
    }

    /// The most members one node keeps in its table, the dead not yet
    /// forgotten and itself included: 8192 unless set, from 1 to 65,536,
    /// or [`Error::TooLargeMaxMembers`] when the node starts. Set it above
    /// the largest the cluster gets, counting every address that churned
    /// in the last 10 minutes (the time the dead are remembered): about
    /// twice the fleet for rolling deploys that give pods new addresses.
    ///
    /// While the table is full, news of a member not seen before is
    /// refused and counted in
    /// [`Stats::members_refused`](crate::Stats::members_refused); nobody
    /// is evicted for it, and a slot frees when a dead member is forgotten.
    /// For 10 minutes after it refused a live newcomer, or a peer answered
    /// its ping with a full table, an instance shares the limit as if `n`
    /// nodes were up and holds every key at the floor `R × β / n`
    /// ([`Stats::members_full`](crate::Stats::members_full)): there are
    /// nodes it cannot count. The refusal is answered, and those addresses
    /// are probed again, so the hold lasts while they still answer. Over
    /// the cap the fleet stays within the limit by sitting at that floor.
    /// Size the cap with room (the default covers fleets up to about 4000
    /// instances under rolling deploys), and treat any growth of
    /// `members_refused` in a legitimate fleet as a reason to raise it now.
    /// The cap bounds memory, not availability: with unsigned gossip a
    /// stranger who reaches the port can fill the table with made-up
    /// members. One that never answers a ping is not part of N, so the
    /// shares do not follow it; a host that answers on many ports is, up
    /// to the cap, and once the table is full real newcomers wait for a
    /// slot. Only [`gossip_auth`](Builder::gossip_auth) keeps strangers out.
    pub fn max_members(mut self, n: usize) -> Self {
        self.max_members = Some(n);
        self
    }

    /// The ceiling on keys one node keeps state for; defaults to 4096.
    pub fn tracked_keys(mut self, n: usize) -> Self {
        self.tracked_keys = Some(n);
        self
    }

    /// Binds the socket and starts the node in the current tokio runtime.
    ///
    /// # Errors
    ///
    /// If a setting is missing or out of range, if there is no tokio
    /// runtime or it lacks timers or IO, or if the socket cannot be bound;
    /// see [`Error`]. Nothing is started then. tokio cannot be asked whether
    /// a runtime has timers and IO, only tried, so a runtime without them
    /// also shows its panic message on stderr, through the panic hook.
    pub fn spawn(self) -> Result<crate::Guard, Error> {
        let mut settings = self.settings()?;
        tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let ticker = ticker(&settings)?;
        let socket = std::net::UdpSocket::bind(settings.bind).map_err(Error::Bind)?;
        // Advertising the bind address: the port the OS picked if it was 0.
        if self.advertise.is_none() {
            settings.advertise = socket.local_addr().map_err(Error::Bind)?;
        }
        socket.set_nonblocking(true).map_err(Error::Bind)?;
        // Like timers, a runtime built without IO only shows by trying.
        let socket = std::panic::catch_unwind(|| tokio::net::UdpSocket::from_std(socket))
            .map_err(|_| Error::NoIo)?
            .map_err(Error::Bind)?;
        Ok(start(settings, socket, ticker))
    }

    /// [`spawn`](Builder::spawn) over a transport of the caller's, for tests
    /// and simulators; `bind` is then only checked, not bound.
    #[doc(hidden)]
    pub fn spawn_on<T: crate::Transport>(self, transport: T) -> Result<crate::Guard, Error> {
        let settings = self.settings()?;
        tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let ticker = ticker(&settings)?;
        Ok(start(settings, transport, ticker))
    }

    pub(crate) fn settings(&self) -> Result<Settings, Error> {
        let address = |text: &String| {
            text.parse::<SocketAddr>()
                .map_err(|_| Error::BadAddress(text.clone()))
        };
        let bind = address(self.bind.as_ref().ok_or(Error::MissingBind)?)?;
        let advertise = match &self.advertise {
            Some(text) => address(text)?,
            None if bind.ip().is_unspecified() => return Err(Error::MissingAdvertise),
            None => bind,
        };
        if advertise.ip().is_unspecified() {
            return Err(Error::UnspecifiedAdvertise);
        }
        // Port 0 is the OS's pick, known only once bound. Without an
        // explicit advertise, spawn() advertises the bound socket; with one,
        // port 0 on either side means nobody could reach the node.
        if self.advertise.is_some() && (advertise.port() == 0 || bind.port() == 0) {
            return Err(Error::AdvertisePortZero);
        }
        let mut seeds = Vec::new();
        let mut names = Vec::new();
        for text in &self.seeds {
            match seed(text) {
                Some(Seed::Address(address)) => seeds.push(address),
                Some(Seed::Name(host, port)) => names.push((host, port)),
                None => return Err(Error::BadSeed(text.clone())),
            }
        }

        let mut limit = self.limit.ok_or(Error::MissingLimit)?;
        if let Some(burst) = self.burst {
            limit = limit.burst(burst);
        }
        let default_limit = limit;
        let limit = limit.to_core()?;
        let hot_keys = self.hot_keys.unwrap_or(rateguard_proto::MAX_DEMAND_KEYS);
        if hot_keys == 0 || hot_keys > rateguard_proto::MAX_DEMAND_KEYS {
            return Err(Error::TooManyHotKeys(hot_keys));
        }
        let tracked_keys = self.tracked_keys.unwrap_or(4096);
        if tracked_keys < hot_keys {
            return Err(Error::TooFewTrackedKeys);
        }
        if tracked_keys > MAX_TRACKED_KEYS {
            return Err(Error::TooManyTrackedKeys(tracked_keys));
        }
        let max_classes = self.max_classes.unwrap_or(64);
        if max_classes > crate::classes::MAX_CLASSES {
            return Err(Error::TooManyClasses(max_classes));
        }
        let classes = crate::classes::checked(self.classes.clone(), max_classes)?;
        let max_key_limits = self.max_key_limits.unwrap_or(4096);
        if max_key_limits > crate::key_limits::MAX_KEY_LIMITS {
            return Err(Error::TooLargeMaxKeyLimits(max_key_limits));
        }
        let most_denied = self.most_denied.unwrap_or(10);
        if most_denied > MAX_MOST_DENIED {
            return Err(Error::TooManyMostDenied(most_denied));
        }
        let max_members = self
            .max_members
            .unwrap_or(rateguard_core::node::DEFAULT_MAX_MEMBERS);
        if !(1..=MAX_MAX_MEMBERS).contains(&max_members) {
            return Err(Error::TooLargeMaxMembers(max_members));
        }
        let period = nanos(self.period.unwrap_or(Duration::from_millis(200)));
        if period / 4 == 0 {
            return Err(Error::ZeroPeriod);
        }
        if self.gossip_auth == GossipAuth::Off && !self.insecure_gossip {
            return Err(Error::UnsignedGossip);
        }
        let auth = Auth::new(self.gossip_auth, self.secrets.clone()).map_err(Error::GossipAuth)?;
        let salt = self.salt.clone().transpose().map_err(Error::ShortSalt)?;

        let core = Config {
            limit,
            alpha: ALPHA,
            floor_factor: BETA,
            cooldown: 5 * ONE_SEC,
            hot_set_size: hot_keys,
            max_tracked_keys: tracked_keys,
            demand_time_constant: ONE_SEC,
        };
        // The defaults are tuned for 200 ms; whatever must outlast a period
        // is stretched to one if the period is longer.
        let defaults = SwimConfig::default();
        let swim = SwimConfig {
            protocol_period: period,
            ack_timeout: period / 2,
            suspicion_timeout: defaults.suspicion_timeout.max(period),
            // A tombstone must outlive the suspicion, or `Node::new` panics.
            tombstone_ttl: defaults.tombstone_ttl.max(period),
            reconnect_interval: defaults.reconnect_interval.max(period),
            ..defaults
        };
        Ok(Settings {
            bind,
            advertise,
            seeds,
            names,
            core,
            swim,
            policy: self.policy.unwrap_or_default().to_core(),
            quorum_memory: self
                .quorum_memory
                .map_or(rateguard_core::node::DEFAULT_QUORUM_MEMORY, nanos),
            dry_run: self.dry_run,
            classes,
            max_classes,
            max_key_limits,
            most_denied,
            max_members,
            default_limit,
            auth,
            salt,
        })
    }
}

// The background task's ticker, made here rather than in the task: a
// runtime built without timers would otherwise only show in the task,
// which would die at once and leave a node that started "fine" and never
// runs a round. tokio offers no way to ask, so the attempt is the test.
fn ticker(settings: &Settings) -> Result<tokio::time::Interval, Error> {
    let tick = Duration::from_nanos(settings.swim.protocol_period / 4);
    let ticker =
        std::panic::catch_unwind(|| tokio::time::interval(tick)).map_err(|_| Error::NoTimer)?;
    Ok(ticker)
}

fn start<T: crate::Transport>(
    settings: Settings,
    transport: T,
    ticker: tokio::time::Interval,
) -> crate::Guard {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use rateguard_core::node::Node;
    use rateguard_proto::Address;

    let me = Address::from(settings.advertise);
    let local = crate::key::peer_id(me);
    // The seed mixes in wall-clock entropy, so a replayed reply from an
    // earlier run matches no probe of this one. The incarnation is the
    // seconds of that same clock: a restart is newer than any leave the
    // previous run sent.
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let entropy = since.as_nanos() as u64;
    let incarnation = u32::try_from(since.as_secs()).unwrap_or(u32::MAX - 1);
    let mut node = Node::new(
        settings.core,
        settings.swim,
        local,
        me,
        local.get() ^ entropy,
        incarnation,
    );
    node.set_partition_policy(settings.policy);
    node.set_quorum_memory(settings.quorum_memory);
    node.set_max_members(settings.max_members);
    node.set_key_salt_fp(crate::key::salt_fingerprint(settings.salt.as_ref()));
    let mut names = crate::driver::Names::new(local);
    for seed in settings.seeds {
        let address = Address::from(seed);
        let id = crate::key::peer_id(address);
        // One seed list for the whole fleet names the seeds themselves too.
        if id != local {
            node.add_seed(id, address);
            names.keep(id);
        }
    }
    // A name may have nobody behind it yet: the node waits to join all the
    // same, rather than take itself for a cluster of one meanwhile.
    if !settings.names.is_empty() {
        node.expect_peers(true);
    }

    let (leave, leaving) = tokio::sync::mpsc::channel(1);
    // Bounded: a flood of questions waits its turn, one tick's work at most
    // each, rather than grow without limit.
    let (queries, questions) = tokio::sync::mpsc::channel(64);
    let classes = crate::classes::Classes::new(
        settings.default_limit,
        settings.core.limit,
        settings.classes,
        settings.max_classes,
    );
    // A free slot carries the strictest quota of any class, until whoever
    // takes it gives it its own.
    let free_quota = node.new_key_quota_in(classes.snapshot().strictest());
    let shared = Arc::new(crate::guard::Shared {
        table: crate::table::KeyTable::new(settings.core.max_tracked_keys, free_quota),
        cluster_size: AtomicUsize::new(node.cluster_size()),
        epoch: tokio::time::Instant::now(),
        running: AtomicBool::new(true),
        leave,
        queries,
        most_denied: settings.most_denied,
        dry_run: AtomicBool::new(settings.dry_run),
        report: Default::default(),
        classes,
        key_limits: crate::key_limits::KeyLimits::new(settings.max_key_limits),
        fresh_factor: std::sync::atomic::AtomicU64::new(node.new_key_factor().to_bits()),
        free_quota: std::sync::atomic::AtomicU64::new(free_quota.pack()),
        auth: std::sync::RwLock::new(Arc::new(settings.auth)),
        salt: settings.salt,
        secrets_at: std::sync::atomic::AtomicU64::new(0),
        #[cfg(feature = "metrics")]
        metrics_label: settings.advertise.to_string(),
    });
    let transport = Arc::new(transport);
    if !settings.names.is_empty() {
        let (found, lookups) = tokio::sync::mpsc::channel(1);
        names.listen(lookups);
        tokio::spawn(crate::driver::resolve(
            transport.clone(),
            settings.names,
            Arc::downgrade(&shared),
            Duration::from_nanos(settings.swim.reconnect_interval),
            found,
        ));
    }
    let task = tokio::spawn(crate::driver::run(
        node,
        transport,
        names,
        Arc::downgrade(&shared),
        ticker,
        leaving,
        questions,
    ));
    tokio::spawn(crate::driver::watch(
        task,
        Arc::downgrade(&shared),
        settings.core,
    ));
    crate::Guard { shared }
}

enum Seed {
    Address(SocketAddr),
    Name(String, u16),
}

// An `ip:port`, or a `host:port` whose host is a DNS name: dot-separated
// labels of letters, digits, `-` and `_`, a trailing dot allowed, the last
// not all digits, as no top-level domain is: `10.0.0.256` is a mistyped
// address, not a name. An IPv6 address goes in brackets, `[::1]:7946`, as
// it does for `bind`.
fn seed(text: &str) -> Option<Seed> {
    if let Ok(address) = text.parse() {
        return Some(Seed::Address(address));
    }
    let (host, port) = text.rsplit_once(':')?;
    let port = port.parse().ok()?;
    let labels = host.strip_suffix('.').unwrap_or(host);
    let is_name = !labels.is_empty()
        && labels.split('.').all(|label| {
            !label.is_empty()
                && label
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        })
        && !labels
            .rsplit('.')
            .next()
            .is_some_and(|last| last.chars().all(|c| c.is_ascii_digit()));
    is_name.then(|| Seed::Name(host.to_owned(), port))
}

/// A builder's settings, checked.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub bind: SocketAddr,
    pub advertise: SocketAddr,
    pub seeds: Vec<SocketAddr>,
    /// Seeds given as `host:port`, resolved by the background task.
    pub names: Vec<(String, u16)>,
    pub core: Config,
    pub swim: SwimConfig,
    pub policy: partition::PartitionPolicy,
    pub quorum_memory: u64,
    pub dry_run: bool,
    /// The named classes, checked.
    pub classes: Vec<(String, crate::Limit, rateguard_core::limiter::Limit)>,
    pub max_classes: usize,
    pub max_key_limits: usize,
    /// How long the lists of the keys denied most are.
    pub most_denied: usize,
    /// The most members the node keeps.
    pub max_members: usize,
    /// The default limit as given, for reading back.
    pub default_limit: crate::Limit,
    /// How the gossip is signed and checked.
    pub auth: Auth,
    /// The salt of the key hashes, if any.
    pub salt: Option<KeySalt>,
}

/// Why a node could not start, or a class could not be set.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// No address to bind: [`Builder::bind`] was not called.
    MissingBind,
    /// `bind` or `advertise` is not an `ip:port`.
    BadAddress(String),
    /// No limit: [`Builder::limit`] was not called.
    MissingLimit,
    /// A limit of 0, which admits nothing.
    ZeroLimit,
    /// A protocol period too short to tick: under 4 ns.
    ZeroPeriod,
    /// Bound to an unspecified IP with no address to advertise.
    MissingAdvertise,
    /// The advertised address is an unspecified IP: nobody could reach it.
    UnspecifiedAdvertise,
    /// A seed is neither an `ip:port` nor a `host:port`.
    BadSeed(String),
    /// More hot keys than the 64 one datagram can report.
    TooManyHotKeys(usize),
    /// A burst over the 4,194,303 a quota holds.
    TooLargeBurst(u32),
    /// Fewer tracked keys than hot keys: a hot key is always tracked.
    TooFewTrackedKeys,
    /// More tracked keys than the 1,048,576 a node keeps.
    TooManyTrackedKeys(usize),
    /// Port 0 advertised, or bound to while advertising another port:
    /// nobody could reach the node.
    AdvertisePortZero,
    /// Not called from within a tokio runtime.
    NoRuntime,
    /// The tokio runtime was built without timers (`enable_time`).
    NoTimer,
    /// The tokio runtime was built without IO (`enable_io`).
    NoIo,
    /// The socket could not be bound.
    Bind(std::io::Error),
    /// A class named `""`: that is the default class, set with
    /// [`Builder::limit`] or [`Guard::set_limit`](crate::Guard::set_limit).
    EmptyClassName,
    /// More classes than [`Builder::max_classes`] allows, or a
    /// `max_classes` over 4096.
    TooManyClasses(usize),
    /// More key limits than the [`Builder::max_key_limits`] of this many.
    TooManyKeyLimits(usize),
    /// A [`Builder::max_key_limits`] over the 1,048,576 a node keeps.
    TooLargeMaxKeyLimits(usize),
    /// A [`Builder::most_denied`] over 1024.
    TooManyMostDenied(usize),
    /// A [`Builder::max_members`] of 0, or over 65,536.
    TooLargeMaxMembers(usize),
    /// The mode or the secrets of
    /// [`Builder::gossip_auth`] or
    /// [`Guard::set_gossip_auth`](crate::Guard::set_gossip_auth) refused.
    GossipAuth(AuthError),
    /// A [`Builder::key_salt`] of this many bytes, fewer than the 16 a
    /// salt takes.
    ShortSalt(usize),
    /// Gossip is unsigned, and [`Builder::insecure_gossip`] was not set.
    UnsignedGossip,
    /// A shadow for a class this node does not have: see
    /// [`Guard::set_shadow`](crate::Guard::set_shadow).
    UnknownClass(String),
    /// A [`Guard::check_n`](crate::Guard::check_n) cost of 0, which is not
    /// a request. Nothing was counted.
    ZeroCost,
    /// A [`Guard::check_n`](crate::Guard::check_n) cost above the most one
    /// call can take, the burst the key is held to. Nothing was counted:
    /// the call can never be admitted, so it is not a denial to retry.
    CostAboveBurst {
        /// The cost that was asked.
        cost: u32,
        /// The most one call can take.
        burst: u32,
    },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::MissingBind => write!(f, "no address to bind"),
            Error::BadAddress(text) => write!(f, "not an ip:port: {text}"),
            Error::MissingLimit => write!(f, "no limit"),
            Error::ZeroLimit => write!(f, "a limit of 0 admits nothing"),
            Error::ZeroPeriod => write!(f, "a protocol period too short to tick"),
            Error::MissingAdvertise => write!(
                f,
                "bound to an unspecified IP: set the address to advertise"
            ),
            Error::UnspecifiedAdvertise => write!(
                f,
                "the advertised address is an unspecified IP, nobody could reach it"
            ),
            Error::BadSeed(text) => write!(f, "a seed is not an ip:port or host:port: {text}"),
            Error::TooManyHotKeys(n) => write!(
                f,
                "{n} hot keys, between 1 and {} fit",
                rateguard_proto::MAX_DEMAND_KEYS
            ),
            Error::TooFewTrackedKeys => write!(f, "fewer tracked keys than hot keys"),
            Error::TooManyTrackedKeys(n) => {
                write!(f, "{n} tracked keys, at most {MAX_TRACKED_KEYS}")
            }
            Error::AdvertisePortZero => write!(
                f,
                "port 0 is only known once bound: nobody could reach the advertised address"
            ),
            Error::TooLargeBurst(burst) => {
                write!(f, "a burst of {burst}, at most {MAX_BURST} fit")
            }
            Error::NoRuntime => write!(f, "not within a tokio runtime"),
            Error::NoTimer => write!(f, "the tokio runtime has no timers enabled"),
            Error::NoIo => write!(f, "the tokio runtime has no IO enabled"),
            Error::Bind(error) => write!(f, "cannot bind: {error}"),
            Error::EmptyClassName => write!(f, "a class needs a name: \"\" is the default class"),
            Error::TooManyClasses(n) => write!(
                f,
                "more classes than {n}, or more than {} allowed",
                crate::classes::MAX_CLASSES
            ),
            Error::TooManyKeyLimits(n) => write!(f, "more than {n} key limits"),
            Error::TooLargeMaxKeyLimits(n) => write!(
                f,
                "max_key_limits of {n}, at most {}",
                crate::key_limits::MAX_KEY_LIMITS
            ),
            Error::TooManyMostDenied(n) => {
                write!(f, "{n} most denied keys, at most {MAX_MOST_DENIED}")
            }
            Error::TooLargeMaxMembers(n) => {
                write!(f, "max_members of {n}, between 1 and {MAX_MAX_MEMBERS}")
            }
            Error::GossipAuth(error) => fmt::Display::fmt(error, f),
            Error::ShortSalt(n) => write!(
                f,
                "a key salt of {n} bytes, at least {} are needed",
                KeySalt::MIN_LEN
            ),
            Error::UnknownClass(name) => write!(f, "no class named {name:?}"),
            Error::UnsignedGossip => write!(
                f,
                "gossip is not signed: pass a secret to gossip_auth, or insecure_gossip(true)"
            ),
            Error::ZeroCost => write!(f, "a cost of 0 is not a request"),
            Error::CostAboveBurst { cost, burst } => write!(
                f,
                "a cost of {cost} is above the burst of {burst}: one call cannot take more"
            ),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Bind(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_period_over_ten_minutes_spawns() {
        let guard = Builder::new()
            .bind("127.0.0.1:0")
            .limit(1000)
            .protocol_period(Duration::from_secs(601))
            .insecure_gossip(true)
            .spawn()
            .unwrap();
        guard.leave().await;
    }

    fn valid() -> Builder {
        Builder::new()
            .bind("10.0.0.1:7946")
            .limit(1000)
            .insecure_gossip(true)
    }

    fn secret() -> Secret {
        Secret::new([0xA1; 32]).unwrap()
    }

    #[test]
    fn a_key_salt_is_checked_and_kept() {
        assert!(valid().settings().unwrap().salt.is_none());
        assert!(valid().key_salt([1; 16]).settings().unwrap().salt.is_some());
        assert!(matches!(
            valid().key_salt([1; 15]).settings(),
            Err(Error::ShortSalt(15))
        ));
    }

    #[test]
    fn builder_and_settings_debug_show_no_salt() {
        // Bytes that read as text, so that a leak shows in every form.
        let builder = valid().key_salt(b"hunter2-hunter2-hunter2".to_vec());
        let settings = builder.settings().unwrap();
        let short = valid().key_salt(b"hunter2".to_vec());
        let error = short.settings().unwrap_err();
        let debug = format!(
            "{builder:?} {builder:#?} {settings:?} {settings:#?} {short:?} {error:?} {error}"
        );
        assert!(!debug.contains("hunter"), "{debug}");
        assert!(!debug.contains("68756e746572"), "{debug}");
        assert!(!debug.contains("104, 117"), "{debug}");
        assert!(!debug.contains("104,\n"), "{debug}");
    }

    // Two errors, not one: a table that is full, and a bound on it that no
    // node could hold.
    #[test]
    fn too_many_key_limits_and_too_large_a_bound_read_apart() {
        assert_eq!(
            Error::TooManyKeyLimits(2).to_string(),
            "more than 2 key limits"
        );
        assert_eq!(
            Error::TooLargeMaxKeyLimits(1 << 21).to_string(),
            "max_key_limits of 2097152, at most 1048576"
        );
        assert!(matches!(
            valid().max_key_limits((1 << 20) + 1).settings(),
            Err(Error::TooLargeMaxKeyLimits(n)) if n == (1 << 20) + 1
        ));
        assert!(valid().max_key_limits(1 << 20).settings().is_ok());
    }

    #[test]
    fn max_members_out_of_range_is_an_error() {
        assert_eq!(
            valid().settings().unwrap().max_members,
            rateguard_core::node::DEFAULT_MAX_MEMBERS
        );
        for n in [1, 64, 65_536] {
            assert_eq!(valid().max_members(n).settings().unwrap().max_members, n);
        }
        for n in [0, 65_537, usize::MAX] {
            assert!(
                matches!(
                    valid().max_members(n).settings(),
                    Err(Error::TooLargeMaxMembers(m)) if m == n
                ),
                "{n}"
            );
        }
        assert_eq!(
            Error::TooLargeMaxMembers(0).to_string(),
            "max_members of 0, between 1 and 65536"
        );
    }

    #[test]
    fn unsigned_gossip_does_not_start() {
        let error = Builder::new()
            .bind("10.0.0.1:7946")
            .limit(1000)
            .settings()
            .unwrap_err();
        assert!(matches!(error, Error::UnsignedGossip));
        assert!(error.to_string().contains("insecure_gossip"), "{error}");
    }

    #[test]
    fn gossip_is_unsigned_unless_asked() {
        assert_eq!(valid().settings().unwrap().auth.mode(), GossipAuth::Off);
        let s = valid()
            .gossip_auth(GossipAuth::Required, vec![secret()])
            .settings()
            .unwrap();
        assert_eq!(s.auth.mode(), GossipAuth::Required);
        // Off keeps no secret, and asks for none.
        let s = valid()
            .gossip_auth(GossipAuth::Off, vec![secret()])
            .settings()
            .unwrap();
        assert_eq!(s.auth.mode(), GossipAuth::Off);
    }

    #[test]
    fn defaults_follow_the_spec() {
        let s = valid().settings().unwrap();
        assert_eq!(
            s.advertise,
            "10.0.0.1:7946".parse().unwrap(),
            "the bind address"
        );
        assert_eq!(s.core.limit.burst, 50, "limit / 20");
        assert_eq!(s.core.hot_set_size, 64);
        assert_eq!(s.core.max_tracked_keys, 4096);
        assert_eq!((s.core.alpha, s.core.floor_factor), (0.5, 0.05));
        assert_eq!(s.swim.protocol_period, 200_000_000);
        assert_eq!(s.policy, partition::PartitionPolicy::HoldDown(10 * ONE_SEC));
    }

    #[test]
    fn a_huge_limit_gets_the_largest_burst_a_quota_holds() {
        let s = Builder::new()
            .bind("10.0.0.1:1")
            .limit(u32::MAX)
            .insecure_gossip(true)
            .settings()
            .unwrap();
        assert_eq!(s.core.limit.burst, rateguard_core::gcra::MAX_BURST);
    }

    #[test]
    fn durations_too_long_for_nanoseconds_are_held_at_the_longest() {
        let s = valid()
            .partition_policy(PartitionPolicy::HoldDown(Duration::MAX))
            .settings()
            .unwrap();
        assert_eq!(s.policy, partition::PartitionPolicy::HoldDown(u64::MAX));
    }

    #[test]
    fn the_quorum_memory_is_an_hour_unless_set() {
        let s = valid().settings().unwrap();
        assert_eq!(s.quorum_memory, 3600 * ONE_SEC);
        let s = valid()
            .quorum_memory(Duration::from_secs(90))
            .settings()
            .unwrap();
        assert_eq!(s.quorum_memory, 90 * ONE_SEC);
    }

    #[test]
    fn a_small_limit_still_gets_a_burst_of_one() {
        let s = Builder::new()
            .bind("10.0.0.1:1")
            .limit(7)
            .insecure_gossip(true)
            .settings()
            .unwrap();
        assert_eq!(s.core.limit.burst, 1);
    }

    #[test]
    fn a_shorter_period_scales_the_timeouts_that_must_outlast_it() {
        let s = valid()
            .protocol_period(Duration::from_millis(50))
            .settings()
            .unwrap();
        assert_eq!(s.swim.protocol_period, 50_000_000);
        assert_eq!(s.swim.ack_timeout, 25_000_000);
        let s = valid()
            .protocol_period(Duration::from_secs(3))
            .settings()
            .unwrap();
        assert!(s.swim.reconnect_interval >= s.swim.protocol_period);
        assert!(s.swim.suspicion_timeout >= s.swim.protocol_period);
    }

    #[test]
    fn seeds_are_addresses_or_names() {
        let s = valid()
            .seeds([
                "10.0.0.2:7946",
                "[fd00::2]:7946",
                "node-b:7946",
                "rateguard.prod.svc.cluster.local.:7946",
                "_gossip.example.com:1",
            ])
            .settings()
            .unwrap();
        assert_eq!(
            s.seeds,
            [
                "10.0.0.2:7946".parse().unwrap(),
                "[fd00::2]:7946".parse().unwrap()
            ]
        );
        let names: Vec<_> = s.names.iter().map(|(h, p)| (h.as_str(), *p)).collect();
        assert_eq!(
            names,
            [
                ("node-b", 7946),
                ("rateguard.prod.svc.cluster.local.", 7946),
                ("_gossip.example.com", 1),
            ]
        );
    }

    #[test]
    fn a_seed_that_is_no_address_nor_name_is_an_error() {
        for bad in [
            "node-b",
            "node-b:",
            "node-b:port",
            "node-b:65536",
            ":7946",
            "a..b:7946",
            ".:7946",
            "fd00::2:7946",
            "node b:7946",
            "http://node-b:7946",
            "10.0.0.256:7946",
            "10.0.0:7946",
            "7946:7946",
        ] {
            let error = valid().seeds([bad]).settings().unwrap_err();
            assert!(
                matches!(&error, Error::BadSeed(text) if text == bad),
                "{bad}: {error:?}"
            );
        }
    }

    #[test]
    fn every_bad_configuration_is_an_error() {
        use Error::*;
        type Case = (Builder, fn(&Error) -> bool);
        let cases: Vec<Case> = vec![
            (Builder::new().limit(1000), |e| matches!(e, MissingBind)),
            (Builder::new().bind("nowhere").limit(1000), |e| {
                matches!(e, BadAddress(_))
            }),
            (Builder::new().bind("10.0.0.1:1"), |e| {
                matches!(e, MissingLimit)
            }),
            (valid().limit(0), |e| matches!(e, ZeroLimit)),
            (valid().protocol_period(Duration::ZERO), |e| {
                matches!(e, ZeroPeriod)
            }),
            (valid().bind("0.0.0.0:7946"), |e| {
                matches!(e, MissingAdvertise)
            }),
            (
                valid().bind("0.0.0.0:7946").advertise("0.0.0.0:7946"),
                |e| matches!(e, UnspecifiedAdvertise),
            ),
            (valid().seeds(["node-a"]), |e| matches!(e, BadSeed(_))),
            (valid().hot_keys(65), |e| matches!(e, TooManyHotKeys(65))),
            (valid().tracked_keys(10), |e| matches!(e, TooFewTrackedKeys)),
            (valid().burst(u32::MAX), |e| matches!(e, TooLargeBurst(_))),
            (valid().advertise("10.0.0.1:0"), |e| {
                matches!(e, AdvertisePortZero)
            }),
            (
                Builder::new()
                    .bind("10.0.0.1:0")
                    .advertise("10.0.0.1:7946")
                    .limit(10),
                |e| matches!(e, AdvertisePortZero),
            ),
            (valid().tracked_keys(usize::MAX), |e| {
                matches!(e, TooManyTrackedKeys(_))
            }),
            (
                valid().gossip_auth(super::GossipAuth::Transitional, vec![]),
                |e| matches!(e, GossipAuth(AuthError::NoSecrets)),
            ),
            (
                valid().gossip_auth(super::GossipAuth::Required, vec![secret(); 3]),
                |e| matches!(e, GossipAuth(AuthError::TooManySecrets(3))),
            ),
        ];
        for (builder, expected) in cases {
            let error = builder.settings().unwrap_err();
            assert!(expected(&error), "{error:?}");
            assert!(!error.to_string().is_empty());
        }
    }
}
