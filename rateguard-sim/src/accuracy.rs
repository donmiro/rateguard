//! The accuracy report of spec §6.3: every named scenario on the settings
//! the runtime ships with, measured, as a markdown table for guide/how-it-works.md.
//!
//! Five nodes, R = 1000 a second on one key, the other settings at their
//! defaults: β = 0.05, 64 hot keys, 4096 tracked, a burst of R / 20 for the
//! fleet. Seeds are fixed, so the table is the same on every run.

use rateguard_core::gcra::{Decision, Nanos};
use rateguard_core::limiter::{Config, Limit};
use rateguard_core::partition::PartitionPolicy;

use crate::link::{Fate, Link, NetConfig, NodeIndex, PerfectLink, SeededLink};
use crate::sim::Sim;

const ONE_MS: Nanos = 1_000_000;
const ONE_SEC: Nanos = 1_000_000_000;
const NODES: usize = 5;
const KEY: u64 = 42;
const LIMIT: f64 = 1000.0;

/// rateguard's `Guard::builder().limit(1000)`, nothing else set.
pub fn defaults() -> Config {
    Config {
        limit: Limit {
            rate: 1000.0,
            burst: 50,
        },
        alpha: 0.5,
        floor_factor: 0.05,
        cooldown: 5 * ONE_SEC,
        hot_set_size: 64,
        max_tracked_keys: 4096,
        demand_time_constant: ONE_SEC,
    }
}

/// One row of the report.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// What happens.
    pub scenario: &'static str,
    /// What the design promises.
    pub expected: &'static str,
    /// Admitted a second over the steady window, as a share of R.
    pub admitted: f64,
    /// The busiest one-second window of the whole run, as a share of R.
    pub peak: f64,
    /// Whole seconds of the run that admitted more than 1.01 R: over R by
    /// more than the bursts' rounding.
    pub seconds_over: usize,
    /// From the scenario's event until every second stays within 5% of the
    /// steady rate; `None` if it never settles before the window ends.
    pub settled_after: Option<Nanos>,
}

struct Measure {
    event: Nanos,
    steady: (Nanos, Nanos),
    nodes: Vec<NodeIndex>,
}

// Admitted on KEY, per whole second of the run, on `nodes`.
fn per_second(s: &Sim<impl Link>, nodes: &[NodeIndex], until: Nanos) -> Vec<f64> {
    let mut seconds = vec![0.0; (until / ONE_SEC) as usize];
    for a in s.admissions() {
        if a.key == KEY
            && a.decision == Decision::Allow
            && nodes.contains(&a.node)
            && let Some(second) = seconds.get_mut((a.at / ONE_SEC) as usize)
        {
            *second += 1.0;
        }
    }
    seconds
}

fn row(scenario: &'static str, expected: &'static str, s: &Sim<impl Link>, m: Measure) -> Row {
    let (from, until) = m.steady;
    let seconds = per_second(s, &m.nodes, until);
    let steady = &seconds[(from / ONE_SEC) as usize..(until / ONE_SEC) as usize];
    let admitted = steady.iter().sum::<f64>() / steady.len() as f64;
    let peak = seconds.iter().copied().fold(0.0, f64::max);
    let seconds_over = seconds.iter().filter(|&&n| n > 1.01 * LIMIT).count();
    let first = (m.event / ONE_SEC) as usize;
    let last = (until / ONE_SEC) as usize;
    let within = |n: f64| (n - admitted).abs() <= 0.05 * admitted.max(1.0);
    let settled_after = (first..last)
        .find(|&k| seconds[k..last].iter().all(|&n| within(n)))
        .map(|k| (k as Nanos * ONE_SEC).saturating_sub(m.event));
    Row {
        scenario,
        expected,
        admitted: admitted / LIMIT,
        peak: peak / LIMIT,
        seconds_over,
        settled_after,
    }
}

const ALL: [NodeIndex; NODES] = [0, 1, 2, 3, 4];

fn whole(event: Nanos, from: Nanos, until: Nanos) -> Measure {
    Measure {
        event,
        steady: (from, until),
        nodes: ALL.to_vec(),
    }
}

fn streams(s: &mut Sim<impl Link>, rates: [u32; NODES], until: Nanos) {
    for (node, rate) in rates.into_iter().enumerate() {
        if rate > 0 {
            s.schedule_request_stream(node, KEY, rate, 0, until);
        }
    }
}

const SKEWED: [u32; NODES] = [1200, 150, 150, 150, 150];

fn steady(scenario: &'static str, rates: [u32; NODES], link: impl Link) -> Row {
    let run = 40 * ONE_SEC;
    let mut s = Sim::new(NODES, defaults(), link);
    s.remove_invariant("admission-window");
    streams(&mut s, rates, run);
    s.run_until(run);
    row(scenario, "R", &s, whole(0, 20 * ONE_SEC, run))
}

fn floors_unused() -> Row {
    let run = 40 * ONE_SEC;
    let mut s = Sim::new(NODES, defaults(), PerfectLink::new(ONE_MS));
    s.remove_invariant("admission-window");
    streams(&mut s, [1500, 0, 0, 0, 0], run);
    s.run_until(run);
    row(
        "Demand on 1 of 5 nodes",
        "≥ R × (1 − 4β/5) = 0.96 R",
        &s,
        whole(0, 20 * ONE_SEC, run),
    )
}

const CUT: Nanos = 10 * ONE_SEC;
const HEAL: Nanos = 50 * ONE_SEC;

struct Split;
impl Link for Split {
    fn fate(&mut self, from: NodeIndex, to: NodeIndex, now: Nanos, _len: usize) -> Fate {
        if (CUT..HEAL).contains(&now) && (from < 3) != (to < 3) {
            Fate::Lost
        } else {
            Fate::Delivered(now + ONE_MS)
        }
    }
}

fn split(scenario: &'static str, expected: &'static str, policy: PartitionPolicy) -> Row {
    let run = 60 * ONE_SEC;
    let mut s = Sim::new(NODES, defaults(), Split);
    s.remove_invariant("admission-window");
    s.set_partition_policy(policy);
    streams(&mut s, [400; NODES], run);
    s.run_until(run);
    row(scenario, expected, &s, whole(CUT, CUT + 30 * ONE_SEC, HEAL))
}

struct OneWay;
impl Link for OneWay {
    fn fate(&mut self, from: NodeIndex, to: NodeIndex, now: Nanos, _len: usize) -> Fate {
        if (from, to) == (0, 1) && now >= CUT {
            Fate::Lost
        } else {
            Fate::Delivered(now + ONE_MS)
        }
    }
}

fn one_way() -> Row {
    let run = 50 * ONE_SEC;
    let mut s = Sim::new(NODES, defaults(), OneWay);
    s.remove_invariant("admission-window");
    streams(&mut s, SKEWED, run);
    s.run_until(run);
    row(
        "One-way link, 0 → 1 lost",
        "R",
        &s,
        whole(CUT, 30 * ONE_SEC, run),
    )
}

// The four nodes that keep running; node 4 pauses.
fn gc_pause() -> Row {
    let run = 50 * ONE_SEC;
    let mut s = Sim::new(NODES, defaults(), PerfectLink::new(ONE_MS));
    s.remove_invariant("admission-window");
    streams(&mut s, [400; NODES], run);
    s.pause(4, 25 * ONE_SEC, 30 * ONE_SEC);
    s.run_until(run);
    row(
        "GC pause, 5 s on node 4 (the other four)",
        "their shares unchanged",
        &s,
        Measure {
            event: 25 * ONE_SEC,
            steady: (40 * ONE_SEC, run),
            nodes: vec![0, 1, 2, 3],
        },
    )
}

// Settling counts from the last restart, the steady window after it.
fn rolling_restart() -> Row {
    let run = 80 * ONE_SEC;
    let mut s = Sim::with_seeds(NODES, defaults(), PerfectLink::new(ONE_MS), &[0, 1]);
    s.remove_invariant("admission-window");
    streams(&mut s, [400; NODES], run);
    for node in 0..NODES {
        let down = (15 + 8 * node as u64) * ONE_SEC;
        s.schedule_restart(node, down, down + ONE_SEC);
    }
    s.run_until(run);
    row(
        "Rolling restart, one node every 8 s",
        "≤ R, no second without service",
        &s,
        whole(48 * ONE_SEC, 60 * ONE_SEC, run),
    )
}

// Node 4 stops for good at 20 s; the other four, 1600 a second between
// them, take up its share. A crash costs them the suspicion timeout and the
// hold first, a leave nothing.
fn stop(scenario: &'static str, expected: &'static str, leave: bool) -> Row {
    let stop = 20 * ONE_SEC;
    let run = 60 * ONE_SEC;
    let mut s = Sim::with_seeds(NODES, defaults(), PerfectLink::new(ONE_MS), &[0, 1]);
    s.remove_invariant("admission-window");
    streams(&mut s, [400; NODES], run);
    if leave {
        s.schedule_leave(4, stop);
    } else {
        s.schedule_restart(4, stop, Nanos::MAX / 2);
    }
    s.run_until(run);
    row(
        scenario,
        expected,
        &s,
        Measure {
            event: stop,
            steady: (45 * ONE_SEC, run),
            nodes: vec![0, 1, 2, 3],
        },
    )
}

fn jump() -> Row {
    let jump = 20 * ONE_SEC;
    let run = 50 * ONE_SEC;
    let mut s = Sim::new(NODES, defaults(), PerfectLink::new(ONE_MS));
    s.remove_invariant("admission-window");
    for node in 0..NODES {
        s.schedule_request_stream(node, KEY, 10, 0, jump);
        s.schedule_request_stream(node, KEY, 1000, jump, run);
    }
    s.run_until(run);
    row(
        "Traffic jumps 100×, cold to hot",
        "R",
        &s,
        whole(jump, jump + 15 * ONE_SEC, run),
    )
}

fn late_joiner() -> Row {
    struct Late;
    impl Link for Late {
        fn fate(&mut self, from: NodeIndex, to: NodeIndex, now: Nanos, _len: usize) -> Fate {
            if now < 10 * ONE_SEC && (from == 4 || to == 4) {
                Fate::Lost
            } else {
                Fate::Delivered(now + ONE_MS)
            }
        }
    }
    let run = 40 * ONE_SEC;
    let mut s = Sim::with_seeds(NODES, defaults(), Late, &[0, 1, 2, 3]);
    s.remove_invariant("admission-window");
    streams(&mut s, [400; NODES], run);
    s.run_until(run);
    row(
        "A node joins 10 s late",
        "R",
        &s,
        whole(10 * ONE_SEC, 25 * ONE_SEC, run),
    )
}

// The key's limit changes from `from` to `to` while the cluster runs: the
// news reaches the nodes one a second, as a rolling config change would.
fn limit_change(scenario: &'static str, expected: &'static str, from: u32, to: u32) -> Row {
    let change = 20 * ONE_SEC;
    let run = 50 * ONE_SEC;
    let limit = |per_second: u32| Limit {
        rate: per_second as f64,
        burst: per_second / 20,
    };
    let mut s = Sim::new(NODES, defaults(), PerfectLink::new(ONE_MS));
    s.remove_invariant("admission-window");
    s.set_key_limit(KEY, limit(from));
    for node in 0..NODES {
        s.schedule_key_limit(change + node as Nanos * ONE_SEC, node, KEY, limit(to));
    }
    streams(&mut s, SKEWED.map(|rate| rate * 2), run);
    s.run_until(run);
    row(
        scenario,
        expected,
        &s,
        whole(change, change + 15 * ONE_SEC, run),
    )
}

/// The shadow line of the report: a shadow at R/5 next to a limit of R,
/// against the same run with R/5 enforced.
#[derive(Debug, Clone, PartialEq)]
pub struct ShadowLine {
    /// Requests the shadow would have denied, a second over the steady
    /// window.
    pub shadow_denied: f64,
    /// Requests denied with the shadow's limit enforced, a second over the
    /// same window.
    pub denied: f64,
}

/// Demand `rates` on R = 1000 with a shadow at R/5, and the same with R/5
/// enforced. Where the key is hot under either limit on every node, the
/// shadow's share is the enforced one, scaled; on a node where it is cold
/// under R and hot under R/5 the shadow keeps the cold share of R/5, where
/// enforcing R/5 would give its share by demand, and so denies more.
pub fn shadow(rates: [u32; NODES]) -> ShadowLine {
    let run = 40 * ONE_SEC;
    let (from, until) = (20 * ONE_SEC, run);
    let fifth = Limit {
        rate: LIMIT / 5.0,
        burst: (LIMIT / 5.0 / 20.0) as u32,
    };
    let in_window = |a: &&crate::sim::Admission| a.key == KEY && (from..until).contains(&a.at);
    let secs = ((until - from) / ONE_SEC) as f64;

    let mut shadowed = Sim::new(NODES, defaults(), PerfectLink::new(ONE_MS));
    shadowed.remove_invariant("admission-window");
    shadowed.set_shadow(KEY, Some(fifth));
    streams(&mut shadowed, rates, run);
    shadowed.run_until(run);
    let shadow_denied = shadowed.shadow_denials().iter().filter(in_window).count();

    let mut enforced = Sim::new(NODES, defaults(), PerfectLink::new(ONE_MS));
    enforced.remove_invariant("admission-window");
    enforced.set_key_limit(KEY, fifth);
    streams(&mut enforced, rates, run);
    enforced.run_until(run);
    let denied = enforced
        .admissions()
        .iter()
        .filter(in_window)
        .filter(|a| a.decision != Decision::Allow)
        .count();

    ShadowLine {
        shadow_denied: shadow_denied as f64 / secs,
        denied: denied as f64 / secs,
    }
}

/// Every scenario, measured.
pub fn rows() -> Vec<Row> {
    let lossy = NetConfig {
        loss: 0.3,
        ..NetConfig::perfect(ONE_MS)
    };
    let messy = NetConfig {
        duplicate: 0.2,
        reorder: 0.5,
        reorder_window: 6 * 200 * ONE_MS,
        ..NetConfig::perfect(ONE_MS)
    };
    vec![
        steady(
            "Even demand, 5 × 400",
            [400; NODES],
            PerfectLink::new(ONE_MS),
        ),
        steady(
            "Skewed demand, 1200 + 4 × 150",
            SKEWED,
            PerfectLink::new(ONE_MS),
        ),
        floors_unused(),
        steady(
            "Skewed, 30% packet loss",
            SKEWED,
            SeededLink::new(8371, lossy),
        ),
        steady(
            "Skewed, 20% duplicated, half delayed up to 6 periods",
            SKEWED,
            SeededLink::new(8371, messy),
        ),
        split(
            "3/2 split, Optimistic",
            "up to k × R = 2 R",
            PartitionPolicy::Optimistic,
        ),
        split(
            "3/2 split, HoldDown(10 s)",
            "≈ R for 10 s, then up to 2 R",
            PartitionPolicy::HoldDown(10 * ONE_SEC),
        ),
        split(
            "3/2 split, HoldDown(60 s), longer than the split",
            "≈ R",
            PartitionPolicy::HoldDown(60 * ONE_SEC),
        ),
        split(
            "3/2 split, Quorum",
            "R + the minority's floors = 1.02 R",
            PartitionPolicy::Quorum,
        ),
        one_way(),
        gc_pause(),
        rolling_restart(),
        stop(
            "Node 4 crashes for good (the other four)",
            "R once the suspicion and the hold are over",
            false,
        ),
        stop("Node 4 leaves for good (the other four)", "R at once", true),
        jump(),
        late_joiner(),
        limit_change(
            "Limit lowered to R/2, one node a second",
            "≤ R in passing, R/2 after",
            1000,
            500,
        ),
        limit_change(
            "Limit raised from R/2 to R, one node a second",
            "≤ R, then R",
            500,
            1000,
        ),
    ]
}

/// Demand between R/5 and R, hot under R on node 0: 300 there, 50 on each
/// other. R admits all of it. Node 0 is over the cold share α × R / 5 =
/// 100, and the key turns hot on every node through the gossip, so the
/// shadow's share is the enforced one, scaled.
pub const BETWEEN_HOT: [u32; NODES] = [300, 50, 50, 50, 50];

/// Demand between R/5 and R, cold under R everywhere: 60 on each node,
/// under the cold share of R, 100, and over that of R/5, 20. The shadow
/// keeps the cold share of R/5 where enforcing it gives shares by demand:
/// it denies more, the strict side it errs on.
pub const BETWEEN_COLD: [u32; NODES] = [60; NODES];

/// The whole report as the guide holds it: the table of every scenario,
/// the shadow lines, then the table of limits per minute.
pub fn report() -> String {
    format!(
        "{}\n{}{}{}\n{}{}",
        markdown(&rows()),
        shadow_markdown("skewed demand over both, 1200 + 4 × 150", &shadow(SKEWED)),
        shadow_markdown(
            "demand between the two, hot on one node, 300 + 4 × 50",
            &shadow(BETWEEN_HOT)
        ),
        shadow_markdown(
            "demand between the two, cold under R everywhere, 5 × 60",
            &shadow(BETWEEN_COLD)
        ),
        per_minute_markdown(&[per_minute(10), per_minute(40)]),
        scale_markdown(&[scale(20), scale(40), scale(50)]),
    )
}

/// Skewed demand on `nodes` nodes: 1200 a second on node 0, 150 on each
/// other, R = 1000. The settle time is from the start of the run.
pub fn scale(nodes: usize) -> Row {
    let run = 40 * ONE_SEC;
    let mut s = Sim::new(nodes, defaults(), PerfectLink::new(ONE_MS));
    s.remove_invariant("admission-window");
    s.schedule_request_stream(0, KEY, 1200, 0, run);
    for node in 1..nodes {
        s.schedule_request_stream(node, KEY, 150, 0, run);
    }
    s.run_until(run);
    let all: Vec<NodeIndex> = (0..nodes).collect();
    row(
        match nodes {
            20 => "Skewed demand, 20 nodes",
            40 => "Skewed demand, 40 nodes",
            _ => "Skewed demand, 50 nodes",
        },
        "R",
        &s,
        Measure {
            event: 0,
            steady: (20 * ONE_SEC, run),
            nodes: all,
        },
    )
}

/// The scale rows as the guide's table.
pub fn scale_markdown(rows: &[Row]) -> String {
    let mut out = String::from(
        "\n| Scale, skewed R = 1000 a second | Design bound | Admitted, steady | Peak second | Seconds over 1.01 R | Settles in |\n\
         |---|---|---|---|---|---|\n",
    );
    for r in rows {
        let settled = match r.settled_after {
            Some(t) => format!("{} s", t / ONE_SEC),
            None => "—".to_string(),
        };
        out.push_str(&format!(
            "| {} | {} | {:.2} R | {:.2} R | {} | {} |\n",
            r.scenario, r.expected, r.admitted, r.peak, r.seconds_over, settled
        ));
    }
    out
}

/// A shadow line as the guide's.
pub fn shadow_markdown(demand: &str, line: &ShadowLine) -> String {
    // Rounded to a tenth of a percent first, and `+ 0.0` turns a -0.0 into
    // 0.0.
    let off = ((line.shadow_denied / line.denied - 1.0) * 1000.0).round() / 10.0 + 0.0;
    format!(
        "- Shadow at R/5 on R, {demand}: shadow denials vs. enforced, \
         {:.1} vs. {:.1} a second ({off:+.1}%).\n",
        line.shadow_denied, line.denied
    )
}

/// A limit of 600 a minute, its burst 30, on `nodes` nodes.
#[derive(Debug, Clone, PartialEq)]
pub struct PerMinute {
    /// How many nodes.
    pub nodes: usize,
    /// Admitted a minute over the steady window, as a share of R.
    pub admitted: f64,
    /// The busiest minute of the whole run, as a share of R.
    pub peak: f64,
    /// Whole minutes of the run that admitted more than 1.01 R.
    pub minutes_over: usize,
}

/// 600 a minute, `Limit::per_minute(600)`, on `nodes` nodes for eight
/// minutes, skewed: 15 a second on node 0 and 1 on each other, 27 a
/// second on ten nodes and 54 on forty, against a limit of 10. The steady
/// window is the last five minutes.
pub fn per_minute(nodes: usize) -> PerMinute {
    const ONE_MIN: Nanos = 60 * ONE_SEC;
    const R: f64 = 600.0;
    let run = 8 * ONE_MIN;
    let config = Config {
        limit: Limit {
            rate: R / 60.0,
            burst: 30,
        },
        ..defaults()
    };
    let mut s = Sim::new(nodes, config, PerfectLink::new(ONE_MS));
    s.remove_invariant("admission-window");
    for node in 0..nodes {
        s.schedule_request_stream(node, KEY, if node == 0 { 15 } else { 1 }, 0, run);
    }
    s.run_until(run);
    let mut minutes = vec![0.0; (run / ONE_MIN) as usize];
    for a in s.admissions() {
        if a.key == KEY
            && a.decision == Decision::Allow
            && let Some(minute) = minutes.get_mut((a.at / ONE_MIN) as usize)
        {
            *minute += 1.0;
        }
    }
    let steady = &minutes[3..];
    PerMinute {
        nodes,
        admitted: steady.iter().sum::<f64>() / steady.len() as f64 / R,
        peak: minutes.iter().copied().fold(0.0, f64::max) / R,
        minutes_over: minutes.iter().filter(|&&n| n > 1.01 * R).count(),
    }
}

/// The limits per minute as the guide's table.
pub fn per_minute_markdown(lines: &[PerMinute]) -> String {
    let mut out = String::from(
        "| R = 600 a minute, skewed | Bound, R + burst + 2·(N − 1) | Admitted, steady | Peak minute | Minutes over 1.01 R |\n\
         |---|---|---|---|---|\n",
    );
    for l in lines {
        // Each other node keeps 2 of slack, on top of the fleet burst the
        // busiest node holds. See `burst_share`.
        let bound = 1.0 + (30.0 + 2.0 * (l.nodes as f64 - 1.0)) / 600.0;
        out.push_str(&format!(
            "| {} nodes | {bound:.2} R | {:.2} R | {:.2} R | {} |\n",
            l.nodes, l.admitted, l.peak, l.minutes_over
        ));
    }
    out
}

/// The rows as the guide's table.
pub fn markdown(rows: &[Row]) -> String {
    let mut out = String::from(
        "| Scenario | Design bound | Admitted, steady | Peak second | Seconds over 1.01 R | Settles in |\n\
         |---|---|---|---|---|---|\n",
    );
    for r in rows {
        let settled = match r.settled_after {
            Some(t) => format!("{} s", t / ONE_SEC),
            None => "—".to_string(),
        };
        out.push_str(&format!(
            "| {} | {} | {:.2} R | {:.2} R | {} | {} |\n",
            r.scenario, r.expected, r.admitted, r.peak, r.seconds_over, settled
        ));
    }
    out
}
