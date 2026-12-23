//! Averaging a key's demand across the fleet without shipping every peer's
//! report.
//!
//! Today each node learns `Σd` by hearing every peer directly, which takes
//! on the order of `N` rounds. These two averages estimate the same sum from
//! a constant amount of state per neighbour, so a later wire format can carry
//! them instead of the full report. Nothing here is on the wire yet.
//!
//! [`PushSum`] (Kempe, Dobra, Gehrke, 2003) halves its mass and
//! hands half to a neighbour. With no loss the estimates meet at the average.
//! A lost message destroys the mass it carried, and the average stays wrong.
//!
//! [`Flows`] (flow updating: Jesus, Baquero, Almeida) keeps a flow
//! toward each neighbour. An exchange makes the two flows antisymmetric and
//! then moves half the difference of the estimates across that flow. Mass is
//! conserved when both sides apply the same exchange, and a later successful
//! exchange repairs a one-sided one. A lost pair leaves both sides as they
//! were.
//!
//! [`FlowTable`] keeps one [`Flows`] per hot key: what a node ships on the
//! wire and what it reads back as `estimate × N`.

use std::collections::{BTreeMap, HashMap, HashSet};

/// Push-sum state for one node: a mass and a weight. The estimate is
/// `sum / weight`. The fleet's total demand is the estimate times `N` when
/// every node's weight still adds up to `N`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PushSum {
    sum: f64,
    weight: f64,
}

impl PushSum {
    /// A node whose whole mass is its own `value`, weight 1.
    pub fn new(value: f64) -> Self {
        Self {
            sum: value,
            weight: 1.0,
        }
    }

    /// The weight still held here. It starts at 1; a split that nobody
    /// receives takes half of it away for good.
    pub fn weight(&self) -> f64 {
        self.weight
    }

    /// `sum / weight`, or 0 when a lost message took the last weight.
    pub fn estimate(&self) -> f64 {
        if self.weight == 0.0 {
            0.0
        } else {
            self.sum / self.weight
        }
    }

    /// Keep half, and return the half to hand to a neighbour. The two halves
    /// together are what this node held.
    pub fn split(&mut self) -> (f64, f64) {
        self.sum *= 0.5;
        self.weight *= 0.5;
        (self.sum, self.weight)
    }

    /// Add a half, or any share, received from a neighbour.
    pub fn receive(&mut self, sum: f64, weight: f64) {
        self.sum += sum;
        self.weight += weight;
    }
}

/// Flow-updating state for one node. The estimate is its value minus the
/// flows it has toward its neighbours. Across the fleet the flows cancel
/// when every pair agrees, so the estimates add up to the values.
#[derive(Debug, Clone, PartialEq)]
pub struct Flows {
    value: f64,
    toward: BTreeMap<u64, f64>,
}

impl Flows {
    /// A node whose demand is `value` and that has sent nothing yet.
    pub fn new(value: f64) -> Self {
        Self {
            value,
            toward: BTreeMap::new(),
        }
    }

    /// Replace the local demand. The flows stay: they are the mass already
    /// shared with neighbours, and the new value shows up in the estimate
    /// at once.
    pub fn set_value(&mut self, value: f64) {
        self.value = value;
    }

    /// This node's estimate of the average demand, not of the sum. Multiply
    /// by `N` for the total the share formula wants.
    pub fn estimate(&self) -> f64 {
        self.value - self.toward.values().sum::<f64>()
    }

    /// The flow this node currently holds toward `peer`.
    pub fn flow_toward(&self, peer: u64) -> f64 {
        self.toward.get(&peer).copied().unwrap_or(0.0)
    }

    /// One exchange, from the state both sides had before either applied it.
    ///
    /// `their_flow` is the flow they held toward this node. `their_estimate`
    /// is their estimate. Both sides of a pair call this with each other's
    /// pre-exchange numbers.
    pub fn exchange(&mut self, peer: u64, their_flow: f64, their_estimate: f64) {
        let ours = self.flow_toward(peer);
        // Their flow toward us and ours toward them should be opposites.
        // Averaging the two views drops a message that only one side saw.
        let agreed = (ours - their_flow) / 2.0;
        self.toward.insert(peer, agreed);
        let diff = (self.estimate() - their_estimate) / 2.0;
        *self.toward.get_mut(&peer).unwrap() += diff;
    }

    /// Drop every flow toward `peer`. The mass that sat in those flows
    /// returns to this node's estimate.
    pub fn drop_peer(&mut self, peer: u64) {
        self.toward.remove(&peer);
    }
}

/// Flow-updating state for every hot key this node coordinates.
#[derive(Debug, Clone, Default)]
pub struct FlowTable {
    keys: HashMap<u64, Flows>,
    /// Successful pairwise exchanges so far.
    exchanges: u64,
}

impl FlowTable {
    /// An empty table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Successful exchanges so far.
    pub fn exchanges(&self) -> u64 {
        self.exchanges
    }

    /// How many keys the table holds.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// The keys the table currently holds.
    pub fn keys(&self) -> impl Iterator<Item = u64> + '_ {
        self.keys.keys().copied()
    }

    /// Whether no key is held.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// This node's estimate of the average demand for `key`, or 0.
    pub fn estimate(&self, key: u64) -> f64 {
        self.keys.get(&key).map(Flows::estimate).unwrap_or(0.0)
    }

    /// The flow toward `peer` for `key`, or 0.
    pub fn flow_toward(&self, key: u64, peer: u64) -> f64 {
        self.keys
            .get(&key)
            .map(|flows| flows.flow_toward(peer))
            .unwrap_or(0.0)
    }

    /// Set this node's own demand for `key`. A key seen for the first time
    /// starts with no flows.
    pub fn set_local(&mut self, key: u64, demand: f64) {
        self.keys
            .entry(key)
            .and_modify(|flows| flows.set_value(demand))
            .or_insert_with(|| Flows::new(demand));
    }

    /// Drop keys that are no longer hot here.
    pub fn retain_keys(&mut self, hot: &HashSet<u64>) {
        self.keys.retain(|key, _| hot.contains(key));
    }

    /// Apply one pairwise exchange for `key` with `peer`.
    pub fn exchange(&mut self, key: u64, peer: u64, their_flow: f64, their_estimate: f64) {
        let flows = self.keys.entry(key).or_insert_with(|| Flows::new(0.0));
        flows.exchange(peer, their_flow, their_estimate);
        self.exchanges = self.exchanges.saturating_add(1);
    }

    /// Forget every flow toward `peer`.
    pub fn drop_peer(&mut self, peer: u64) {
        for flows in self.keys.values_mut() {
            flows.drop_peer(peer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(a: &Flows, b: &Flows, a_id: u64, b_id: u64) -> (Flows, Flows) {
        let mut a2 = a.clone();
        let mut b2 = b.clone();
        a2.exchange(b_id, b.flow_toward(a_id), b.estimate());
        b2.exchange(a_id, a.flow_toward(b_id), a.estimate());
        (a2, b2)
    }

    #[test]
    fn an_exchange_conserves_the_sum_of_the_estimates() {
        let a = Flows::new(10.0);
        let b = Flows::new(0.0);
        let (a, b) = pair(&a, &b, 0, 1);
        let sum = a.estimate() + b.estimate();
        assert!((sum - 10.0).abs() < 1e-9, "{sum}");
        // Two nodes equalise in one exchange: half the gap moves each way.
        assert!((a.estimate() - 5.0).abs() < 1e-9, "{}", a.estimate());
        assert!((b.estimate() - 5.0).abs() < 1e-9, "{}", b.estimate());
    }

    #[test]
    fn repeated_exchanges_meet_at_the_average() {
        let mut a = Flows::new(10.0);
        let mut b = Flows::new(2.0);
        for _ in 0..24 {
            (a, b) = pair(&a, &b, 0, 1);
        }
        assert!((a.estimate() - 6.0).abs() < 1e-6, "{}", a.estimate());
        assert!((b.estimate() - 6.0).abs() < 1e-6, "{}", b.estimate());
        assert!((a.estimate() + b.estimate() - 12.0).abs() < 1e-6);
    }

    #[test]
    fn a_new_value_is_conserved_too() {
        let mut a = Flows::new(10.0);
        let mut b = Flows::new(0.0);
        (a, b) = pair(&a, &b, 0, 1);
        a.set_value(0.0);
        let sum = a.estimate() + b.estimate();
        assert!((sum - 0.0).abs() < 1e-9, "{sum}");
    }

    #[test]
    fn push_sum_meets_at_the_average_when_nothing_is_lost() {
        let mut a = PushSum::new(10.0);
        let mut b = PushSum::new(2.0);
        for _ in 0..32 {
            let (a_sum, a_weight) = a.split();
            let (b_sum, b_weight) = b.split();
            a.receive(b_sum, b_weight);
            b.receive(a_sum, a_weight);
        }
        assert!((a.estimate() - 6.0).abs() < 1e-6, "{}", a.estimate());
        assert!((b.estimate() - 6.0).abs() < 1e-6, "{}", b.estimate());
    }

    #[test]
    fn a_lost_push_sum_message_drops_mass_and_a_lost_flow_pair_does_not() {
        let mut push = PushSum::new(10.0);
        let _lost = push.split();
        // The half that left was never received. The estimate is still 10,
        // but the weight is half, and a fleet that multiplies by N over-counts.
        assert!((push.estimate() - 10.0).abs() < 1e-9);
        assert!((push.weight() - 0.5).abs() < 1e-9);

        let a = Flows::new(10.0);
        let b = Flows::new(0.0);
        // A pair that is not delivered leaves both estimates where they were.
        assert!((a.estimate() + b.estimate() - 10.0).abs() < 1e-9);
        let (a, b) = pair(&a, &b, 0, 1);
        assert!((a.estimate() + b.estimate() - 10.0).abs() < 1e-9);
    }
}
