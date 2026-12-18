//! Demand averaging off the wire format: flow updating against push-sum,
//! on virtual rounds rather than on SWIM. The protocol still ships every
//! peer's demand directly; this is the measurement the replacement has to
//! beat before it may change a datagram.

use rateguard_core::aggregate::{Flows, PushSum};
use rateguard_core::rng::Rng;

const N: usize = 32;

fn values() -> Vec<f64> {
    (0..N).map(|i| (i * 3) as f64).collect()
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// Random pairing for one round. A node is in at most one pair, so each
/// exchange sees the state from the start of the round.
fn pairs(rng: &mut Rng) -> Vec<(usize, usize)> {
    let mut order: Vec<usize> = (0..N).collect();
    for i in 0..N {
        let j = i + rng.up_to((N - 1 - i) as u64) as usize;
        order.swap(i, j);
    }
    order
        .chunks(2)
        .filter(|c| c.len() == 2)
        .map(|c| (c[0], c[1]))
        .collect()
}

#[test]
fn flow_updating_reaches_the_average_and_keeps_the_mass() {
    let values = values();
    let want = mean(&values);
    let mut nodes: Vec<Flows> = values.iter().copied().map(Flows::new).collect();
    let mut rng = Rng::new(11);
    for _ in 0..800 {
        for (i, j) in pairs(&mut rng) {
            let (left, right) = {
                let a = &nodes[i];
                let b = &nodes[j];
                let mut a2 = a.clone();
                let mut b2 = b.clone();
                a2.exchange(j as u64, b.flow_toward(i as u64), b.estimate());
                b2.exchange(i as u64, a.flow_toward(j as u64), a.estimate());
                (a2, b2)
            };
            nodes[i] = left;
            nodes[j] = right;
        }
        let sum: f64 = nodes.iter().map(Flows::estimate).sum();
        assert!(
            (sum - want * N as f64).abs() < 1e-6,
            "mass drifted to {sum}"
        );
    }
    for node in &nodes {
        assert!(
            (node.estimate() - want).abs() < want * 0.01,
            "{} against {want}",
            node.estimate()
        );
    }
}

#[test]
fn flow_updating_still_meets_when_thirty_percent_of_pairs_are_lost() {
    let values = values();
    let want = mean(&values);
    let mut nodes: Vec<Flows> = values.iter().copied().map(Flows::new).collect();
    let mut rng = Rng::new(19);
    for _ in 0..2000 {
        for (i, j) in pairs(&mut rng) {
            if rng.unit() < 0.3 {
                continue;
            }
            let (left, right) = {
                let a = &nodes[i];
                let b = &nodes[j];
                let mut a2 = a.clone();
                let mut b2 = b.clone();
                a2.exchange(j as u64, b.flow_toward(i as u64), b.estimate());
                b2.exchange(i as u64, a.flow_toward(j as u64), a.estimate());
                (a2, b2)
            };
            nodes[i] = left;
            nodes[j] = right;
        }
    }
    let sum: f64 = nodes.iter().map(Flows::estimate).sum();
    assert!((sum - want * N as f64).abs() < 1e-4, "mass {sum}");
    for node in &nodes {
        assert!(
            (node.estimate() - want).abs() < want * 0.02,
            "{} against {want}",
            node.estimate()
        );
    }
}

#[test]
fn push_sum_meets_without_loss_and_a_dropped_half_is_gone() {
    let values = values();
    let want = mean(&values);
    let mut nodes: Vec<PushSum> = values.iter().copied().map(PushSum::new).collect();
    let mut rng = Rng::new(3);
    for _ in 0..400 {
        let mut outbound = vec![(0.0, 0.0); N];
        let mut target = vec![0; N];
        for i in 0..N {
            let j = {
                let pick = rng.up_to((N - 2) as u64) as usize;
                if pick >= i { pick + 1 } else { pick }
            };
            target[i] = j;
            outbound[i] = nodes[i].split();
        }
        for i in 0..N {
            let (sum, weight) = outbound[i];
            nodes[target[i]].receive(sum, weight);
        }
    }
    for node in &nodes {
        assert!(
            (node.estimate() - want).abs() < want * 0.01,
            "{} against {want}",
            node.estimate()
        );
    }

    // One half leaves and is not received: that mass is not in the fleet.
    let before: f64 = nodes.iter().map(|n| n.estimate() * n.weight()).sum();
    let lost = nodes[0].split();
    let after: f64 = nodes.iter().map(|n| n.estimate() * n.weight()).sum();
    assert!(
        (before - after - lost.0).abs() < 1e-6,
        "dropped {} of the mass",
        lost.0
    );
}
