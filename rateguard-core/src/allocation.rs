//! The allocation layer's arithmetic: one node's share of one hot key's
//! limit, from what it knows of the demand across the cluster.
//!
//! A share is the floor `R·β/N` plus a slice of the rest proportional to
//! the node's part of the demand:
//!
//! ```text
//! share = R·β/N + R·(1 − β)·own / (own + others)
//! ```
//!
//! The floor is carved out of `R` rather than added on top, so with one
//! consistent view the shares of all N nodes add up to exactly `R`, and yet
//! a node with no demand yet can admit its first requests (spec §4.3). A
//! node still learning its peers' demand is held to the floor elsewhere,
//! by the node (see [`node`](crate::node)).

/// What a node knows when it sizes its share of one hot key.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct View {
    /// R, the cluster-wide limit for the key, in requests per second.
    pub limit: f64,
    /// N, this node included.
    pub cluster_size: usize,
    /// β, in [0, 1]: the part of the limit split evenly as a floor.
    pub floor_factor: f64,
    /// This node's demand for the key, in attempts per second.
    pub own: f64,
    /// The sum of the demand its peers reported for the key.
    pub others: f64,
}

/// The node's share of the key's limit, in requests per second.
pub fn share(view: View) -> f64 {
    let n = view.cluster_size as f64;
    let even = view.limit / n;
    let total = view.own + view.others;
    if total > 0.0 {
        view.limit * view.floor_factor / n
            + view.limit * (1.0 - view.floor_factor) * (view.own / total)
    } else {
        even
    }
}

/// How many requests one node may admit back to back.
///
/// `burst` is the fleet's. A node holding `share` of a limit of `limit`
/// requests a second gets that same fraction, rounded to the nearest whole
/// request, halves upward, and at least 1 so a single request still passes.
/// Any share above zero keeps at least 2 when the fleet burst allows it:
/// one interval of slack. Without that slack a share slower than one a
/// second falls short of its rate, because a request that misses the
/// emission instant waits out a whole extra arrival. A share of zero still
/// admits one. A share of the whole limit keeps the whole burst; a share
/// above it, which a rising demand can report for one round, is cut back
/// to it.
pub fn burst_share(share: f64, limit: f64, burst: u32) -> u32 {
    if burst <= 1 || !(share.is_finite() && limit.is_finite()) || limit <= 0.0 || share <= 0.0 {
        return 1;
    }
    let scaled = burst as f64 * (share / limit);
    let mut got = if !scaled.is_finite() || scaled >= burst as f64 {
        burst
    } else if scaled.round() < 1.0 {
        1
    } else {
        scaled.round() as u32
    };
    // One interval of slack for every share that exists. A share of zero
    // already returned 1 above. Burst 1 has no room for the slack.
    got = got.max(2);
    got.clamp(1, burst)
}

#[cfg(test)]
mod tests {
    use super::*;

    const R: f64 = 1000.0;

    fn view(own: f64, others: f64) -> View {
        View {
            limit: R,
            cluster_size: 5,
            floor_factor: 0.1,
            own,
            others,
        }
    }

    #[test]
    fn the_share_is_the_floor_plus_a_proportional_slice() {
        // 1000 × 0.1 / 5 = 20, plus 900 × 300 / 1200 = 225.
        assert_eq!(share(view(300.0, 900.0)), 245.0);
    }

    #[test]
    fn a_node_with_no_demand_still_gets_the_floor() {
        assert_eq!(share(view(0.0, 900.0)), 20.0);
    }

    #[test]
    fn a_node_alone_with_demand_gets_all_but_the_others_floors() {
        assert_eq!(share(view(300.0, 0.0)), 920.0);
    }

    #[test]
    fn with_no_demand_anywhere_the_limit_is_split_evenly() {
        assert_eq!(share(view(0.0, 0.0)), 200.0);
    }

    #[test]
    fn the_burst_is_the_same_fraction_of_the_fleet_burst_as_the_rate() {
        assert_eq!(burst_share(250.0, 1000.0, 10), 3, "2.5 rounds upward");
        assert_eq!(burst_share(200.0, 1000.0, 10), 2);
        assert_eq!(burst_share(1000.0, 1000.0, 10), 10, "the whole share");
        assert_eq!(
            burst_share(1500.0, 1000.0, 10),
            10,
            "above the limit, cut back"
        );
        assert_eq!(
            burst_share(1.0, 1000.0, 30),
            2,
            "one a second keeps a slack"
        );
        assert_eq!(
            burst_share(0.5, 1000.0, 30),
            2,
            "slower than that still keeps a slack"
        );
        assert_eq!(burst_share(0.0, 1000.0, 30), 1, "nothing still admits one");
        let even: u32 = (0..5).map(|_| burst_share(200.0, 1000.0, 10)).sum();
        assert_eq!(even, 10, "an even fleet sums to the burst");
    }

    mod properties {
        use super::super::*;
        use proptest::prelude::*;

        // One consistent view: every node knows the demand of all the others.
        fn shares(limit: f64, floor_factor: f64, demand: &[f64]) -> Vec<f64> {
            let total: f64 = demand.iter().sum();
            demand
                .iter()
                .map(|&own| {
                    share(View {
                        limit,
                        cluster_size: demand.len(),
                        floor_factor,
                        own,
                        others: total - own,
                    })
                })
                .collect()
        }

        fn cluster() -> impl Strategy<Value = (f64, f64, Vec<f64>)> {
            (
                1.0..1e6f64,
                0.0..=1.0f64,
                prop::collection::vec(prop_oneof![Just(0.0), 0.0..1e6f64], 1..50),
            )
        }

        proptest! {
            #[test]
            fn shares_of_one_view_add_up_to_the_limit((limit, beta, demand) in cluster()) {
                let sum: f64 = shares(limit, beta, &demand).iter().sum();
                prop_assert!((sum - limit).abs() <= limit * 1e-9, "{sum} for a limit of {limit}");
            }

            #[test]
            fn every_node_gets_at_least_the_floor((limit, beta, demand) in cluster()) {
                let floor = limit * beta / demand.len() as f64;
                for s in shares(limit, beta, &demand) {
                    prop_assert!(s >= floor * (1.0 - 1e-12), "{s} under the floor {floor}");
                }
            }

            #[test]
            fn more_demand_never_means_a_smaller_share((limit, beta, demand) in cluster()) {
                let s = shares(limit, beta, &demand);
                for i in 0..demand.len() {
                    for j in 0..demand.len() {
                        if demand[i] > demand[j] {
                            prop_assert!(s[i] >= s[j]);
                        }
                    }
                }
            }
        }
    }
}
