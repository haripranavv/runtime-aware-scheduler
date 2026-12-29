//! Splits a job the way common baseline schedulers would, for comparison with
//! [`crate::offload::decide`].
//!
//! Both baselines cut the job into equally large chunks and give each chunk to
//! one participant. The chunks of a participant are then sent as one part, as
//! with the proposed scheduler, so that every policy uses one thread per
//! participant and only the *shares* differ. Neither baseline looks at the speed
//! of a worker, its link, or whether offloading pays off at all.

/// Chunks a job is cut into.
pub const CHUNKS: u64 = 64;

/// Records in each chunk; they differ by at most one record.
fn chunk_sizes(records: u64) -> impl Iterator<Item = u64> {
    (0..CHUNKS).map(move |i| records * (i + 1) / CHUNKS - records * i / CHUNKS)
}

/// Deal the chunks to the participants in turn, beginning with `first`.
/// Returns the records of each participant.
pub fn round_robin(records: u64, participants: usize, first: usize) -> Vec<u64> {
    let mut shares = vec![0; participants];
    if participants > 0 {
        for (turn, size) in chunk_sizes(records).enumerate() {
            shares[(first % participants + turn) % participants] += size;
        }
    }
    shares
}

/// Give each chunk to the participant that is least loaded at that point.
///
/// `loads` are current utilizations between 0 and 1. A participant's load grows
/// by the fraction of the job it has been given. Ties go to the first.
pub fn least_loaded(records: u64, loads: &[f64]) -> Vec<u64> {
    let mut shares = vec![0; loads.len()];
    let mut loads = loads.to_vec();
    for size in chunk_sizes(records) {
        let least = (0..loads.len()).min_by(|a, b| loads[*a].total_cmp(&loads[*b]));
        let Some(least) = least else { break };
        shares[least] += size;
        loads[least] += 1.0 / CHUNKS as f64;
    }
    shares
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_robin_deals_equal_shares_whatever_the_load() {
        assert_eq!(round_robin(6_400, 2, 0), [3_200, 3_200]);
        assert_eq!(round_robin(6_400, 4, 3), [1_600; 4]);
        // 64 chunks over three: the one that starts receives the odd chunk.
        assert_eq!(round_robin(6_400, 3, 0), [2_200, 2_100, 2_100]);
        assert_eq!(round_robin(6_400, 3, 4), [2_100, 2_200, 2_100]);
    }

    #[test]
    fn least_loaded_evens_out_the_load() {
        assert_eq!(least_loaded(6_400, &[0.0, 0.0]), [3_200, 3_200]);
        assert_eq!(least_loaded(6_400, &[0.5, 0.0]), [1_600, 4_800]);
        // A participant that starts out above everybody else's final load gets none.
        assert_eq!(least_loaded(6_400, &[1.0, 0.0, 0.0]), [0, 3_200, 3_200]);
    }

    #[test]
    fn every_record_is_assigned_exactly_once() {
        for records in [0, 1, 63, 64, 65, 20_000, 8_388_608] {
            for participants in 1..=5 {
                let dealt = round_robin(records, participants, 2);
                assert_eq!(dealt.iter().sum::<u64>(), records);
                let loads: Vec<_> = (0..participants).map(|i| i as f64 / 7.0).collect();
                let given = least_loaded(records, &loads);
                assert_eq!(given.iter().sum::<u64>(), records);
            }
        }
        assert!(round_robin(10, 0, 1).is_empty());
        assert!(least_loaded(10, &[]).is_empty());
    }
}
