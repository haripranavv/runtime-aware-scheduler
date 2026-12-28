//! The jobs this worker can own, and how the partitionable one is split and
//! put back together.
//!
//! A job is a list of 64-bit records that are hashed `rounds` times. Whether it
//! can be distributed depends on its kind: `IteratedHash` treats every record on
//! its own, so any consecutive range is an independent subtask. `HashChain`
//! feeds each result into the next record and has to run in one place. Nothing
//! here partitions arbitrary programs.

use scheduler_core::offload::{RECORD_BYTES, payload_sha256, subtask_id};

use crate::worker::JobKind;

const RECORD_LEN: usize = RECORD_BYTES as usize;

pub fn is_partitionable(kind: JobKind) -> bool {
    kind == JobKind::IteratedHash
}

/// One round: the SplitMix64 output function.
fn mix(value: u64) -> u64 {
    let mut z = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn hash_record(record: u64, rounds: u32) -> u64 {
    (0..rounds).fold(record, |value, _| mix(value))
}

/// Run the job, or a range of a partitionable one, over encoded records. The
/// output holds one result per record, in order.
pub fn execute(kind: JobKind, rounds: u32, input: &[u8]) -> Result<Vec<u8>, String> {
    let (records, []) = input.as_chunks::<RECORD_LEN>() else {
        return Err(format!(
            "input of {} bytes is not whole records",
            input.len()
        ));
    };
    let mut output = Vec::with_capacity(input.len());
    let mut previous = 0;
    for record in records {
        let record = u64::from_le_bytes(*record);
        let result = match kind {
            JobKind::IteratedHash => hash_record(record, rounds),
            JobKind::HashChain => hash_record(record ^ previous, rounds),
            JobKind::Unspecified => return Err("unknown job kind".into()),
        };
        previous = result;
        output.extend_from_slice(&result.to_le_bytes());
    }
    Ok(output)
}

/// Input for a demonstration job: the same bytes for the same size.
pub fn sample_input(records: u64) -> Vec<u8> {
    (0..records).flat_map(|i| mix(i).to_le_bytes()).collect()
}

/// An independent part of a job, to be executed elsewhere.
#[derive(Debug, Clone, PartialEq)]
pub struct Part {
    pub index: u32,
    pub subtask_id: String,
    first_record: usize,
    pub input: Vec<u8>,
}

/// Split encoded records into the origin's own share and the remote parts, as
/// planned. The plan comes over the network, so it must cover the job exactly.
pub fn partition(
    job_id: &str,
    input: &[u8],
    local_records: u64,
    remote_records: &[u64],
) -> Result<(Vec<u8>, Vec<Part>), String> {
    let total = input.len() as u64 / RECORD_BYTES;
    let planned = remote_records
        .iter()
        .try_fold(local_records, |sum, records| sum.checked_add(*records));
    if planned != Some(total) || remote_records.contains(&0) {
        return Err(format!(
            "plan of {local_records} local and {remote_records:?} remote records does not cover {total}"
        ));
    }

    let mut first_record = local_records as usize;
    let (local, mut rest) = input.split_at(first_record * RECORD_LEN);
    let mut parts = Vec::with_capacity(remote_records.len());
    for (index, records) in (0_u32..).zip(remote_records) {
        let records = *records as usize;
        let (part, after) = rest.split_at(records * RECORD_LEN);
        parts.push(Part {
            index,
            subtask_id: subtask_id(job_id, index),
            first_record,
            input: part.to_vec(),
        });
        first_record += records;
        rest = after;
    }
    Ok((local.to_vec(), parts))
}

/// Check a result computed elsewhere: its size, its checksum, and a sample of
/// its records recomputed here.
///
/// The checksum only shows that the payload arrived as it was sent. Recomputing
/// the first, middle and last record also catches a worker that computes
/// something else, though not one that is wrong only in between.
pub fn verify_part(
    kind: JobKind,
    rounds: u32,
    part: &Part,
    output: &[u8],
    output_sha256: &[u8],
) -> Result<(), String> {
    if output.len() != part.input.len() {
        return Err(format!(
            "expected {} bytes, received {}",
            part.input.len(),
            output.len()
        ));
    }
    if payload_sha256(output) != output_sha256 {
        return Err("checksum does not match".into());
    }
    let records = part.input.len() / RECORD_LEN;
    for record in [0, records / 2, records.saturating_sub(1)] {
        let range = record * RECORD_LEN..(record + 1) * RECORD_LEN;
        if execute(kind, rounds, &part.input[range.clone()])? != output[range] {
            return Err(format!("record {record} is wrong"));
        }
    }
    Ok(())
}

/// Assembles the final result. Every record is filled exactly once.
pub struct Aggregator {
    result: Vec<u8>,
    filled: Vec<bool>,
}

impl Aggregator {
    pub fn new(records: usize) -> Self {
        Self {
            result: vec![0; records * RECORD_LEN],
            filled: vec![false; records],
        }
    }

    pub fn add_local(&mut self, output: &[u8]) -> Result<(), String> {
        self.add(0, output)
    }

    pub fn add_part(&mut self, part: &Part, output: &[u8]) -> Result<(), String> {
        self.add(part.first_record, output)
    }

    fn add(&mut self, first: usize, output: &[u8]) -> Result<(), String> {
        let records = output.len() / RECORD_LEN;
        let slots = self
            .filled
            .get_mut(first..first + records)
            .filter(|_| output.len().is_multiple_of(RECORD_LEN))
            .ok_or("result lies outside the job")?;
        if slots.contains(&true) {
            return Err(format!("records from {first} were already aggregated"));
        }
        slots.fill(true);
        self.result[first * RECORD_LEN..][..output.len()].copy_from_slice(output);
        Ok(())
    }

    pub fn finish(self) -> Result<Vec<u8>, String> {
        match self.filled.iter().position(|filled| !filled) {
            Some(missing) => Err(format!("record {missing} has no result")),
            None => Ok(self.result),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIND: JobKind = JobKind::IteratedHash;

    #[test]
    fn any_partition_reproduces_the_undivided_result() {
        let input = sample_input(100);
        let whole = execute(KIND, 7, &input).unwrap();

        for (local, remote) in [
            (100, vec![]),
            (50, vec![50]),
            (1, vec![33, 33, 33]),
            (0, vec![99, 1]),
        ] {
            let (own, parts) = partition("job", &input, local, &remote).unwrap();
            let mut aggregator = Aggregator::new(100);
            // Remote results may arrive in any order.
            for part in parts.iter().rev() {
                let output = execute(KIND, 7, &part.input).unwrap();
                verify_part(KIND, 7, part, &output, &payload_sha256(&output)).unwrap();
                aggregator.add_part(part, &output).unwrap();
            }
            aggregator
                .add_local(&execute(KIND, 7, &own).unwrap())
                .unwrap();
            assert_eq!(aggregator.finish().unwrap(), whole);
        }
    }

    #[test]
    fn hash_chain_really_cannot_be_partitioned() {
        let input = sample_input(10);
        let whole = execute(JobKind::HashChain, 3, &input).unwrap();
        let (left, right) = input.split_at(40);
        let split = [
            execute(JobKind::HashChain, 3, left).unwrap(),
            execute(JobKind::HashChain, 3, right).unwrap(),
        ]
        .concat();
        assert_ne!(whole, split);
        assert!(!is_partitionable(JobKind::HashChain));
        assert!(is_partitionable(KIND));
    }

    #[test]
    fn kernel_output_is_pinned() {
        // Reference value of SplitMix64 for seed 0.
        assert_eq!(mix(0), 0xE220_A839_7B1D_CDAF);
        assert_eq!(
            execute(KIND, 1, &0_u64.to_le_bytes()).unwrap(),
            0xE220_A839_7B1D_CDAF_u64.to_le_bytes()
        );
        assert!(execute(KIND, 1, &[0; 7]).is_err());
        assert!(execute(JobKind::Unspecified, 1, &[0; 8]).is_err());
    }

    #[test]
    fn plans_that_do_not_cover_the_job_are_refused() {
        let input = sample_input(10);
        for (local, remote) in [
            (5, vec![4]),
            (5, vec![6]),
            (10, vec![0]),
            (5, vec![u64::MAX, 6]),
        ] {
            assert!(partition("job", &input, local, &remote).is_err());
        }
    }

    #[test]
    fn verification_catches_corruption_and_wrong_computation() {
        let input = sample_input(9);
        let (_, parts) = partition("job", &input, 0, &[9]).unwrap();
        let part = &parts[0];
        let good = execute(KIND, 5, &part.input).unwrap();
        let sum = payload_sha256(&good);

        let mut corrupt = good.clone();
        corrupt[20] ^= 1;
        assert!(verify_part(KIND, 5, part, &corrupt, &sum).is_err());
        assert!(verify_part(KIND, 5, part, &good[..64], &sum).is_err());

        // Intact in transit, but computed with the wrong number of rounds.
        let wrong = execute(KIND, 4, &part.input).unwrap();
        assert!(verify_part(KIND, 5, part, &wrong, &payload_sha256(&wrong)).is_err());
        assert!(verify_part(KIND, 5, part, &good, &sum).is_ok());
    }

    #[test]
    fn aggregation_refuses_repeats_gaps_and_overruns() {
        let input = sample_input(4);
        let (own, parts) = partition("job", &input, 2, &[2]).unwrap();
        let mut aggregator = Aggregator::new(4);
        aggregator.add_part(&parts[0], &parts[0].input).unwrap();
        assert!(aggregator.add_part(&parts[0], &parts[0].input).is_err());
        assert!(aggregator.add_local(&input).is_err());

        let mut incomplete = Aggregator::new(4);
        incomplete.add_local(&own).unwrap();
        assert!(incomplete.finish().is_err());
        assert!(Aggregator::new(1).add_local(&own).is_err());
    }
}
