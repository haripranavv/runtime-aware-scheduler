use std::hint::black_box;
use std::time::Instant;

use scheduler_core::{TaskKind, Workload};

const MAX_SCRATCH_BYTES: usize = 32 * 1024 * 1024; // 32 MB cap to prevent OOM

#[derive(Debug, Clone)]
pub struct RealExecutionResult {
    pub execution_time_ms: f64,
    pub checksum: u64,
}

/// Executes real CPU, memory, or payload-processing work on the host CPU
/// and returns the actual measured wall-clock duration in milliseconds.
pub fn execute_real_workload(workload: &Workload) -> RealExecutionResult {
    let start = Instant::now();

    let checksum = match workload.task_kind {
        TaskKind::CpuBound => run_cpu_kernel(workload.workload_size),
        TaskKind::MemoryBound => {
            run_memory_kernel(workload.memory_traffic_bytes, workload.workload_size)
        }
        TaskKind::NetworkBound => {
            run_network_payload_kernel(workload.input_size_bytes, workload.workload_size)
        }
        TaskKind::GpuBound => run_cpu_kernel(workload.workload_size),
    };

    let execution_time_ms = start.elapsed().as_secs_f64() * 1000.0;

    RealExecutionResult {
        execution_time_ms,
        checksum,
    }
}

fn run_cpu_kernel(workload_size: u64) -> u64 {
    // Scale iterations so a 1_000_000 workload_size does meaningful, measurable CPU work.
    let iterations = (workload_size / 4).max(50_000);
    let mut acc: f64 = 1.000_001;
    let mut hash: u64 = 0x9E37_79B9_7F4A_7C15;

    for i in 0..iterations {
        let x = (i as f64) * 0.000_001 + 1.0;
        acc = (acc * 1.000_000_1 + x.sqrt()).sin().abs() + 1.0;
        hash = hash.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(i);
    }

    black_box(acc.to_bits() ^ hash)
}

fn run_memory_kernel(memory_traffic_bytes: u64, workload_size: u64) -> u64 {
    let target_bytes = memory_traffic_bytes.max(workload_size).max(1_048_576);
    let buf_bytes = (target_bytes as usize).clamp(65_536, MAX_SCRATCH_BYTES);
    let len = buf_bytes / std::mem::size_of::<u64>();
    let mut buffer = vec![0_u64; len];

    let passes = ((target_bytes as usize).div_ceil(buf_bytes)).clamp(1, 32);
    let mut sum: u64 = 0;

    for pass in 0..passes {
        for (idx, slot) in buffer.iter_mut().enumerate() {
            let val = (idx as u64).wrapping_add(pass as u64);
            *slot = val;
            sum = sum.wrapping_add(*slot);
        }
    }

    black_box(sum)
}

fn run_network_payload_kernel(input_size_bytes: u64, workload_size: u64) -> u64 {
    let target_bytes = input_size_bytes.max(65_536);
    let buf_bytes = (target_bytes as usize).clamp(4_096, MAX_SCRATCH_BYTES);
    let payload: Vec<u8> = (0..buf_bytes).map(|i| (i & 0xFF) as u8).collect();

    let passes = ((target_bytes as usize).div_ceil(buf_bytes)).clamp(1, 16);
    let mut crc: u64 = 0xCBF2_9CE4_8422_2325;

    for _ in 0..passes {
        for &byte in &payload {
            crc ^= u64::from(byte);
            crc = crc.wrapping_mul(0x0000_0100_0000_01B3);
        }
    }

    let cpu_mix = run_cpu_kernel((workload_size / 8).max(10_000));
    black_box(crc ^ cpu_mix)
}
