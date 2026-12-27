use scheduler_core::{NodeProfile, NodeTelemetry};

#[cfg(windows)]
mod win32 {
    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub struct FileTime {
        pub dw_low_date_time: u32,
        pub dw_high_date_time: u32,
    }

    impl FileTime {
        pub fn as_u64(self) -> u64 {
            (u64::from(self.dw_high_date_time) << 32) | u64::from(self.dw_low_date_time)
        }
    }

    #[repr(C)]
    pub struct MemoryStatusEx {
        pub dw_length: u32,
        pub dw_memory_load: u32,
        pub ull_total_phys: u64,
        pub ull_avail_phys: u64,
        pub ull_total_page_file: u64,
        pub ull_avail_page_file: u64,
        pub ull_total_virtual: u64,
        pub ull_avail_virtual: u64,
        pub ull_avail_extended_virtual: u64,
    }

    impl Default for MemoryStatusEx {
        fn default() -> Self {
            Self {
                dw_length: std::mem::size_of::<Self>() as u32,
                dw_memory_load: 0,
                ull_total_phys: 0,
                ull_avail_phys: 0,
                ull_total_page_file: 0,
                ull_avail_page_file: 0,
                ull_total_virtual: 0,
                ull_avail_virtual: 0,
                ull_avail_extended_virtual: 0,
            }
        }
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        pub fn GetSystemTimes(
            lp_idle_time: *mut FileTime,
            lp_kernel_time: *mut FileTime,
            lp_user_time: *mut FileTime,
        ) -> i32;

        pub fn GlobalMemoryStatusEx(lp_buffer: *mut MemoryStatusEx) -> i32;
    }
}

/// Physical memory in MB as actually reported by the OS.
///
/// Returns `None` when the query fails, so a caller can tell a real measurement
/// apart from the fallback value and label its provenance honestly.
pub fn total_physical_memory_mb_measured() -> Option<u64> {
    #[cfg(windows)]
    {
        let mut status = win32::MemoryStatusEx::default();
        let ok = unsafe { win32::GlobalMemoryStatusEx(&mut status) };
        if ok != 0 && status.ull_total_phys > 0 {
            return Some((status.ull_total_phys / (1024 * 1024)).max(1024));
        }
    }
    None
}

pub fn total_physical_memory_mb() -> u64 {
    total_physical_memory_mb_measured().unwrap_or(16_384)
}

pub struct WindowsTelemetryCollector {
    profile: NodeProfile,
    prev_idle: u64,
    prev_kernel: u64,
    prev_user: u64,
    has_prev_cpu: bool,
}

impl WindowsTelemetryCollector {
    pub fn new(profile: NodeProfile) -> Self {
        let mut collector = Self {
            profile,
            prev_idle: 0,
            prev_kernel: 0,
            prev_user: 0,
            has_prev_cpu: false,
        };
        let _ = collector.sample_cpu_utilization();
        collector
    }

    fn sample_cpu_utilization(&mut self) -> f64 {
        #[cfg(windows)]
        {
            let mut idle = win32::FileTime::default();
            let mut kernel = win32::FileTime::default();
            let mut user = win32::FileTime::default();

            let ok = unsafe { win32::GetSystemTimes(&mut idle, &mut kernel, &mut user) };
            if ok != 0 {
                let idle_u = idle.as_u64();
                let kernel_u = kernel.as_u64();
                let user_u = user.as_u64();

                if self.has_prev_cpu {
                    let idle_delta = idle_u.saturating_sub(self.prev_idle);
                    let kernel_delta = kernel_u.saturating_sub(self.prev_kernel);
                    let user_delta = user_u.saturating_sub(self.prev_user);
                    let total_sys = kernel_delta.saturating_add(user_delta);

                    self.prev_idle = idle_u;
                    self.prev_kernel = kernel_u;
                    self.prev_user = user_u;

                    if total_sys > 0 {
                        let busy = total_sys.saturating_sub(idle_delta);
                        return (busy as f64 / total_sys as f64).clamp(0.0, 1.0);
                    }
                } else {
                    self.prev_idle = idle_u;
                    self.prev_kernel = kernel_u;
                    self.prev_user = user_u;
                    self.has_prev_cpu = true;
                }
            }
        }
        0.10
    }

    fn sample_memory_utilization(&self) -> f64 {
        #[cfg(windows)]
        {
            let mut status = win32::MemoryStatusEx::default();
            let ok = unsafe { win32::GlobalMemoryStatusEx(&mut status) };
            if ok != 0 && status.ull_total_phys > 0 {
                let used = status.ull_total_phys.saturating_sub(status.ull_avail_phys);
                return (used as f64 / status.ull_total_phys as f64).clamp(0.0, 1.0);
            }
        }
        0.25
    }

    pub fn sample(&mut self, available: bool, active_tasks: u32) -> NodeTelemetry {
        let cpu_utilization = self.sample_cpu_utilization();
        let memory_utilization = self.sample_memory_utilization();
        let memory_bandwidth_utilization = (cpu_utilization * 0.6).clamp(0.0, 1.0);
        let gpu_utilization = 0.0;

        let network_latency_ms = self.profile.base_latency_ms * (1.0 + active_tasks as f64 * 0.05);
        let network_bandwidth_mbps =
            self.profile.base_bandwidth_mbps * (1.0 - cpu_utilization * 0.15).max(0.2);

        let load = (cpu_utilization + memory_utilization) / 2.0;
        let estimated_power_watts = self.profile.idle_power_watts
            + (self.profile.max_power_watts - self.profile.idle_power_watts) * load;

        NodeTelemetry {
            worker_id: self.profile.worker_id.clone(),
            available,
            cpu_utilization,
            memory_utilization,
            memory_bandwidth_utilization,
            gpu_utilization,
            network_latency_ms,
            network_bandwidth_mbps,
            queue_length: active_tasks,
            estimated_power_watts,
        }
    }
}
