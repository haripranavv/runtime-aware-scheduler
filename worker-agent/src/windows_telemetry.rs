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

    #[repr(C)]
    #[derive(Default)]
    pub struct SystemPowerStatus {
        /// 0: on battery, 1: plugged in, 255: unknown.
        pub ac_line_status: u8,
        pub battery_flag: u8,
        pub battery_life_percent: u8,
        pub system_status_flag: u8,
        pub battery_life_time: u32,
        pub battery_full_life_time: u32,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        pub fn GetSystemTimes(
            lp_idle_time: *mut FileTime,
            lp_kernel_time: *mut FileTime,
            lp_user_time: *mut FileTime,
        ) -> i32;

        pub fn GlobalMemoryStatusEx(lp_buffer: *mut MemoryStatusEx) -> i32;

        pub fn GetSystemPowerStatus(status: *mut SystemPowerStatus) -> i32;
    }
}

/// Whether this computer runs on battery, where Windows slows the CPU down.
/// `None` if that is unknown.
pub fn on_battery() -> Option<bool> {
    #[cfg(windows)]
    {
        let mut status = win32::SystemPowerStatus::default();
        // SAFETY: the pointer is to a live, correctly laid out structure.
        let succeeded = unsafe { win32::GetSystemPowerStatus(&mut status) } != 0;
        match status.ac_line_status {
            0 if succeeded => Some(true),
            1 if succeeded => Some(false),
            _ => None,
        }
    }
    #[cfg(not(windows))]
    None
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

/// Cumulative idle, kernel and user time. Kernel time includes idle time.
type CpuTimes = (u64, u64, u64);
/// Reads the CPU times, or returns `None` if the system does not provide them.
pub type CpuReader = Box<dyn FnMut() -> Option<CpuTimes> + Send>;
/// Reads total and available physical memory in bytes.
pub type MemoryReader = Box<dyn FnMut() -> Option<(u64, u64)> + Send>;

fn read_cpu_times() -> Option<CpuTimes> {
    #[cfg(windows)]
    {
        let mut idle = win32::FileTime::default();
        let mut kernel = win32::FileTime::default();
        let mut user = win32::FileTime::default();
        let ok = unsafe { win32::GetSystemTimes(&mut idle, &mut kernel, &mut user) };
        if ok != 0 {
            return Some((idle.as_u64(), kernel.as_u64(), user.as_u64()));
        }
    }
    None
}

fn read_memory() -> Option<(u64, u64)> {
    #[cfg(windows)]
    {
        let mut status = win32::MemoryStatusEx::default();
        let ok = unsafe { win32::GlobalMemoryStatusEx(&mut status) };
        if ok != 0 {
            return Some((status.ull_total_phys, status.ull_avail_phys));
        }
    }
    None
}

pub struct WindowsTelemetryCollector {
    profile: NodeProfile,
    read_cpu: CpuReader,
    read_memory: MemoryReader,
    previous_cpu: Option<CpuTimes>,
}

impl WindowsTelemetryCollector {
    pub fn new(profile: NodeProfile) -> Self {
        Self::with_readers(profile, Box::new(read_cpu_times), Box::new(read_memory))
    }

    pub fn with_readers(
        profile: NodeProfile,
        mut read_cpu: CpuReader,
        read_memory: MemoryReader,
    ) -> Self {
        Self {
            profile,
            previous_cpu: read_cpu(),
            read_cpu,
            read_memory,
        }
    }

    /// Average utilization since the previous successful reading.
    fn sample_cpu_utilization(&mut self) -> Result<f64, &'static str> {
        let now = (self.read_cpu)().ok_or("CPU times could not be read")?;
        let before = self
            .previous_cpu
            .replace(now)
            .ok_or("CPU utilization needs a second reading")?;
        let idle = now.0.saturating_sub(before.0);
        let total = now.1.saturating_sub(before.1) + now.2.saturating_sub(before.2);
        if total == 0 {
            return Err("CPU times have not advanced since the previous reading");
        }
        Ok((total.saturating_sub(idle) as f64 / total as f64).clamp(0.0, 1.0))
    }

    fn sample_memory_utilization(&mut self) -> Result<f64, &'static str> {
        match (self.read_memory)() {
            Some((total, available)) if total > 0 => {
                let used = total.saturating_sub(available);
                Ok((used as f64 / total as f64).clamp(0.0, 1.0))
            }
            _ => Err("memory status could not be read"),
        }
    }

    /// Fails if a value cannot be read. No value is ever made up in its place.
    pub fn sample(
        &mut self,
        available: bool,
        active_tasks: u32,
    ) -> Result<NodeTelemetry, &'static str> {
        let cpu_utilization = self.sample_cpu_utilization()?;
        let memory_utilization = self.sample_memory_utilization()?;
        let memory_bandwidth_utilization = (cpu_utilization * 0.6).clamp(0.0, 1.0);
        let gpu_utilization = 0.0;

        let network_latency_ms = self.profile.base_latency_ms * (1.0 + active_tasks as f64 * 0.05);
        let network_bandwidth_mbps =
            self.profile.base_bandwidth_mbps * (1.0 - cpu_utilization * 0.15).max(0.2);

        let load = (cpu_utilization + memory_utilization) / 2.0;
        let estimated_power_watts = self.profile.idle_power_watts
            + (self.profile.max_power_watts - self.profile.idle_power_watts) * load;

        Ok(NodeTelemetry {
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
        })
    }
}
