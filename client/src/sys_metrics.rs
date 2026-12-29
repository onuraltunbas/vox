use std::time::Instant;

/// Lightweight, zero-dependency cross-platform process resource monitor
/// measuring VOX's own CPU usage (%) and resident memory (MB) on Linux and Windows.
pub struct ProcessMetrics {
    last_sample: Instant,
    last_cpu_secs: f64,
    logical_cpus: f64,
    pub cpu_percent: f32,
    pub ram_mb: f32,
}

impl Default for ProcessMetrics {
    fn default() -> Self {
        let logical_cpus = std::thread::available_parallelism()
            .map(|n| n.get() as f64)
            .unwrap_or(1.0)
            .max(1.0);
        let initial_cpu = read_process_cpu_seconds().unwrap_or(0.0);
        let initial_ram = read_process_ram_mb().unwrap_or(0.0);
        Self {
            last_sample: Instant::now(),
            last_cpu_secs: initial_cpu,
            logical_cpus,
            cpu_percent: 0.0,
            ram_mb: initial_ram,
        }
    }
}

impl ProcessMetrics {
    /// Refreshes CPU % and RAM MB at most once every ~1 second so monitoring
    /// itself has negligible overhead.
    pub fn refresh_if_due(&mut self) {
        let elapsed = self.last_sample.elapsed().as_secs_f64();
        if elapsed < 1.0 {
            return;
        }
        if let Some(now_cpu) = read_process_cpu_seconds() {
            let delta_cpu = (now_cpu - self.last_cpu_secs).max(0.0);
            let pct = (delta_cpu / (elapsed * self.logical_cpus)) * 100.0;
            self.cpu_percent = (pct as f32).clamp(0.0, 100.0);
            self.last_cpu_secs = now_cpu;
        }
        if let Some(ram) = read_process_ram_mb() {
            self.ram_mb = ram;
        }
        self.last_sample = Instant::now();
    }
}

#[cfg(target_os = "linux")]
fn read_process_cpu_seconds() -> Option<f64> {
    extern "C" {
        fn sysconf(name: i32) -> i64;
    }
    const SC_CLK_TCK: i32 = 2;

    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // `comm` is enclosed in parentheses and may contain spaces; anchor on the last `)`.
    let after_comm = stat.rsplit_once(')')?.1.trim();
    let mut fields = after_comm.split_whitespace();
    // Fields after `(comm)`: 0=state, ..., 11=utime, 12=stime
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    let hz = unsafe { sysconf(SC_CLK_TCK) };
    let ticks_per_sec = if hz > 0 { hz as f64 } else { 100.0 };
    Some((utime + stime) as f64 / ticks_per_sec)
}

#[cfg(target_os = "linux")]
fn read_process_ram_mb() -> Option<f32> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb as f32 / 1024.0);
        }
    }
    None
}

#[cfg(target_os = "windows")]
mod win_ffi {
    use core::ffi::c_void;

    #[repr(C)]
    #[derive(Default, Copy, Clone)]
    pub struct FileTime {
        pub low: u32,
        pub high: u32,
    }

    impl FileTime {
        pub fn to_100ns(self) -> u64 {
            ((self.high as u64) << 32) | (self.low as u64)
        }
    }

    #[repr(C)]
    #[derive(Default)]
    pub struct ProcessMemoryCounters {
        pub cb: u32,
        pub page_fault_count: u32,
        pub peak_working_set_size: usize,
        pub working_set_size: usize,
        pub quota_peak_paged_pool_usage: usize,
        pub quota_paged_pool_usage: usize,
        pub quota_peak_non_paged_pool_usage: usize,
        pub quota_non_paged_pool_usage: usize,
        pub pagefile_usage: usize,
        pub peak_pagefile_usage: usize,
    }

    #[link(name = "kernel32")]
    extern "system" {
        pub fn GetCurrentProcess() -> *mut c_void;
        pub fn GetProcessTimes(
            process: *mut c_void,
            creation: *mut FileTime,
            exit: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
        pub fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }
}

#[cfg(target_os = "windows")]
fn read_process_cpu_seconds() -> Option<f64> {
    use win_ffi::{FileTime, GetCurrentProcess, GetProcessTimes};
    let mut creation = FileTime::default();
    let mut exit = FileTime::default();
    let mut kernel = FileTime::default();
    let mut user = FileTime::default();
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    };
    if ok == 0 {
        return None;
    }
    let total_100ns = kernel.to_100ns().saturating_add(user.to_100ns());
    Some(total_100ns as f64 * 1e-7)
}

#[cfg(target_os = "windows")]
fn read_process_ram_mb() -> Option<f32> {
    use win_ffi::{GetCurrentProcess, K32GetProcessMemoryInfo, ProcessMemoryCounters};
    let mut pmc = ProcessMemoryCounters {
        cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
        ..Default::default()
    };
    let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut pmc, pmc.cb) };
    if ok == 0 {
        return None;
    }
    Some(pmc.working_set_size as f32 / (1024.0 * 1024.0))
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn read_process_cpu_seconds() -> Option<f64> {
    None
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn read_process_ram_mb() -> Option<f32> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_valid_process_metrics() {
        let m = ProcessMetrics::default();
        assert!(m.ram_mb > 0.1);
        assert!(m.cpu_percent >= 0.0 && m.cpu_percent <= 100.0);
    }
}
