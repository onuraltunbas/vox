use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Simple sliding-window rate limiter & brute-force guard for control/UDP traffic.
pub struct RateLimiter {
    window: Duration,
    max_events: usize,
    buckets: Mutex<HashMap<IpAddr, Vec<Instant>>>,
}

impl RateLimiter {
    pub fn new(window: Duration, max_events: usize) -> Self {
        Self {
            window,
            max_events,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Returns `true` if the request is allowed, `false` if rate-limited.
    pub fn check(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let Ok(mut map) = self.buckets.lock() else {
            return false;
        };
        // Opportunistic cleanup so memory stays bounded under distributed scans.
        if map.len() > 4096 {
            map.retain(|_, hits| hits.iter().any(|t| now.duration_since(*t) < self.window));
        }
        let hits = map.entry(ip).or_default();
        hits.retain(|t| now.duration_since(*t) < self.window);
        if hits.len() >= self.max_events {
            return false;
        }
        hits.push(now);
        true
    }
}

/// Tracks failed room password attempts per IP to block brute-force attacks.
pub struct AuthGuard {
    window: Duration,
    max_failures: usize,
    failures: Mutex<HashMap<IpAddr, Vec<Instant>>>,
}

impl AuthGuard {
    pub fn new(window: Duration, max_failures: usize) -> Self {
        Self {
            window,
            max_failures,
            failures: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_blocked(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let Ok(mut map) = self.failures.lock() else {
            return true;
        };
        if let Some(hits) = map.get_mut(&ip) {
            hits.retain(|t| now.duration_since(*t) < self.window);
            return hits.len() >= self.max_failures;
        }
        false
    }

    pub fn record_failure(&self, ip: IpAddr) {
        let now = Instant::now();
        let Ok(mut map) = self.failures.lock() else {
            return;
        };
        if map.len() > 4096 {
            map.retain(|_, hits| hits.iter().any(|t| now.duration_since(*t) < self.window));
        }
        let hits = map.entry(ip).or_default();
        hits.retain(|t| now.duration_since(*t) < self.window);
        hits.push(now);
    }

    pub fn clear(&self, ip: IpAddr) {
        if let Ok(mut map) = self.failures.lock() {
            map.remove(&ip);
        }
    }
}

/// Per-session UDP packet limiter (normal 20 ms voice = 50 pkt/s).
/// Prevents compromised clients or spoofed floods from saturating server bandwidth.
pub struct SessionPacketLimiter {
    window: Duration,
    max_packets: usize,
    buckets: Mutex<HashMap<u64, (Instant, usize)>>,
}

impl SessionPacketLimiter {
    pub fn new(window: Duration, max_packets: usize) -> Self {
        Self {
            window,
            max_packets,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    pub fn allow(&self, session_id: u64) -> bool {
        let now = Instant::now();
        let Ok(mut map) = self.buckets.lock() else {
            return false;
        };
        if map.len() > 2048 {
            map.retain(|_, (start, _)| now.duration_since(*start) < self.window * 5);
        }
        let entry = map.entry(session_id).or_insert((now, 0));
        if now.duration_since(entry.0) >= self.window {
            *entry = (now, 1);
            return true;
        }
        if entry.1 >= self.max_packets {
            return false;
        }
        entry.1 += 1;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn rate_limiter_blocks_after_limit() {
        let ip = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
        let rl = RateLimiter::new(Duration::from_secs(60), 3);
        assert!(rl.check(ip));
        assert!(rl.check(ip));
        assert!(rl.check(ip));
        assert!(!rl.check(ip));
    }

    #[test]
    fn auth_guard_blocks_and_clears() {
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let guard = AuthGuard::new(Duration::from_secs(60), 2);
        assert!(!guard.is_blocked(ip));
        guard.record_failure(ip);
        assert!(!guard.is_blocked(ip));
        guard.record_failure(ip);
        assert!(guard.is_blocked(ip));
        guard.clear(ip);
        assert!(!guard.is_blocked(ip));
    }
}
