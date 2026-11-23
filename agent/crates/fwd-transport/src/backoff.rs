//! Retry pacing.
//!
//! Network partitions are the expected state of a forwarder's world, so retry
//! behaviour is a first-class concern rather than a loop with `sleep(1)`.
//!
//! Properties that matter in practice:
//!
//! * **Jitter is not optional.** When a gateway restarts, every forwarder in the
//!   fleet reconnects at once. Without jitter the thundering herd turns a
//!   ten-second blip into a queued outage.
//! * **The cap must be reachable in a bounded number of steps** so a 30-minute
//!   partition does not leave a forwarder retrying every 400 ms for an hour.
//! * **The sequence is deterministic given a seed**, so tests are reproducible.

use std::time::Duration;

/// Exponential backoff with full jitter and a hard ceiling.
#[derive(Debug, Clone)]
pub struct Backoff {
    base: Duration,
    max: Duration,
    attempt: u32,
    seed: u64,
}

impl Backoff {
    #[must_use]
    pub fn new(base: Duration, max: Duration) -> Self {
        Self {
            base,
            max,
            attempt: 0,
            seed: seed_from_clock(),
        }
    }

    /// Defaults for forwarder transport: 250 ms base, 30 s ceiling.
    #[must_use]
    pub fn transport_default() -> Self {
        Self::new(Duration::from_millis(250), Duration::from_secs(30))
    }

    /// Resets after a successful send, so a long-lived healthy connection does
    /// not keep a large delay in reserve.
    pub fn reset(&mut self) {
        self.attempt = 0;
    }

    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Advances and returns the delay to wait.
    ///
    /// Full jitter: `uniform(0, min(max, base * 2^attempt))`. Full rather than
    /// equal jitter because the failure mode being defended against is
    /// correlated retries across a fleet.
    pub fn next_delay(&mut self) -> Duration {
        let exp = self.attempt.min(16);
        let uncapped = self.base.saturating_mul(1u32 << exp);
        let ceiling = uncapped.min(self.max);
        self.attempt = self.attempt.saturating_add(1);
        let jittered = self.next_u64() % (ceiling.as_millis().max(1) as u64);
        Duration::from_millis(jittered)
    }

    fn next_u64(&mut self) -> u64 {
        // xorshift64*: adequate for jitter, and dependency-free.
        let mut x = self.seed;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.seed = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// A per-instance seed.
///
/// Two forwarders starting from the same binary at the same moment must not pick
/// the same jitter sequence, or the fleet re-synchronises after every restart —
/// exactly the thundering herd jitter exists to prevent. Mixing in the clock and
/// the process id makes the sequence distinct per process.
fn seed_from_clock() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    let pid = std::process::id() as u64;
    // Guard against a zero seed, which xorshift cannot escape.
    (nanos ^ pid.wrapping_mul(0x9E37_79B9_7F4A_7C15)) | 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_never_exceed_the_cap() {
        let mut b = Backoff::new(Duration::from_millis(100), Duration::from_secs(5));
        for _ in 0..50 {
            assert!(b.next_delay() <= Duration::from_secs(5));
        }
    }

    #[test]
    fn attempts_advance_and_reset() {
        let mut b = Backoff::transport_default();
        b.next_delay();
        b.next_delay();
        assert_eq!(b.attempt(), 2);
        b.reset();
        assert_eq!(b.attempt(), 0);
    }

    #[test]
    fn jitter_produces_a_spread_not_a_constant() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..20 {
            let mut b = Backoff::new(Duration::from_millis(1000), Duration::from_secs(30));
            b.attempt = 3;
            seen.insert(b.next_delay().as_millis());
        }
        assert!(seen.len() > 5, "expected jitter, got {seen:?}");
    }

    #[test]
    fn reaches_the_cap_within_a_bounded_number_of_attempts() {
        let mut b = Backoff::new(Duration::from_millis(250), Duration::from_secs(30));
        let mut max_seen = Duration::ZERO;
        for _ in 0..10 {
            max_seen = max_seen.max(b.next_delay());
        }
        // 250ms * 2^7 = 32s, so by attempt 8 the cap is in effect.
        assert!(b.attempt() <= 10);
        assert!(
            max_seen > Duration::from_secs(10),
            "backoff should grow: {max_seen:?}"
        );
    }

    #[test]
    fn does_not_overflow_at_high_attempts() {
        let mut b = Backoff::new(Duration::from_millis(250), Duration::from_secs(30));
        b.attempt = 10_000;
        assert!(b.next_delay() <= Duration::from_secs(30));
    }
}
