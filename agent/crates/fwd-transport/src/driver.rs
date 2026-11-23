//! Delivery protocol: what a sender must provide, and the state machine that
//! drives it.
//!
//! # Why a trait
//!
//! The wire is gRPC over mTLS (Phase 3 defines the service), but the *policy* —
//! what to send, when to retry, when to advance the spool watermark — is where
//! outages are survived and where the interesting bugs live. That policy is
//! implemented here against a small [`Sender`] trait, so it can be tested
//! exhaustively with an in-memory sender that fails on demand, and the transport
//! implementation (HTTP/2 + TLS) is a thin adapter.
//!
//! # Delivery state machine
//!
//! ```text
//!            ┌────────── send ok ──────────┐
//!            ▼                             │
//!   ┌──────────────┐   transient error   ┌─┴────────────┐
//!   │  Idle/Ready  │ ──────────────────► │   Backoff    │
//!   └──────┬───────┘                     └──────┬───────┘
//!          │ spool has data                     │ timer fires
//!          ▼                                    │
//!   ┌──────────────┐ ◄──────────────────────────┘
//!   │   Sending    │
//!   └──────┬───────┘
//!          │ permanent error (auth/revoked/schema)
//!          ▼
//!   ┌──────────────┐
//!   │    Halted    │  (operator action required; spool keeps filling)
//!   └──────────────┘
//! ```
//!
//! A **permanent** error must stop retrying: retrying an invalid token every
//! 250 ms for a week is how an agent gets itself banned. The spool keeps the
//! data, so the only cost is disk.

use std::time::{Duration, Instant};

use thiserror::Error;

use crate::backoff::Backoff;
use crate::compress::{compress, DEFAULT_LEVEL};

/// A batch handed to the wire.
#[derive(Debug, Clone)]
pub struct Outbound {
    /// Compressed envelope ready to put on the wire.
    pub body: Vec<u8>,
    /// Spool position this batch starts at; advancing past it on ack is what
    /// makes delivery at-least-once.
    pub spool_segment: u64,
    pub spool_offset: u64,
    /// Spool position just past this batch.
    pub next_segment: u64,
    pub next_offset: u64,
    /// Number of events inside, for metrics only.
    pub events: usize,
}

/// Result of one send attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
    /// Gateway durably accepted the batch.
    Acked,
    /// Worth retrying: connection error, timeout, 5xx, overloaded.
    Retry {
        reason: String,
        retry_after: Option<Duration>,
    },
    /// Retrying will not help: bad credentials, revoked forwarder, rejected
    /// schema, payload permanently too large.
    Fatal { reason: String },
}

/// Performs one delivery attempt.
///
/// Implementations must be cancellation-safe: the driver may drop the future on
/// shutdown, and a dropped attempt must be indistinguishable from one that never
/// started (the batch stays in the spool).
pub trait Sender {
    fn send(
        &mut self,
        outbound: &Outbound,
    ) -> impl std::future::Future<Output = SendOutcome> + Send;
}

/// Errors the driver can surface to the operator.
#[derive(Debug, Error)]
pub enum DriverError {
    #[error("delivery halted: {0}")]
    Halted(String),
    #[error("frame could not be produced: {0}")]
    Encode(String),
}

/// Where the driver currently is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriverState {
    Ready,
    Backoff,
    Halted,
}

/// Drives batches to a [`Sender`], applying retry policy.
#[derive(Debug)]
pub struct Driver {
    backoff: Backoff,
    state: DriverState,
    next_attempt_at: Instant,
    /// Consecutive failures, for alerting from the agent itself.
    failures: u32,
    level: i32,
}

impl Driver {
    #[must_use]
    pub fn new() -> Self {
        Self {
            backoff: Backoff::transport_default(),
            state: DriverState::Ready,
            next_attempt_at: Instant::now(),
            failures: 0,
            level: DEFAULT_LEVEL,
        }
    }

    #[must_use]
    pub fn state(&self) -> DriverState {
        self.state
    }

    #[must_use]
    pub fn failures(&self) -> u32 {
        self.failures
    }

    /// True when the driver may attempt a send now.
    #[must_use]
    pub fn ready_at(&self, now: Instant) -> bool {
        matches!(self.state, DriverState::Ready) && now >= self.next_attempt_at
    }

    /// Compresses a raw frame into an [`Outbound`] batch.
    pub fn prepare(
        &self,
        frame: &[u8],
        events: usize,
        spool_segment: u64,
        spool_offset: u64,
        next_segment: u64,
        next_offset: u64,
    ) -> Outbound {
        Outbound {
            body: compress(frame, self.level),
            spool_segment,
            spool_offset,
            next_segment,
            next_offset,
            events,
        }
    }

    /// Records the outcome of an attempt and schedules the next one.
    ///
    /// Returns `Err(DriverError::Halted)` exactly once, when a fatal error is
    /// first observed, so the caller can log it at error level without the log
    /// filling up on every subsequent tick.
    pub fn record(&mut self, outcome: SendOutcome, now: Instant) -> Result<(), DriverError> {
        match outcome {
            SendOutcome::Acked => {
                self.failures = 0;
                self.backoff.reset();
                self.state = DriverState::Ready;
                self.next_attempt_at = now;
                Ok(())
            }
            SendOutcome::Retry {
                reason,
                retry_after,
            } => {
                self.failures = self.failures.saturating_add(1);
                self.state = DriverState::Backoff;
                let delay = match retry_after {
                    // Honour the server's pacing, but never less than a short
                    // floor: a `Retry-After: 0` would become a hot loop.
                    Some(d) => d.max(Duration::from_millis(50)),
                    None => self.backoff.next_delay(),
                };
                self.next_attempt_at = now + delay;
                // A retry is expected behaviour, not a fault: report it through
                // metrics (`failures`) rather than the error channel.
                tracing::debug!(%reason, delay_ms = delay.as_millis() as u64, "delivery retry scheduled");
                Ok(())
            }
            SendOutcome::Fatal { reason } => {
                if self.state == DriverState::Halted {
                    return Ok(());
                }
                self.state = DriverState::Halted;
                self.failures = self.failures.saturating_add(1);
                Err(DriverError::Halted(reason))
            }
        }
    }

    /// Operator clearance after fixing credentials: leaves `Halted`.
    pub fn resume(&mut self) {
        self.state = DriverState::Ready;
        self.backoff.reset();
        self.failures = 0;
        self.next_attempt_at = Instant::now();
    }
}

impl Default for Driver {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ob() -> Outbound {
        Outbound {
            body: vec![1, 2, 3],
            spool_segment: 1,
            spool_offset: 0,
            next_segment: 1,
            next_offset: 100,
            events: 5,
        }
    }

    #[test]
    fn ack_resets_backoff_and_clears_failures() {
        let mut d = Driver::new();
        let now = Instant::now();
        for _ in 0..3 {
            let _ = d.record(
                SendOutcome::Retry {
                    reason: "reset".into(),
                    retry_after: None,
                },
                now,
            );
        }
        assert_eq!(d.failures(), 3);
        d.record(SendOutcome::Acked, now).unwrap();
        assert_eq!(d.failures(), 0);
        assert_eq!(d.state(), DriverState::Ready);
        assert!(d.ready_at(now));
    }

    #[test]
    fn retry_schedules_a_future_attempt() {
        let mut d = Driver::new();
        let now = Instant::now();
        d.record(
            SendOutcome::Retry {
                reason: "eof".into(),
                retry_after: None,
            },
            now,
        )
        .unwrap();
        assert_eq!(d.state(), DriverState::Backoff);
        assert!(!d.ready_at(now), "must not be immediately ready");
    }

    #[test]
    fn server_retry_after_is_honoured_but_floored() {
        let mut d = Driver::new();
        let now = Instant::now();
        d.record(
            SendOutcome::Retry {
                reason: "rate limited".into(),
                retry_after: Some(Duration::ZERO),
            },
            now,
        )
        .unwrap();
        // A zero Retry-After must not become a hot loop.
        assert!(!d.ready_at(now));
    }

    #[test]
    fn fatal_error_halts_and_is_reported_once() {
        let mut d = Driver::new();
        let now = Instant::now();
        let err = d
            .record(
                SendOutcome::Fatal {
                    reason: "token revoked".into(),
                },
                now,
            )
            .unwrap_err();
        assert!(err.to_string().contains("token revoked"));
        assert_eq!(d.state(), DriverState::Halted);
        // Subsequent fatals are silent, so the log does not flood.
        assert!(d
            .record(
                SendOutcome::Fatal {
                    reason: "token revoked".into()
                },
                now
            )
            .is_ok());
        // And a halted driver never becomes ready by itself.
        assert!(!d.ready_at(now + Duration::from_secs(3600)));
    }

    #[test]
    fn resume_clears_halted_state() {
        let mut d = Driver::new();
        d.record(
            SendOutcome::Fatal {
                reason: "bad cert".into(),
            },
            Instant::now(),
        )
        .unwrap_err();
        d.resume();
        assert_eq!(d.state(), DriverState::Ready);
        assert!(d.ready_at(Instant::now()));
    }

    #[test]
    fn prepare_compresses_the_frame() {
        let d = Driver::new();
        let frame = vec![b'a'; 10_000];
        let out = d.prepare(&frame, 10, 1, 0, 1, 10_000);
        assert!(out.body.len() < frame.len());
        assert_eq!(out.events, 10);
        assert_eq!(crate::compress::decompress(&out.body).unwrap(), frame);
    }

    #[test]
    fn outbound_carries_spool_positions() {
        let d = Driver::new();
        let out = d.prepare(b"x", 1, 7, 42, 7, 100);
        assert_eq!(out.spool_segment, 7);
        assert_eq!(out.spool_offset, 42);
        assert_eq!(out.next_offset, 100);
        assert_eq!(ob().events, 5);
    }
}
