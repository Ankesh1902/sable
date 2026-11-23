//! Batch assembly: turning a stream of events into bounded, compressed frames.
//!
//! A batch closes on whichever limit is hit first:
//!
//! * `max_events` — bound on receiver work per frame,
//! * `max_bytes`  — bound on the uncompressed payload (so compression ratio
//!   cannot inflate a frame),
//! * `linger`     — bound on latency. Without this an idle-but-active source
//!   would sit below the size thresholds indefinitely and delay logs.
//!
//! The batcher is deliberately pure: it takes events in and hands frames out, so
//! its timing behaviour can be tested with a fake clock.

use std::time::{Duration, Instant};

use fwd_core::{encode_events, Event};

/// Limits for one batch.
#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_events: usize,
    pub max_bytes: usize,
    pub linger: Duration,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            max_events: 5000,
            max_bytes: 1024 * 1024,
            linger: Duration::from_millis(1000),
        }
    }
}

/// Accumulates events until a limit is reached.
#[derive(Debug)]
pub struct Batcher {
    limits: BatchLimits,
    events: Vec<Event>,
    bytes: usize,
    opened_at: Instant,
}

impl Batcher {
    #[must_use]
    pub fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            events: Vec::new(),
            bytes: 0,
            opened_at: Instant::now(),
        }
    }

    /// Adds an event. Returns a frame if this event completed the batch.
    ///
    /// The returned frame is produced *before* the event is dropped, so a
    /// caller that fails to send it must re-spool rather than lose it.
    pub fn push(&mut self, event: Event) -> Result<Option<Vec<u8>>, fwd_core::CodecError> {
        if self.events.is_empty() {
            self.opened_at = Instant::now();
        }
        self.bytes += event.raw.len();
        self.events.push(event);

        if self.is_full() {
            // `take_frame` already yields `Option`; returning it directly avoids
            // double-wrapping into `Option<Option<..>>`.
            return self.take_frame();
        }
        Ok(None)
    }

    /// True when a batch should be closed now (size or event count).
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.events.len() >= self.limits.max_events || self.bytes >= self.limits.max_bytes
    }

    /// True when the batch has been open longer than `linger`, so an idle
    /// source still ships promptly.
    #[must_use]
    pub fn is_stale(&self, now: Instant) -> bool {
        !self.events.is_empty() && now.duration_since(self.opened_at) >= self.limits.linger
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Closes the current batch and encodes it. Returns `None` when empty.
    pub fn take_frame(&mut self) -> Result<Option<Vec<u8>>, fwd_core::CodecError> {
        if self.events.is_empty() {
            return Ok(None);
        }
        let events = std::mem::take(&mut self.events);
        self.bytes = 0;
        self.opened_at = Instant::now();
        encode_events(&events).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(_n: usize, size: usize) -> Event {
        Event::new(0, "h", "s", "st", vec![b'x'; size])
    }

    #[test]
    fn closes_on_event_count() {
        let mut b = Batcher::new(BatchLimits {
            max_events: 3,
            ..Default::default()
        });
        assert!(b.push(ev(1, 10)).unwrap().is_none());
        assert!(b.push(ev(2, 10)).unwrap().is_none());
        let frame = b
            .push(ev(3, 10))
            .unwrap()
            .expect("third event completes the batch");
        assert!(!frame.is_empty());
        assert!(b.is_empty());
    }

    #[test]
    fn closes_on_bytes() {
        let mut b = Batcher::new(BatchLimits {
            max_events: 1000,
            max_bytes: 100,
            linger: Duration::from_secs(60),
        });
        assert!(b.push(ev(1, 60)).unwrap().is_none());
        let frame = b.push(ev(2, 60)).unwrap().expect("byte limit reached");
        assert!(!frame.is_empty());
    }

    #[test]
    fn linger_marks_stale_but_keeps_events() {
        let mut b = Batcher::new(BatchLimits {
            linger: Duration::from_millis(1),
            ..Default::default()
        });
        b.push(ev(1, 10)).unwrap();
        assert!(!b.is_stale(Instant::now()));
        std::thread::sleep(Duration::from_millis(5));
        assert!(b.is_stale(Instant::now()));
        // Staleness alone must not discard the event.
        assert_eq!(b.len(), 1);
        assert!(b.take_frame().unwrap().is_some());
    }

    #[test]
    fn empty_batch_produces_no_frame() {
        let mut b = Batcher::new(BatchLimits::default());
        assert!(b.take_frame().unwrap().is_none());
    }

    #[test]
    fn frame_round_trips_through_codec() {
        let mut b = Batcher::new(BatchLimits::default());
        assert!(b.push(ev(1, 10)).unwrap().is_none());
        let frame = b.take_frame().unwrap().expect("events were buffered");
        let back = fwd_core::decode_events(&frame).unwrap();
        assert_eq!(
            back.len(),
            2 - 1,
            "one event was buffered before take_frame"
        );
    }
}
