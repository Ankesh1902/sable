//! The forwarder's event model and its wire encoding.
//!
//! An [`Event`] is what an input produces and what the spool stores. It carries
//! only what the indexer cannot derive: the raw line(s), the source metadata,
//! and a timestamp when the input could determine one. Field extraction is
//! schema-on-read and happens on the indexer, never here — see
//! `docs/phase1/01-architecture.md` §2 (design invariant I4).

/// Milliseconds since the Unix epoch, UTC.
pub type Millis = i64;

/// A single log event as captured by an input.
///
/// `time_ms` is `None` when the input cannot determine a timestamp (e.g. a raw
/// line with no parseable prefix). The spool stamps it at append time in that
/// case and sets [`crate::flags::TIME_SYNTHESIZED`] on the envelope, so the
/// indexer never has to guess whether a timestamp was observed or invented.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub time_ms: Millis,
    pub host: String,
    pub source: String,
    pub sourcetype: String,
    pub raw: Vec<u8>,
    pub flags: u8,
}

impl Event {
    #[must_use]
    pub fn new(
        time_ms: Millis,
        host: impl Into<String>,
        source: impl Into<String>,
        sourcetype: impl Into<String>,
        raw: Vec<u8>,
    ) -> Self {
        Self {
            time_ms,
            host: host.into(),
            source: source.into(),
            sourcetype: sourcetype.into(),
            raw,
            flags: 0,
        }
    }

    /// Truncates `raw` to [`crate::MAX_EVENT_BYTES`] and records the fact.
    /// Truncation happens on a UTF-8 boundary so the payload stays valid text.
    pub fn truncate_to_limit(&mut self) -> bool {
        let limit = crate::MAX_EVENT_BYTES;
        if self.raw.len() <= limit {
            return false;
        }
        let mut cut = limit;
        while cut > 0 && (self.raw[cut] & 0xC0) == 0x80 {
            cut -= 1;
        }
        self.raw.truncate(cut);
        self.flags |= crate::flags::TRUNCATED;
        true
    }
}

/// Current wall clock in epoch milliseconds.
///
/// Deliberately not `SystemTime::now().duration_since(UNIX_EPOCH).unwrap()`:
/// a forwarder running on a host with a bogus clock (pre-1970 RTC) must not
/// panic in a hot path.
#[must_use]
pub fn now_ms() -> Millis {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => d.as_millis().min(i64::MAX as u128) as i64,
        Err(e) => -(e.duration().as_millis().min(i64::MAX as u128) as i64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_respects_utf8_boundary() {
        let mut e = Event::new(0, "h", "s", "st", Vec::new());
        // Build a buffer just over the limit where the boundary splits a
        // multi-byte character.
        let mut raw = vec![b'a'; crate::MAX_EVENT_BYTES - 1];
        raw.extend_from_slice("é".as_bytes()); // 2 bytes, straddles the limit
        raw.push(b'z');
        e.raw = raw;
        assert!(e.truncate_to_limit());
        assert!(e.raw.len() <= crate::MAX_EVENT_BYTES);
        assert_eq!(e.flags & crate::flags::TRUNCATED, crate::flags::TRUNCATED);
        // must remain valid UTF-8
        std::str::from_utf8(&e.raw).expect("truncation broke UTF-8");
    }

    #[test]
    fn no_truncation_under_limit() {
        let mut e = Event::new(0, "h", "s", "st", b"small".to_vec());
        assert!(!e.truncate_to_limit());
        assert_eq!(e.flags, 0);
    }

    #[test]
    fn now_is_after_2024() {
        // 2024-01-01T00:00:00Z
        assert!(now_ms() > 1_704_067_200_000);
    }
}
