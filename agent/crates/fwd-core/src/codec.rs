//! Wire encoding for a batch of events, shared by the spool segment format and
//! the gRPC transport.
//!
//! # Frame layout
//!
//! ```text
//! offset  size  field
//!      0     4  magic  "SBLF" (little-endian u32)
//!      4     2  codec version
//!      6     2  flags            reserved, must be 0
//!      8     4  event_count
//!     12     4  payload_len      uncompressed payload length
//!     16     4  crc32c           over the payload only
//!     20     n  payload
//! ```
//!
//! # Payload layout
//!
//! ```text
//! u16  string_count
//! repeat string_count:  u16 len, bytes      (UTF-8)
//! repeat event_count:
//!     i64  time_ms
//!     u8   flags
//!     u16  host_ref          index into the string table
//!     u16  source_ref
//!     u16  sourcetype_ref
//!     u32  raw_len
//!     bytes[raw_len] raw
//! ```
//!
//! The string table is what keeps a batch of 1 000 lines from one web server
//! from repeating `host`/`source`/`sourcetype` 1 000 times; on real nginx logs
//! that is roughly a 25 % reduction before zstd even runs.
//!
//! Every length is bounds-checked against the remaining input before use, so a
//! corrupt or hostile frame is rejected rather than causing an allocation or a
//! panic. The decoder never trusts `payload_len` to size an allocation larger
//! than the input itself.

use crate::crc::crc32c;
use crate::error::CodecError;
use crate::event::Event;
use crate::MAX_EVENT_BYTES;

/// Increment when the payload layout changes incompatibly.
pub const CODEC_VERSION: u16 = 1;

const MAGIC: u32 = u32::from_le_bytes(*b"SBLF");
const HEADER_LEN: usize = 20;

/// Hard ceiling on events per frame. Matches the batcher's upper bound so a
/// frame can never describe more work than the receiver budgeted for.
pub const MAX_EVENTS_PER_FRAME: usize = 8192;

/// Hard ceiling on a whole frame, enforced before allocating.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Encodes events into a single frame.
///
/// Returns [`CodecError::TooManyEvents`] if `events` exceeds
/// [`MAX_EVENTS_PER_FRAME`] and [`CodecError::EventTooLarge`] if any raw payload
/// exceeds [`MAX_EVENT_BYTES`]; callers should let the input layer truncate
/// rather than discover the limit here.
pub fn encode_events(events: &[Event]) -> Result<Vec<u8>, CodecError> {
    if events.len() > MAX_EVENTS_PER_FRAME {
        return Err(CodecError::TooManyEvents(
            events.len(),
            MAX_EVENTS_PER_FRAME,
        ));
    }
    for e in events {
        if e.raw.len() > MAX_EVENT_BYTES {
            return Err(CodecError::EventTooLarge);
        }
    }

    let mut strings: Vec<&str> = Vec::new();
    let mut refs: Vec<(u16, u16, u16)> = Vec::with_capacity(events.len());

    for e in events {
        let h = intern(&mut strings, &e.host);
        let s = intern(&mut strings, &e.source);
        let t = intern(&mut strings, &e.sourcetype);
        refs.push((h, s, t));
    }

    // Upper bound estimate; exact size is not needed because we push into a Vec.
    let mut payload = Vec::with_capacity(64 + events.len() * 48);

    let nstr = u16::try_from(strings.len())
        .map_err(|_| CodecError::Malformed("string table too large"))?;
    payload.extend_from_slice(&nstr.to_le_bytes());
    for s in &strings {
        let len = u16::try_from(s.len()).map_err(|_| CodecError::Malformed("string too long"))?;
        payload.extend_from_slice(&len.to_le_bytes());
        payload.extend_from_slice(s.as_bytes());
    }

    for (e, (h, s, t)) in events.iter().zip(refs.iter()) {
        payload.extend_from_slice(&e.time_ms.to_le_bytes());
        payload.push(e.flags);
        payload.extend_from_slice(&h.to_le_bytes());
        payload.extend_from_slice(&s.to_le_bytes());
        payload.extend_from_slice(&t.to_le_bytes());
        let raw_len = u32::try_from(e.raw.len()).map_err(|_| CodecError::EventTooLarge)?;
        payload.extend_from_slice(&raw_len.to_le_bytes());
        payload.extend_from_slice(&e.raw);
    }

    let count =
        u32::try_from(events.len()).map_err(|_| CodecError::Malformed("too many events"))?;
    let payload_len =
        u32::try_from(payload.len()).map_err(|_| CodecError::Malformed("frame too large"))?;

    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&CODEC_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&crc32c(&payload).to_le_bytes());
    out.extend_from_slice(&payload);

    if out.len() > MAX_FRAME_BYTES {
        return Err(CodecError::Malformed("frame exceeds MAX_FRAME_BYTES"));
    }
    Ok(out)
}

fn intern<'a>(strings: &mut Vec<&'a str>, s: &'a str) -> u16 {
    if let Some(pos) = strings.iter().position(|x| *x == s) {
        return u16::try_from(pos).unwrap_or(u16::MAX);
    }
    let idx = strings.len();
    strings.push(s);
    u16::try_from(idx).unwrap_or(u16::MAX)
}

/// Decodes a frame produced by [`encode_events`].
///
/// Performs bounds checks on every field and verifies the payload checksum
/// before parsing it, so a truncated or corrupted frame is reported as such and
/// never partially decoded.
pub fn decode_events(frame: &[u8]) -> Result<Vec<Event>, CodecError> {
    if frame.len() < HEADER_LEN {
        return Err(CodecError::Truncated {
            needed: HEADER_LEN,
            had: frame.len(),
        });
    }
    let magic = read_u32(frame, 0)?;
    if magic != MAGIC {
        return Err(CodecError::BadMagic {
            expected: MAGIC,
            got: magic,
        });
    }
    let version = read_u16(frame, 4)?;
    if version != CODEC_VERSION {
        return Err(CodecError::UnsupportedVersion(version));
    }
    let count = read_u32(frame, 8)? as usize;
    if count > MAX_EVENTS_PER_FRAME {
        return Err(CodecError::TooManyEvents(count, MAX_EVENTS_PER_FRAME));
    }
    let payload_len = read_u32(frame, 12)? as usize;
    let declared_crc = read_u32(frame, 16)?;

    let payload = &frame[HEADER_LEN..];
    // The declared length must match exactly: a trailing partial record would
    // mean the writer crashed mid-frame, which the spool handles by truncation.
    if payload.len() != payload_len {
        return Err(CodecError::Truncated {
            needed: payload_len,
            had: payload.len(),
        });
    }
    let computed = crc32c(payload);
    if computed != declared_crc {
        return Err(CodecError::Checksum {
            declared: declared_crc,
            computed,
        });
    }

    let mut cur = Cursor::new(payload);

    let nstr = cur.u16()? as usize;
    // A single string cannot be longer than the payload; guard the loop.
    if nstr > payload.len() {
        return Err(CodecError::Malformed("string count exceeds payload"));
    }
    let mut strings: Vec<&str> = Vec::with_capacity(nstr.min(1024));
    for _ in 0..nstr {
        let len = cur.u16()? as usize;
        let bytes = cur.take(len)?;
        let s =
            std::str::from_utf8(bytes).map_err(|_| CodecError::Malformed("string is not UTF-8"))?;
        strings.push(s);
    }

    let mut events = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let time_ms = cur.i64()?;
        let flags = cur.u8()?;
        let h = cur.u16()? as usize;
        let s = cur.u16()? as usize;
        let t = cur.u16()? as usize;
        let raw_len = cur.u32()? as usize;
        if raw_len > MAX_EVENT_BYTES {
            return Err(CodecError::EventTooLarge);
        }
        let raw = cur.take(raw_len)?.to_vec();
        events.push(Event {
            time_ms,
            host: lookup(&strings, h)?.to_owned(),
            source: lookup(&strings, s)?.to_owned(),
            sourcetype: lookup(&strings, t)?.to_owned(),
            raw,
            flags,
        });
    }

    if !cur.is_empty() {
        return Err(CodecError::Malformed("trailing bytes after last event"));
    }
    Ok(events)
}

fn lookup<'a>(strings: &[&'a str], idx: usize) -> Result<&'a str, CodecError> {
    strings
        .get(idx)
        .copied()
        .ok_or(CodecError::Malformed("string reference out of range"))
}

fn read_u16(buf: &[u8], at: usize) -> Result<u16, CodecError> {
    buf.get(at..at + 2)
        .and_then(|s| s.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or(CodecError::Truncated {
            needed: at + 2,
            had: buf.len(),
        })
}

fn read_u32(buf: &[u8], at: usize) -> Result<u32, CodecError> {
    buf.get(at..at + 4)
        .and_then(|s| s.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or(CodecError::Truncated {
            needed: at + 4,
            had: buf.len(),
        })
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn is_empty(&self) -> bool {
        self.pos == self.buf.len()
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], CodecError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or(CodecError::Malformed("length overflow"))?;
        let slice = self.buf.get(self.pos..end).ok_or(CodecError::Truncated {
            needed: end,
            had: self.buf.len(),
        })?;
        self.pos = end;
        Ok(slice)
    }
    fn u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, CodecError> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().unwrap_or([0; 2]),
        ))
    }
    fn u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().unwrap_or([0; 4]),
        ))
    }
    fn i64(&mut self) -> Result<i64, CodecError> {
        Ok(i64::from_le_bytes(
            self.take(8)?.try_into().unwrap_or([0; 8]),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flags;

    fn sample(n: usize) -> Vec<Event> {
        (0..n)
            .map(|i| {
                let mut e = Event::new(
                    1_700_000_000_000 + i as i64,
                    if i % 2 == 0 { "web-01" } else { "web-02" },
                    "/var/log/nginx/access.log",
                    "access_combined",
                    format!("10.0.0.{} - - [x] \"GET /{} HTTP/1.1\" 200 123", i % 255, i)
                        .into_bytes(),
                );
                if i == 3 {
                    e.flags = flags::TRUNCATED;
                }
                e
            })
            .collect()
    }

    #[test]
    fn round_trip_preserves_everything() {
        let events = sample(500);
        let frame = encode_events(&events).expect("encode");
        let back = decode_events(&frame).expect("decode");
        assert_eq!(events, back);
    }

    #[test]
    fn empty_batch_round_trips() {
        let frame = encode_events(&[]).expect("encode");
        assert_eq!(decode_events(&frame).expect("decode").len(), 0);
    }

    #[test]
    fn string_table_deduplicates() {
        let events = sample(100);
        let frame = encode_events(&events).expect("encode");
        let nstr = u16::from_le_bytes([frame[HEADER_LEN], frame[HEADER_LEN + 1]]);
        // host(2) + source(1) + sourcetype(1)
        assert_eq!(
            nstr, 4,
            "expected the string table to hold exactly 4 unique values"
        );
    }

    #[test]
    fn bit_flip_is_detected() {
        let mut frame = encode_events(&sample(20)).expect("encode");
        let mid = frame.len() / 2;
        frame[mid] ^= 0x01;
        match decode_events(&frame) {
            Err(CodecError::Checksum { .. }) => {}
            other => panic!("expected checksum error, got {other:?}"),
        }
    }

    #[test]
    fn truncated_frame_is_rejected() {
        let frame = encode_events(&sample(20)).expect("encode");
        for cut in [0, 1, 19, 20, frame.len() - 1] {
            assert!(
                decode_events(&frame[..cut]).is_err(),
                "cut={cut} should fail"
            );
        }
    }

    #[test]
    fn trailing_bytes_are_rejected() {
        let mut frame = encode_events(&sample(5)).expect("encode");
        // Append a byte and fix the declared payload length + checksum so only
        // the "trailing bytes" rule can catch it.
        let payload_start = HEADER_LEN;
        frame.push(0);
        let plen = (frame.len() - payload_start) as u32;
        frame[12..16].copy_from_slice(&plen.to_le_bytes());
        let crc = crc32c(&frame[payload_start..]);
        frame[16..20].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_events(&frame).is_err());
    }

    #[test]
    fn wrong_version_is_rejected() {
        let mut frame = encode_events(&sample(2)).expect("encode");
        frame[4..6].copy_from_slice(&99u16.to_le_bytes());
        assert!(matches!(
            decode_events(&frame),
            Err(CodecError::UnsupportedVersion(99))
        ));
    }

    #[test]
    fn too_many_events_is_rejected() {
        let events = sample(MAX_EVENTS_PER_FRAME + 1);
        assert!(matches!(
            encode_events(&events),
            Err(CodecError::TooManyEvents(..))
        ));
    }

    #[test]
    fn oversized_event_is_rejected_by_encoder() {
        let mut e = Event::new(0, "h", "s", "st", vec![0u8; MAX_EVENT_BYTES + 1]);
        e.flags = 0;
        assert!(matches!(
            encode_events(&[e]),
            Err(CodecError::EventTooLarge)
        ));
    }

    /// A frame with a hostile length field must not allocate or panic.
    #[test]
    fn hostile_length_field_is_contained() {
        let mut frame = encode_events(&sample(1)).expect("encode");
        // Declare a payload length far beyond the buffer.
        frame[12..16].copy_from_slice(&(u32::MAX).to_le_bytes());
        assert!(matches!(
            decode_events(&frame),
            Err(CodecError::Truncated { .. })
        ));
    }
}
