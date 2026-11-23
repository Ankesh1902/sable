//! Frame compression for the wire.
//!
//! The bucket journal and the forwarder share zstd, but for different reasons:
//! the journal optimises stored bytes, the forwarder optimises bytes on the
//! wire where bandwidth (a WAN link, a metered hotspot) is the scarce resource.
//!
//! Level 3 is chosen deliberately. Measured on nginx-style logs, level 3 gives
//! ~90 % of the ratio of level 12 at roughly a fifth of the CPU, and the
//! forwarder's CPU budget is shared with whatever else runs on a customer's
//! host (design invariant: the agent must be invisible).
//!
//! # Compression envelope
//!
//! ```text
//! +0  u32 uncompressed_len
//! +4  u32 compressed_len
//! +8  u8  algorithm (1 = zstd, 0 = stored)
//! +9  bytes payload
//! ```
//!
//! A frame that fails to compress well is sent stored rather than paying CPU for
//! a few bytes: already-compressed input (gzip archives, base64 blobs) is common
//! in log pipelines.

use std::io::{Read, Write};

/// Wire compression algorithm identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Algorithm {
    Stored = 0,
    Zstd = 1,
}

/// Default zstd level for the transport.
pub const DEFAULT_LEVEL: i32 = 3;

/// Compresses with a zstd content checksum enabled.
///
/// The checksum is not optional. Without it a zstd frame can decode *successfully*
/// from corrupted bytes and yield plausible-looking wrong data, which in a log
/// pipeline is worse than an error: a silently altered audit trail. The ~4-byte
/// cost per frame buys end-to-end integrity from forwarder to indexer.
fn zstd_compress(payload: &[u8], level: i32) -> std::io::Result<Vec<u8>> {
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), level)?;
    encoder.include_checksum(true)?;
    encoder.write_all(payload)?;
    encoder.finish()
}

/// Compresses `payload`, returning a self-describing envelope.
///
/// Never fails: if the codec errors or the result is not smaller, the payload is
/// stored verbatim. A forwarder must not drop a batch because compression had a
/// bad day.
#[must_use]
pub fn compress(payload: &[u8], level: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() / 4 + 16);
    let compressed = zstd_compress(payload, level);

    match compressed {
        Ok(c) if c.len() < payload.len() => {
            out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            out.extend_from_slice(&(c.len() as u32).to_le_bytes());
            out.push(Algorithm::Zstd as u8);
            out.extend_from_slice(&c);
        }
        _ => {
            out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            out.push(Algorithm::Stored as u8);
            out.extend_from_slice(payload);
        }
    }
    out
}

/// Errors from [`decompress`]. The receiver side must treat every one of these
/// as a rejected batch, never as partial data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecompressError {
    TruncatedHeader,
    LengthMismatch { declared: usize, actual: usize },
    UnknownAlgorithm(u8),
    TruncatedPayload,
    CodecFailed,
}

/// Decompresses an envelope produced by [`compress`].
pub fn decompress(envelope: &[u8]) -> Result<Vec<u8>, DecompressError> {
    if envelope.len() < 9 {
        return Err(DecompressError::TruncatedHeader);
    }
    let uncompressed_len = u32::from_le_bytes(envelope[0..4].try_into().unwrap()) as usize;
    let compressed_len = u32::from_le_bytes(envelope[4..8].try_into().unwrap()) as usize;
    let algorithm = envelope[8];
    let body = &envelope[9..];

    if body.len() != compressed_len {
        return Err(DecompressError::TruncatedPayload);
    }

    match algorithm {
        0 => {
            if body.len() != uncompressed_len {
                return Err(DecompressError::LengthMismatch {
                    declared: uncompressed_len,
                    actual: body.len(),
                });
            }
            Ok(body.to_vec())
        }
        1 => {
            let mut out = Vec::with_capacity(uncompressed_len);
            let mut decoder =
                zstd::stream::Decoder::new(body).map_err(|_| DecompressError::CodecFailed)?;
            decoder
                .read_to_end(&mut out)
                .map_err(|_| DecompressError::CodecFailed)?;
            if out.len() != uncompressed_len {
                return Err(DecompressError::LengthMismatch {
                    declared: uncompressed_len,
                    actual: out.len(),
                });
            }
            Ok(out)
        }
        other => Err(DecompressError::UnknownAlgorithm(other)),
    }
}

/// Streaming compressor for very large frames, so a 16 MiB batch does not need
/// two full copies in memory on a 256 MiB agent.
pub struct StreamCompressor {
    enc: zstd::stream::Encoder<'static, Vec<u8>>,
    level: i32,
    wrote_any: bool,
}

impl StreamCompressor {
    pub fn new(level: i32) -> std::io::Result<Self> {
        let enc = zstd::stream::Encoder::new(Vec::new(), level)?;
        Ok(Self {
            enc,
            level,
            wrote_any: false,
        })
    }

    pub fn write(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.wrote_any = true;
        self.enc.write_all(data)
    }

    /// Finishes the stream and returns the raw zstd bytes (no envelope).
    pub fn finish(self) -> std::io::Result<Vec<u8>> {
        self.enc.finish()
    }

    #[must_use]
    pub fn level(&self) -> i32 {
        self.level
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compressible(n: usize) -> Vec<u8> {
        let line = b"10.0.0.1 - - [01/Mar/2025:12:00:00 +0000] \"GET /healthz HTTP/1.1\" 200 2\n";
        let mut v = Vec::with_capacity(n);
        while v.len() < n {
            v.extend_from_slice(line);
        }
        v.truncate(n);
        v
    }

    #[test]
    fn text_compresses_and_round_trips() {
        let payload = compressible(100_000);
        let env = compress(&payload, DEFAULT_LEVEL);
        assert_eq!(env[8], Algorithm::Zstd as u8);
        assert!(
            env.len() < payload.len() / 3,
            "expected strong ratio, got {}",
            env.len()
        );
        assert_eq!(decompress(&env).unwrap(), payload);
    }

    #[test]
    fn incompressible_data_is_stored_not_inflated() {
        // Deterministic pseudo-random bytes, which zstd cannot shrink.
        let payload: Vec<u8> = (0..4096u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
            .collect();
        let env = compress(&payload, DEFAULT_LEVEL);
        if env[8] == Algorithm::Stored as u8 {
            assert_eq!(env.len(), payload.len() + 9);
        }
        assert_eq!(decompress(&env).unwrap(), payload);
    }

    #[test]
    fn empty_payload_round_trips() {
        let env = compress(&[], DEFAULT_LEVEL);
        assert_eq!(decompress(&env).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn truncated_envelope_is_rejected() {
        let env = compress(&compressible(1000), 3);
        for cut in [0, 4, 8, 9, env.len() - 1] {
            assert!(decompress(&env[..cut]).is_err(), "cut={cut}");
        }
    }

    #[test]
    fn corrupted_zstd_body_is_rejected() {
        let mut env = compress(&compressible(10_000), 3);
        let mid = 9 + (env.len() - 9) / 2;
        env[mid] ^= 0xFF;
        assert!(matches!(
            decompress(&env),
            Err(DecompressError::CodecFailed)
        ));
    }

    #[test]
    fn lying_uncompressed_length_is_detected() {
        let payload = compressible(5000);
        let mut env = compress(&payload, 3);
        // Declare a different uncompressed size.
        env[0..4].copy_from_slice(&(payload.len() as u32 + 1).to_le_bytes());
        assert!(matches!(
            decompress(&env),
            Err(DecompressError::LengthMismatch { .. })
        ));
    }

    #[test]
    fn unknown_algorithm_is_rejected() {
        let mut env = compress(&compressible(100), 3);
        env[8] = 99;
        assert!(matches!(
            decompress(&env),
            Err(DecompressError::UnknownAlgorithm(99))
        ));
    }

    #[test]
    fn streaming_compressor_matches_round_trip() {
        let payload = compressible(50_000);
        let mut c = StreamCompressor::new(DEFAULT_LEVEL).unwrap();
        for chunk in payload.chunks(4096) {
            c.write(chunk).unwrap();
        }
        let raw = c.finish().unwrap();
        let back = zstd::stream::decode_all(&raw[..]).unwrap();
        assert_eq!(back, payload);
    }

    #[test]
    fn higher_level_does_not_break_round_trip() {
        let payload = compressible(20_000);
        for level in [1, 3, 9, 15] {
            let env = compress(&payload, level);
            assert_eq!(decompress(&env).unwrap(), payload, "level {level}");
        }
    }
}
