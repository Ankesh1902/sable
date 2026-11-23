//! The ack watermark: which spool byte the server has confirmed.
//!
//! Stored as a fixed-size, checksummed record and replaced atomically (write to
//! `checkpoint.tmp`, fsync, rename) so a crash cannot leave a half-written
//! watermark that would either replay everything or skip unacked data.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use fwd_core::crc32c;
use thiserror::Error;

const MAGIC: [u8; 4] = *b"SBLK";
const VERSION: u16 = 1;
/// magic(4) + version(2) + reserved(2) + segment_seq(8) + offset(8) + unix_secs(8) + crc(4)
const LEN: usize = 36;

#[derive(Debug, Error)]
pub enum CheckpointError {
    #[error("checkpoint I/O at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("corrupt checkpoint: {0}")]
    Corrupt(String),
}

/// Position of the oldest unacknowledged record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct Checkpoint {
    /// Segment number that contains the first unacked record.
    pub segment_seq: u64,
    /// Byte offset within that segment.
    pub offset: u64,
}

impl Checkpoint {
    #[must_use]
    pub fn new(segment_seq: u64, offset: u64) -> Self {
        Self {
            segment_seq,
            offset,
        }
    }

    fn encode(&self) -> [u8; LEN] {
        let mut b = [0u8; LEN];
        b[0..4].copy_from_slice(&MAGIC);
        b[4..6].copy_from_slice(&VERSION.to_le_bytes());
        // reserved
        b[8..16].copy_from_slice(&self.segment_seq.to_le_bytes());
        b[16..24].copy_from_slice(&self.offset.to_le_bytes());
        b[24..32].copy_from_slice(&crate::unix_now().to_le_bytes());
        let crc = crc32c(&b[0..32]);
        b[32..36].copy_from_slice(&crc.to_le_bytes());
        b
    }

    fn decode(b: &[u8]) -> Result<Self, CheckpointError> {
        if b.len() != LEN {
            return Err(CheckpointError::Corrupt(format!(
                "expected {LEN} bytes, got {}",
                b.len()
            )));
        }
        if b[0..4] != MAGIC {
            return Err(CheckpointError::Corrupt("bad magic".into()));
        }
        let version = u16::from_le_bytes([b[4], b[5]]);
        if version != VERSION {
            return Err(CheckpointError::Corrupt(format!(
                "unsupported version {version}"
            )));
        }
        let want = u32::from_le_bytes(b[32..36].try_into().unwrap_or([0; 4]));
        if crc32c(&b[0..32]) != want {
            return Err(CheckpointError::Corrupt("checksum mismatch".into()));
        }
        Ok(Self {
            segment_seq: u64::from_le_bytes(b[8..16].try_into().unwrap_or([0; 8])),
            offset: u64::from_le_bytes(b[16..24].try_into().unwrap_or([0; 8])),
        })
    }

    fn path(dir: &Path) -> PathBuf {
        dir.join("checkpoint")
    }

    /// Loads the checkpoint, defaulting to the origin when the file is absent.
    ///
    /// A *corrupt* checkpoint is an error rather than a silent reset: replaying
    /// from zero is safe (at-least-once) but discarding the watermark could also
    /// mean the spool was tampered with, and an operator should see that.
    pub fn load(dir: &Path) -> Result<Self, CheckpointError> {
        let p = Self::path(dir);
        match File::open(&p) {
            Ok(mut f) => {
                let mut buf = Vec::with_capacity(LEN);
                f.read_to_end(&mut buf)
                    .map_err(|source| CheckpointError::Io {
                        path: p.clone(),
                        source,
                    })?;
                Self::decode(&buf)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(source) => Err(CheckpointError::Io { path: p, source }),
        }
    }

    /// Atomically replaces the checkpoint.
    pub fn store(&self, dir: &Path) -> Result<(), CheckpointError> {
        let final_path = Self::path(dir);
        let tmp = dir.join("checkpoint.tmp");
        let bytes = self.encode();
        {
            let mut f = File::create(&tmp).map_err(|source| CheckpointError::Io {
                path: tmp.clone(),
                source,
            })?;
            f.write_all(&bytes).map_err(|source| CheckpointError::Io {
                path: tmp.clone(),
                source,
            })?;
            f.sync_all().map_err(|source| CheckpointError::Io {
                path: tmp.clone(),
                source,
            })?;
        }
        fs::rename(&tmp, &final_path).map_err(|source| CheckpointError::Io {
            path: final_path.clone(),
            source,
        })?;
        // Durability of the rename itself.
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let cp = Checkpoint::new(42, 1024);
        cp.store(dir.path()).unwrap();
        assert_eq!(Checkpoint::load(dir.path()).unwrap(), cp);
    }

    #[test]
    fn missing_file_is_origin() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(Checkpoint::load(dir.path()).unwrap(), Checkpoint::default());
    }

    #[test]
    fn bit_flip_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        Checkpoint::new(7, 99).store(dir.path()).unwrap();
        let p = Checkpoint::path(dir.path());
        let mut b = fs::read(&p).unwrap();
        b[10] ^= 0xFF;
        fs::write(&p, b).unwrap();
        assert!(matches!(
            Checkpoint::load(dir.path()),
            Err(CheckpointError::Corrupt(_))
        ));
    }

    #[test]
    fn truncation_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        Checkpoint::new(7, 99).store(dir.path()).unwrap();
        let p = Checkpoint::path(dir.path());
        fs::write(&p, b"SBLK").unwrap();
        assert!(Checkpoint::load(dir.path()).is_err());
    }
}
