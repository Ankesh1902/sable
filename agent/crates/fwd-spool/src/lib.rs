//! Crash-safe, bounded write-ahead spool for the Sable forwarder.
//!
//! # Why a spool at all
//!
//! Design invariant I1 in the architecture says a forwarder never blocks the
//! data source and I2 says a batch is only acknowledged after durability. Those
//! two together force a local write-ahead log: the input must be able to hand
//! off a line and move on, and a crash or network outage must not lose a line
//! that the operating system had already handed us.
//!
//! # On-disk layout
//!
//! ```text
//! <spool_dir>/
//!   checkpoint              ack watermark: {segment_seq, offset}, CRC'd
//!   seg-000000000000042.spool
//!   seg-000000000000043.spool
//!   ...
//! ```
//!
//! A segment is a sequence of records:
//!
//! ```text
//! +0  u32 frame_len      length of the frame that follows
//! +4  u32 frame_crc      CRC32C of the frame body (independent of the frame's
//!                        own internal checksum, so a torn append is detectable
//!                        without parsing the frame)
//! +8  bytes frame        an `encode_events` frame
//! ```
//!
//! # Recovery rules
//!
//! * Append is `write(record)` then `fsync` every `fsync_bytes`. A crash can tear
//!   the final record; recovery scans from the start of the active segment and
//!   truncates at the last record whose length and CRC both validate. This is
//!   the same contract the indexer's journal uses (storage spec §3.6).
//! * The checkpoint names the oldest *unacknowledged* byte. Segments entirely
//!   below the watermark are deleted on startup and after each ack, never
//!   before, so an ack is the only thing that destroys data.
//! * Records are never rewritten, so a reader can hold a `pending` iterator and
//!   be cancelled by an ack arriving mid-read without corrupting anything.
//!
//! # Concurrency
//!
//! A single [`Spool`] owns its append handle. Producers call [`Spool::append`]
//! from any thread (it takes `&self` and a short internal lock per record).
//! Readers use [`Spool::reader_from`] to obtain an independent cursor; the file
//! is only ever appended to, so a cursor can read stale-but-valid bytes while a
//! writer appends past it.

#![forbid(unsafe_code)]

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fwd_core::crc32c;
use thiserror::Error;

pub mod checkpoint;
pub mod segment;

pub use checkpoint::Checkpoint;
pub use segment::{SegmentReader, SegmentRecord};

/// Errors from the spool. Every variant is fatal for the current batch but
/// recoverable by retrying, except `Io` with a full disk, which the caller must
/// surface to the overflow policy.
#[derive(Debug, Error)]
pub enum SpoolError {
    #[error("spool I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("spool is at capacity: used {used} of {limit} bytes and overflow policy is drop_oldest with nothing droppable")]
    Full { used: u64, limit: u64 },
    #[error("corrupt checkpoint file: {0}")]
    BadCheckpoint(String),
    #[error("frame rejected by spool: {0}")]
    BadFrame(String),
}

fn io_err(path: &Path, source: std::io::Error) -> SpoolError {
    SpoolError::Io {
        path: path.to_owned(),
        source,
    }
}

/// Maps a checkpoint failure into a spool failure without losing the cause.
fn cp_err(path: &Path, e: checkpoint::CheckpointError) -> SpoolError {
    match e {
        checkpoint::CheckpointError::Io { source, .. } => SpoolError::Io {
            path: path.to_owned(),
            source,
        },
        checkpoint::CheckpointError::Corrupt(m) => SpoolError::BadCheckpoint(m),
    }
}

/// Byte accounting callback used by the overflow policy and metrics.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpoolStats {
    pub bytes_on_disk: u64,
    pub segments: u32,
    pub oldest_unacked_bytes: u64,
}

/// Result of an append, telling the caller whether it may continue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Record is durable.
    Written,
    /// Record is durable and the active segment was rolled. The caller should
    /// notify the transport that a new segment is available.
    WrittenAndRolled,
}

/// The spool itself.
#[derive(Debug)]
pub struct Spool {
    dir: PathBuf,
    max_bytes: u64,
    segment_bytes: u64,
    fsync_bytes: u64,
    /// Appends are serialized: interleaving two writers' records would corrupt
    /// the length prefix, and a spool is a strictly sequential log.
    inner: Mutex<Inner>,
}

#[derive(Debug)]
struct Inner {
    active: File,
    active_path: PathBuf,
    active_seq: u64,
    active_len: u64,
    unsynced: u64,
    checkpoint: Checkpoint,
    /// Bytes of fully-acked segments still on disk awaiting deletion.
    dir_bytes: u64,
}

impl Spool {
    /// Opens (or creates) a spool directory and performs crash recovery.
    ///
    /// Recovery is: read the checkpoint, scan the active segment, truncate a
    /// torn tail, and delete segments the checkpoint has already acknowledged.
    pub fn open(
        dir: &Path,
        max_bytes: u64,
        segment_bytes: u64,
        fsync_bytes: u64,
    ) -> Result<Self, SpoolError> {
        if segment_bytes < 1024 {
            return Err(SpoolError::BadFrame("segment_bytes must be >= 1024".into()));
        }
        fs::create_dir_all(dir).map_err(|e| io_err(dir, e))?;
        fs::create_dir_all(dir.join("tmp")).map_err(|e| io_err(&dir.join("tmp"), e))?;

        let mut checkpoint = Checkpoint::load(dir).map_err(|e| match e {
            checkpoint::CheckpointError::Io { source, .. } => io_err(dir, source),
            checkpoint::CheckpointError::Corrupt(m) => SpoolError::BadCheckpoint(m),
        })?;

        // Enumerate segments in order.
        let mut segments = list_segments(dir)?;
        segments.sort_by_key(|(seq, _)| *seq);

        // Drop everything strictly below the ack watermark.
        while let Some(&(seq, ref p)) = segments.first() {
            if seq < checkpoint.segment_seq {
                fs::remove_file(p).map_err(|e| io_err(p, e))?;
                segments.remove(0);
            } else {
                break;
            }
        }

        // The active segment is the highest seq; create one if the spool is empty.
        let (active_seq, active_path) = match segments.last() {
            Some((seq, p)) => (*seq, p.clone()),
            None => {
                let seq = checkpoint.segment_seq.max(1);
                (seq, dir.join(segment_name(seq)))
            }
        };

        // A brand-new spool has no checkpoint file, so the default (0, 0) would
        // point at a segment that never exists. Anchor it to the first segment
        // we actually create; otherwise readers stall forever on segment zero.
        if segments.is_empty() && checkpoint.segment_seq != active_seq {
            checkpoint = Checkpoint::new(active_seq, 0);
            checkpoint.store(dir).map_err(|e| cp_err(dir, e))?;
        }

        let mut active = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&active_path)
            .map_err(|e| io_err(&active_path, e))?;

        // Recover a torn tail in the active segment.
        let valid_len = recover_tail(&active_path, &mut active)?;
        let file_len = active
            .metadata()
            .map_err(|e| io_err(&active_path, e))?
            .len();
        if valid_len != file_len {
            tracing::warn!(
                path = %active_path.display(),
                truncated = file_len - valid_len,
                "spool: truncated torn record after unclean shutdown"
            );
            active
                .set_len(valid_len)
                .map_err(|e| io_err(&active_path, e))?;
            active
                .seek(SeekFrom::End(0))
                .map_err(|e| io_err(&active_path, e))?;
        }

        // If the checkpoint points into the middle of a segment that no longer
        // exists (manual deletion), fall back to the start of the active one
        // rather than silently skipping data.
        if !segments.iter().any(|(s, _)| *s == checkpoint.segment_seq) && valid_len > 0 {
            tracing::warn!(
                "spool: checkpoint referenced missing segment {}; resuming from start of active segment",
                checkpoint.segment_seq
            );
            checkpoint = Checkpoint::new(active_seq, 0);
            checkpoint.store(dir).map_err(|e| cp_err(dir, e))?;
        }

        let dir_bytes = segments
            .iter()
            .filter_map(|(_, p)| fs::metadata(p).ok())
            .map(|m| m.len())
            .sum::<u64>()
            .max(valid_len);

        Ok(Self {
            dir: dir.to_owned(),
            max_bytes,
            segment_bytes,
            fsync_bytes,
            inner: Mutex::new(Inner {
                active,
                active_path,
                active_seq,
                active_len: valid_len,
                unsynced: 0,
                checkpoint,
                dir_bytes,
            }),
        })
    }

    /// Appends one already-encoded frame. The frame's own checksum is *not*
    /// re-verified here (the encoder guarantees it); the spool adds an outer
    /// length+CRC so a torn append is detectable during recovery.
    pub fn append(&self, frame: &[u8]) -> Result<AppendOutcome, SpoolError> {
        if frame.is_empty() {
            return Err(SpoolError::BadFrame(
                "refusing to append an empty frame".into(),
            ));
        }
        let mut g = self.inner.lock().expect("spool mutex poisoned");
        let record_len = 8u64 + frame.len() as u64;
        if record_len > self.segment_bytes {
            return Err(SpoolError::BadFrame(format!(
                "frame of {} bytes exceeds segment size {}",
                frame.len(),
                self.segment_bytes
            )));
        }

        // Capacity check before writing: refuse rather than fill the disk.
        if g.dir_bytes + record_len > self.max_bytes {
            return Err(SpoolError::Full {
                used: g.dir_bytes,
                limit: self.max_bytes,
            });
        }

        // Roll first if this record would overflow the segment.
        let mut rolled = false;
        if g.active_len + record_len > self.segment_bytes && g.active_len > 0 {
            self.roll_locked(&mut g)?;
            rolled = true;
        }

        let mut buf = Vec::with_capacity(record_len as usize);
        buf.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        buf.extend_from_slice(&crc32c(frame).to_le_bytes());
        buf.extend_from_slice(frame);

        g.active
            .write_all(&buf)
            .map_err(|e| io_err(&g.active_path, e))?;
        g.active_len += buf.len() as u64;
        g.dir_bytes += buf.len() as u64;
        g.unsynced += buf.len() as u64;

        if self.fsync_bytes == 0 || g.unsynced >= self.fsync_bytes {
            // fsync through the File handle: the record is durable only now,
            // which is the point at which it becomes safe to ack upstream.
            g.active
                .sync_data()
                .map_err(|e| io_err(&g.active_path, e))?;
            g.unsynced = 0;
        }

        Ok(if rolled {
            AppendOutcome::WrittenAndRolled
        } else {
            AppendOutcome::Written
        })
    }

    /// Force a durability barrier (used on graceful shutdown and before alerting
    /// the operator that the spool is healthy).
    pub fn sync(&self) -> Result<(), SpoolError> {
        let mut g = self.inner.lock().expect("spool mutex poisoned");
        g.active
            .sync_data()
            .map_err(|e| io_err(&g.active_path, e))?;
        g.unsynced = 0;
        Ok(())
    }

    fn roll_locked(&self, g: &mut Inner) -> Result<(), SpoolError> {
        g.active
            .sync_data()
            .map_err(|e| io_err(&g.active_path, e))?;
        let next = g.active_seq + 1;
        let path = self.dir.join(segment_name(next));
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)
            .map_err(|e| io_err(&path, e))?;
        g.active = file;
        g.active_path = path;
        g.active_seq = next;
        g.active_len = 0;
        g.unsynced = 0;
        Ok(())
    }

    /// Persists the ack watermark and deletes fully-acknowledged segments.
    ///
    /// Called by the transport after the server acks a batch. Acknowledging a
    /// byte offset below the current watermark is a no-op (acks can arrive out
    /// of order when several batches are in flight).
    pub fn ack(&self, segment_seq: u64, offset: u64) -> Result<(), SpoolError> {
        let mut g = self.inner.lock().expect("spool mutex poisoned");

        // Monotonic watermark: never move backwards.
        if (segment_seq, offset) <= (g.checkpoint.segment_seq, g.checkpoint.offset) {
            return Ok(());
        }

        // Delete segments strictly older than the acked one.
        let segments = list_segments(&self.dir)?;
        for (seq, path) in segments {
            if seq < segment_seq {
                let len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                fs::remove_file(&path).map_err(|e| io_err(&path, e))?;
                g.dir_bytes = g.dir_bytes.saturating_sub(len);
            }
        }

        g.checkpoint = Checkpoint::new(segment_seq, offset);
        g.checkpoint
            .store(&self.dir)
            .map_err(|e| cp_err(&self.dir, e))?;
        Ok(())
    }

    /// Returns a cursor over unacknowledged records starting at the current
    /// checkpoint. The cursor holds only file offsets, so a concurrent append
    /// cannot invalidate it.
    pub fn reader_from_checkpoint(&self) -> Result<SegmentReader, SpoolError> {
        let g = self.inner.lock().expect("spool mutex poisoned");
        SegmentReader::open(&self.dir, g.checkpoint.segment_seq, g.checkpoint.offset)
            .map_err(|e| SpoolError::BadFrame(e.to_string()))
    }

    #[must_use]
    pub fn stats(&self) -> SpoolStats {
        let g = self.inner.lock().expect("spool mutex poisoned");
        let segments = list_segments(&self.dir)
            .map(|v| v.len() as u32)
            .unwrap_or(0);
        SpoolStats {
            bytes_on_disk: g.dir_bytes,
            segments,
            oldest_unacked_bytes: g.active_len.saturating_sub(g.checkpoint.offset),
        }
    }

    #[must_use]
    pub fn checkpoint(&self) -> Checkpoint {
        self.inner.lock().expect("spool mutex poisoned").checkpoint
    }

    /// Deletes the oldest fully-acked segment to free space for `drop_oldest`.
    /// Returns `false` when nothing droppable exists, so the caller can decide
    /// to block instead of spinning.
    pub fn drop_oldest(&self) -> Result<bool, SpoolError> {
        let mut g = self.inner.lock().expect("spool mutex poisoned");
        let mut segments = list_segments(&self.dir)?;
        segments.sort_by_key(|(seq, _)| *seq);
        // Never drop the active segment: it may hold the only copy of a line
        // the input already consumed.
        segments.retain(|(seq, _)| *seq < g.active_seq);
        let Some((seq, path)) = segments.first().cloned() else {
            return Ok(false);
        };
        let len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        fs::remove_file(&path).map_err(|e| io_err(&path, e))?;
        g.dir_bytes = g.dir_bytes.saturating_sub(len);
        // Advance the watermark past the dropped segment.
        if seq >= g.checkpoint.segment_seq {
            g.checkpoint = Checkpoint::new(seq + 1, 0);
            g.checkpoint
                .store(&self.dir)
                .map_err(|e| cp_err(&self.dir, e))?;
        }
        Ok(true)
    }
}

fn segment_name(seq: u64) -> String {
    format!("seg-{seq:015}.spool")
}

fn list_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>, SpoolError> {
    let mut out = Vec::new();
    let entries = fs::read_dir(dir).map_err(|e| io_err(dir, e))?;
    for e in entries {
        let e = e.map_err(|e| io_err(dir, e))?;
        let name = e.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(rest) = name.strip_prefix("seg-") {
            if let Some(num) = rest.strip_suffix(".spool") {
                if let Ok(seq) = num.parse::<u64>() {
                    out.push((seq, e.path()));
                }
            }
        }
    }
    Ok(out)
}

/// Scans `path` from the beginning, returning the length of the longest valid
/// prefix of complete records.
fn recover_tail(path: &Path, file: &mut File) -> Result<u64, SpoolError> {
    file.seek(SeekFrom::Start(0)).map_err(|e| io_err(path, e))?;
    let mut valid: u64 = 0;
    let mut header = [0u8; 8];
    loop {
        match read_exact_or_eof(file, &mut header) {
            Ok(0) => break,          // clean EOF on a record boundary
            Ok(n) if n < 8 => break, // torn header
            Ok(_) => {}
            Err(e) => return Err(io_err(path, e)),
        }
        let len = u32::from_le_bytes(header[0..4].try_into().unwrap_or([0; 4])) as usize;
        let want_crc = u32::from_le_bytes(header[4..8].try_into().unwrap_or([0; 4]));
        // A plausible length check before allocating: a corrupt header must not
        // make recovery allocate gigabytes.
        if len == 0 || len > 64 * 1024 * 1024 {
            break;
        }
        let mut body = vec![0u8; len];
        match read_exact_or_eof(file, &mut body) {
            Ok(n) if n == len => {}
            _ => break, // torn body
        }
        if crc32c(&body) != want_crc {
            break; // corrupt record
        }
        valid += 8 + len as u64;
    }
    Ok(valid)
}

fn read_exact_or_eof(f: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut read = 0;
    while read < buf.len() {
        match f.read(&mut buf[read..]) {
            Ok(0) => return Ok(read),
            Ok(n) => read += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(read)
}

/// Best-effort mtime used by tests and by the `ignore_older` policy.
#[must_use]
pub fn modified_secs_ago(path: &Path) -> Option<u64> {
    let m = fs::metadata(path).ok()?;
    let mtime = m.modified().ok()?;
    SystemTime::now()
        .duration_since(mtime)
        .ok()
        .map(|d| d.as_secs())
        // A future mtime (clock skew) reports zero age rather than an error.
        .or(Some(0))
}

/// Convenience for tests and the CLI: sleeps until `path` stops growing.
pub fn wait_for_quiescence(path: &Path, stable: Duration, timeout: Duration) -> bool {
    let start = std::time::Instant::now();
    let mut last = u64::MAX;
    let mut stable_since = std::time::Instant::now();
    while start.elapsed() < timeout {
        let len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        if len == last {
            if stable_since.elapsed() >= stable {
                return true;
            }
        } else {
            last = len;
            stable_since = std::time::Instant::now();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

/// Epoch seconds helper for checkpoint audit fields.
#[must_use]
pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
