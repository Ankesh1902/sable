//! Read cursor over spool segments.
//!
//! A [`SegmentReader`] yields frames in append order, starting from the
//! checkpoint, and advances across segment boundaries transparently. It is used
//! by the transport's sender loop and by the `spool-dump` subcommand, so it must
//! be safe to drop and recreate at any point.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use fwd_core::crc32c;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ReadError {
    #[error("I/O reading {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("record checksum mismatch in {path} at offset {offset}")]
    Checksum { path: PathBuf, offset: u64 },
    #[error("record length {len} at offset {offset} in {path} is implausible")]
    BadLength {
        path: PathBuf,
        offset: u64,
        len: u32,
    },
}

/// One framed record from the spool.
#[derive(Debug, Clone)]
pub struct SegmentRecord {
    /// Segment that contained the record.
    pub segment_seq: u64,
    /// Byte offset of the record header within the segment.
    pub offset: u64,
    /// Offset of the first byte after the record; use this to ack.
    pub next_offset: u64,
    /// The frame body (an `encode_events` frame).
    pub frame: Vec<u8>,
}

const MAX_RECORD: u32 = 64 * 1024 * 1024;

/// Cursor over the spool starting at (segment, offset).
#[derive(Debug)]
pub struct SegmentReader {
    dir: PathBuf,
    seg: u64,
    pos: u64,
    file: Option<BufReader<File>>,
    current_path: Option<PathBuf>,
}

impl SegmentReader {
    pub fn open(dir: &Path, segment_seq: u64, offset: u64) -> Result<Self, ReadError> {
        Ok(Self {
            dir: dir.to_owned(),
            seg: segment_seq,
            pos: offset,
            file: None,
            current_path: None,
        })
    }

    /// Next record, or `None` when the spool has no more complete records.
    ///
    /// Blocking is the caller's concern: `None` simply means "caught up".
    pub fn next_record(&mut self) -> Result<Option<SegmentRecord>, ReadError> {
        loop {
            if self.file.is_none() {
                let Some(buf) = self.open_segment(self.seg)? else {
                    // Segment not created yet (e.g. the spool was just opened).
                    return Ok(None);
                };
                let path = self.current_path.clone().unwrap_or_default();
                let mut buf = buf;
                buf.seek(SeekFrom::Start(self.pos))
                    .map_err(|source| ReadError::Io { path, source })?;
                self.file = Some(buf);
            }

            let path = self.current_path.clone().unwrap_or_default();
            let f = self.file.as_mut().expect("segment open");

            let mut header = [0u8; 8];
            match read_or_eof(f, &mut header) {
                Ok(0) => {
                    // End of this segment.
                    self.file = None;
                    // Only advance when a later segment already exists. The
                    // active segment keeps receiving appends until it is
                    // rolled, so advancing past it would silently skip those
                    // records; instead we stay put and re-read from `pos` on
                    // the next call.
                    if self.segment_exists(self.seg + 1)? {
                        self.seg += 1;
                        self.pos = 0;
                        continue;
                    }
                    return Ok(None);
                }
                Ok(n) if n < 8 => {
                    // Torn header at the tail: not yet durable.
                    self.file = None;
                    return Ok(None);
                }
                Ok(_) => {}
                Err(source) => return Err(ReadError::Io { path, source }),
            }

            let len = u32::from_le_bytes(header[0..4].try_into().unwrap_or([0; 4]));
            let want = u32::from_le_bytes(header[4..8].try_into().unwrap_or([0; 4]));
            if len == 0 || len > MAX_RECORD {
                return Err(ReadError::BadLength {
                    path,
                    offset: self.pos,
                    len,
                });
            }
            let mut body = vec![0u8; len as usize];
            match read_or_eof(f, &mut body) {
                Ok(n) if n == body.len() => {}
                _ => return Ok(None), // torn tail
            }
            if crc32c(&body) != want {
                return Err(ReadError::Checksum {
                    path,
                    offset: self.pos,
                });
            }

            let record = SegmentRecord {
                segment_seq: self.seg,
                offset: self.pos,
                next_offset: self.pos + 8 + len as u64,
                frame: body,
            };
            self.pos = record.next_offset;
            return Ok(Some(record));
        }
    }

    fn segment_exists(&self, seq: u64) -> Result<bool, ReadError> {
        Ok(self.dir.join(segment_name(seq)).exists())
    }

    fn open_segment(&mut self, seq: u64) -> Result<Option<BufReader<File>>, ReadError> {
        let path = self.dir.join(segment_name(seq));
        match File::open(&path) {
            Ok(f) => {
                self.current_path = Some(path);
                Ok(Some(BufReader::with_capacity(256 * 1024, f)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(ReadError::Io { path, source }),
        }
    }
}

fn segment_name(seq: u64) -> String {
    format!("seg-{seq:015}.spool")
}

fn read_or_eof<R: Read>(r: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => return Ok(n),
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}
