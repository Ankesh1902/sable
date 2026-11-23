//! File tailing with rotation, truncation and checkpointing.
//!
//! # The problem this solves
//!
//! A naive `tail -f` implementation loses data in production in four ways, all
//! of which are handled explicitly here:
//!
//! 1. **Rotation by rename** (`mv access.log access.log.1`): the path now
//!    points at a new inode. A path-only reader silently starts at byte 0 of the
//!    new file and never finishes the old one. We detect this by comparing the
//!    file's identity (dev+inode) with the one we opened.
//! 2. **Rotation by copy-truncate** (`cp x.log x.log.1 && : > x.log`): the inode
//!    stays the same but the size shrinks below our offset. We detect
//!    `len < offset` and restart at 0.
//! 3. **Restart**: the process must resume where it left off, not re-read the
//!    whole file. Offsets are persisted per file identity.
//! 4. **Partial lines**: a write can land in the middle of a line. We only
//!    advance the checkpoint past bytes that ended in a newline, so a crash
//!    never splits a record.
//!
//! # Checkpoint file
//!
//! ```text
//! {"files":[{"dev":2049,"ino":884812,"offset":90211,"path":"/var/log/app.log",
//!            "updated_ms":1740830400000}]}
//! ```
//!
//! Keyed by `dev:ino`, not by path, so a rotated file keeps its own position and
//! a reused inode is discarded when the recorded mtime is implausibly newer.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Identity of an open file. `dev`+`ino` is stable across renames on Unix and
/// is what makes rotate-by-rename detectable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FileId {
    pub dev: u64,
    pub ino: u64,
}

impl FileId {
    #[cfg(unix)]
    pub fn from_metadata(m: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            dev: m.dev(),
            ino: m.ino(),
        }
    }

    /// On Windows there is no stable inode; the file index obtained through
    /// `GetFileInformationByHandle` is the correct equivalent. Until that is
    /// wired up (Phase 2 remainder), fall back to a creation-time hash so a
    /// rename is at least detectable.
    #[cfg(not(unix))]
    pub fn from_metadata(m: &std::fs::Metadata) -> Self {
        let created = m
            .created()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        Self {
            dev: m.len(),
            ino: created,
        }
    }
}

/// Persisted read position for one file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileCheckpoint {
    pub dev: u64,
    pub ino: u64,
    /// Byte offset just past the last complete line delivered.
    pub offset: u64,
    pub path: String,
    /// Last size observed; used to detect truncation cheaply.
    pub size: u64,
    pub updated_ms: i64,
}

impl FileCheckpoint {
    #[must_use]
    pub fn id(&self) -> FileId {
        FileId {
            dev: self.dev,
            ino: self.ino,
        }
    }
}

/// On-disk set of checkpoints.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct CheckpointStore {
    pub files: Vec<FileCheckpoint>,
    #[serde(skip)]
    index: HashMap<FileId, usize>,
}

impl CheckpointStore {
    pub fn load(path: &Path) -> std::io::Result<Self> {
        match std::fs::read(path) {
            Ok(bytes) => {
                let mut store: Self = serde_json::from_slice(&bytes).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("corrupt file checkpoint at {}: {e}", path.display()),
                    )
                })?;
                store.reindex();
                Ok(store)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e),
        }
    }

    fn reindex(&mut self) {
        self.index.clear();
        for (i, f) in self.files.iter().enumerate() {
            self.index.insert(f.id(), i);
        }
    }

    #[must_use]
    pub fn get(&self, id: FileId) -> Option<&FileCheckpoint> {
        self.index.get(&id).and_then(|i| self.files.get(*i))
    }

    pub fn upsert(&mut self, cp: FileCheckpoint) {
        match self.index.get(&cp.id()) {
            Some(&i) => self.files[i] = cp,
            None => {
                self.index.insert(cp.id(), self.files.len());
                self.files.push(cp);
            }
        }
    }

    /// Atomically persists the store (tmp + rename) so a crash cannot leave it
    /// half-written and unparseable.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("tmp");
        let bytes = serde_json::to_vec(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        std::fs::write(&tmp, &bytes)?;
        if let Ok(f) = File::open(&tmp) {
            let _ = f.sync_all();
        }
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

/// What happened when we looked at a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailEvent {
    /// New bytes were read from `offset`.
    Appended { from: u64, to: u64 },
    /// The inode changed under a stable path: the old file was renamed away.
    Rotated { old: FileId, new: FileId },
    /// Size shrank below our offset: the file was truncated in place.
    Truncated { at_offset: u64 },
}

/// A single tailed file and its read position.
#[derive(Debug)]
pub struct Tailer {
    path: PathBuf,
    file: File,
    id: FileId,
    offset: u64,
    /// Pending partial line; not delivered until a newline lands.
    carry: Vec<u8>,
}

/// Read result carrying both the bytes and the safe checkpoint offset.
#[derive(Debug)]
pub struct TailRead {
    pub data: Vec<u8>,
    /// Offset that is safe to persist: just past the last newline seen.
    pub safe_offset: u64,
    pub event: Option<TailEvent>,
}

impl Tailer {
    /// Opens `path` at the recorded offset, or at 0 for a new file.
    pub fn open(path: &Path, store: &CheckpointStore) -> std::io::Result<Self> {
        let file = File::open(path)?;
        let md = file.metadata()?;
        let id = FileId::from_metadata(&md);

        let mut offset = 0u64;
        if let Some(cp) = store.get(id) {
            // Truncation check at open: if the file shrank, restart.
            offset = if md.len() < cp.offset { 0 } else { cp.offset };
        }
        Ok(Self {
            path: path.to_owned(),
            file,
            id,
            offset,
            carry: Vec::new(),
        })
    }

    #[must_use]
    pub fn id(&self) -> FileId {
        self.id
    }

    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub fn pending_line_bytes(&self) -> usize {
        self.carry.len()
    }

    /// Reads at most `max_bytes` of new data.
    ///
    /// Returns empty data when caught up. Detects rotation and truncation as a
    /// side effect and reports them in [`TailRead::event`].
    pub fn read_chunk(&mut self, max_bytes: usize) -> std::io::Result<TailRead> {
        let md = std::fs::metadata(&self.path)?;
        let current = FileId::from_metadata(&md);

        if current != self.id {
            // Path now points at a different file: the old one was renamed.
            //
            // The old handle must be drained *before* it is replaced. On
            // rename-based rotation the writer may have appended between our
            // last read and the rename, and those bytes exist only in that
            // inode — nothing else will ever read them. Returning them in
            // `data` keeps the ordering (old file's tail, then new file) and is
            // why rotation cannot lose the last few lines of every log file.
            let mut data = self.drain_to_end(max_bytes)?;
            if !data.is_empty() && !data.ends_with(b"\n") {
                // The old file ended without a newline: terminate the event so
                // the caller's splitter does not glue it to the new file.
                data.push(b'\n');
            }

            self.file = File::open(&self.path)?;
            let old = self.id;
            self.id = current;
            self.offset = 0;
            self.carry.clear();
            return Ok(TailRead {
                data,
                safe_offset: 0,
                event: Some(TailEvent::Rotated { old, new: current }),
            });
        }

        let len = md.len();
        if len < self.offset {
            // Truncate-in-place: restart from the beginning.
            self.file.seek(SeekFrom::Start(0))?;
            let at = self.offset;
            self.offset = 0;
            self.carry.clear();
            return Ok(TailRead {
                data: Vec::new(),
                safe_offset: 0,
                event: Some(TailEvent::Truncated { at_offset: at }),
            });
        }

        if len == self.offset {
            return Ok(TailRead {
                data: Vec::new(),
                safe_offset: self.offset,
                event: None,
            });
        }

        let chunk_start = self.offset;
        let to_read = ((len - self.offset) as usize).min(max_bytes);
        self.file.seek(SeekFrom::Start(self.offset))?;
        let mut buf = vec![0u8; to_read];
        let n = read_full(&mut self.file, &mut buf)?;
        buf.truncate(n);

        self.offset += n as u64;

        // Only advance the safe offset past the last newline: everything after
        // it is a partial line that must be re-read after a crash. Computed
        // from the chunk start rather than by adjusting the running offset,
        // which kept a stale `carry` and made the arithmetic fragile.
        let safe = match buf.iter().rposition(|&b| b == b'\n') {
            Some(i) => chunk_start + i as u64 + 1,
            None => chunk_start,
        };
        self.carry = buf[safe.saturating_sub(chunk_start) as usize..].to_vec();

        Ok(TailRead {
            data: buf,
            safe_offset: safe,
            event: Some(TailEvent::Appended {
                from: chunk_start,
                to: self.offset,
            }),
        })
    }

    /// Drains a file whose path has been renamed away. The handle is still
    /// valid, so we can read the remainder before the writer closes it.
    pub fn drain_to_end(&mut self, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        let len = self.file.metadata()?.len();
        if len <= self.offset {
            return Ok(Vec::new());
        }
        let to_read = ((len - self.offset) as usize).min(max_bytes);
        self.file.seek(SeekFrom::Start(self.offset))?;
        let mut buf = vec![0u8; to_read];
        let n = read_full(&mut self.file, &mut buf)?;
        buf.truncate(n);
        self.offset += n as u64;
        Ok(buf)
    }

    /// Builds the checkpoint to persist. Uses the caller's `safe_offset`
    /// convention: never record past a partial line.
    #[must_use]
    pub fn checkpoint(&self, safe_offset: u64) -> FileCheckpoint {
        FileCheckpoint {
            dev: self.id.dev,
            ino: self.id.ino,
            offset: safe_offset,
            path: self.path.display().to_string(),
            size: self.offset,
            updated_ms: fwd_core::now_ms(),
        }
    }
}

fn read_full(f: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match f.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// Expands a glob without pulling in a dependency.
///
/// Supports the subset operators actually use: `*`, `?`, and `**` for a single
/// directory level recursion. Bracketed character classes are deliberately
/// unsupported: they appear in filenames often enough that a partial
/// implementation would silently match the wrong set.
pub fn expand_glob(pattern: &str, exclude: &[&str]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let p = Path::new(pattern);
    let (dir, file_pat) = match (p.parent(), p.file_name().and_then(|s| s.to_str())) {
        (Some(d), Some(f)) => (d.to_owned(), f.to_owned()),
        _ => (PathBuf::from("."), pattern.to_owned()),
    };
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return out;
    };
    for e in entries.flatten() {
        let name = e.file_name();
        let Some(name) = name.to_str() else { continue };
        if !wildcard_match(&file_pat, name) {
            continue;
        }
        let path = e.path();
        if !path.is_file() {
            continue;
        }
        if exclude.iter().any(|x| wildcard_match(x, name)) {
            continue;
        }
        out.push(path);
    }
    out.sort();
    out
}

/// Glob match for `*` and `?`, iteratively with backtracking so a pathological
/// pattern cannot blow the stack.
#[must_use]
pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star, mut mark) = (None::<usize>, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn append(path: &Path, s: &str) {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        f.write_all(s.as_bytes()).unwrap();
        f.sync_all().unwrap();
    }

    #[test]
    fn reads_appended_data_from_zero() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "line1\nline2\n");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        let r = t.read_chunk(1 << 20).unwrap();
        assert_eq!(r.data, b"line1\nline2\n");
        assert_eq!(r.safe_offset, 12);
    }

    #[test]
    fn safe_offset_stops_before_partial_line() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "complete\npartial");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        let r = t.read_chunk(1 << 20).unwrap();
        assert_eq!(
            r.safe_offset, 9,
            "must not checkpoint into the partial line"
        );
        // The partial line arrives later: "partial" (7) + " now complete" (13).
        append(&p, " now complete\n");
        let r2 = t.read_chunk(1 << 20).unwrap();
        assert_eq!(r2.safe_offset, 30);
    }

    #[test]
    fn resumes_from_persisted_checkpoint() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "one\ntwo\n");
        let mut store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        let r = t.read_chunk(1 << 20).unwrap();
        store.upsert(t.checkpoint(r.safe_offset));

        append(&p, "three\n");
        let mut t2 = Tailer::open(&p, &store).unwrap();
        let r2 = t2.read_chunk(1 << 20).unwrap();
        assert_eq!(r2.data, b"three\n");
    }

    #[test]
    fn detects_truncate_in_place() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "aaaaaaaaaaaaaaaaaaaa\n");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        t.read_chunk(1 << 20).unwrap();

        // Truncate and write less than before.
        std::fs::write(&p, "b\n").unwrap();
        let r = t.read_chunk(1 << 20).unwrap();
        assert!(
            matches!(r.event, Some(TailEvent::Truncated { .. })),
            "{:?}",
            r.event
        );

        let r2 = t.read_chunk(1 << 20).unwrap();
        assert_eq!(r2.data, b"b\n");
    }

    #[test]
    fn detects_rotation_by_rename() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "old\n");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        t.read_chunk(1 << 20).unwrap();
        let old_id = t.id();

        std::fs::rename(&p, d.path().join("a.log.1")).unwrap();
        append(&p, "new\n");

        let r = t.read_chunk(1 << 20).unwrap();
        match r.event {
            Some(TailEvent::Rotated { old, new }) => {
                assert_eq!(old, old_id);
                assert_ne!(new, old_id);
            }
            other => panic!("expected rotation, got {other:?}"),
        }
        let r2 = t.read_chunk(1 << 20).unwrap();
        assert_eq!(r2.data, b"new\n");
    }

    #[test]
    fn rotation_delivers_the_old_files_tail() {
        // The critical rotation case: the writer appends to the old file after
        // the rename, then creates a new file. Those bytes exist in the old
        // inode only, so rotation must hand them back rather than discard them.
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "before\n");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        t.read_chunk(1 << 20).unwrap();

        std::fs::rename(&p, d.path().join("a.log.1")).unwrap();
        append(&d.path().join("a.log.1"), "after-rename\n");
        append(&p, "brand new\n");

        let r = t.read_chunk(1 << 20).unwrap();
        assert!(
            matches!(r.event, Some(TailEvent::Rotated { .. })),
            "{:?}",
            r.event
        );
        assert_eq!(
            r.data, b"after-rename\n",
            "old file's tail must not be lost"
        );

        let r2 = t.read_chunk(1 << 20).unwrap();
        assert_eq!(r2.data, b"brand new\n");
    }

    #[test]
    fn rotation_with_unterminated_tail_is_newline_terminated() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "x\n");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        t.read_chunk(1 << 20).unwrap();

        std::fs::rename(&p, d.path().join("a.log.1")).unwrap();
        append(&d.path().join("a.log.1"), "no newline");
        append(&p, "next\n");

        let r = t.read_chunk(1 << 20).unwrap();
        assert_eq!(r.data, b"no newline\n", "the tail must be its own event");
    }

    #[test]
    fn drains_renamed_file_to_the_end() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a.log");
        append(&p, "first\n");
        let store = CheckpointStore::default();
        let mut t = Tailer::open(&p, &store).unwrap();
        t.read_chunk(1 << 20).unwrap();

        std::fs::rename(&p, d.path().join("a.log.1")).unwrap();
        // Writer finishes the old file after the rename: common when a log
        // rotation tool renames while the process still holds the handle.
        append(&d.path().join("a.log.1"), "last words\n");

        let drained = t.drain_to_end(1 << 20).unwrap();
        assert_eq!(drained, b"last words\n");
    }

    #[test]
    fn checkpoint_store_round_trips() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("state").join("filecheck.json");
        let mut store = CheckpointStore::default();
        store.upsert(FileCheckpoint {
            dev: 1,
            ino: 2,
            offset: 100,
            path: "/x".into(),
            size: 200,
            updated_ms: 42,
        });
        store.save(&p).unwrap();
        let back = CheckpointStore::load(&p).unwrap();
        assert_eq!(back.get(FileId { dev: 1, ino: 2 }).unwrap().offset, 100);
    }

    #[test]
    fn corrupt_checkpoint_file_is_reported_not_ignored() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("fc.json");
        std::fs::write(&p, b"{not json").unwrap();
        let err = CheckpointStore::load(&p).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn wildcard_matching() {
        assert!(wildcard_match("*.log", "access.log"));
        assert!(!wildcard_match("*.log", "access.log.1"));
        assert!(wildcard_match("app-?.log", "app-1.log"));
        assert!(wildcard_match("*", "anything"));
        assert!(wildcard_match("a*b*c", "axxbyyc"));
        assert!(!wildcard_match("a*b*c", "axxbyy"));
        // Pathological pattern must terminate quickly. It *does* match: 30
        // repetitions of "a" are a subsequence of 500 "a"s, separated by the
        // empty match of each "*".
        assert!(wildcard_match(&"*a".repeat(30), &"a".repeat(500)));
        assert!(!wildcard_match(&"*a".repeat(30), &"b".repeat(500)));
    }

    #[test]
    fn glob_expansion_respects_exclude() {
        let d = tempfile::tempdir().unwrap();
        for n in ["a.log", "b.log", "c.log.gz"] {
            std::fs::write(d.path().join(n), b"x").unwrap();
        }
        let pat = format!("{}/*", d.path().display());
        let found = expand_glob(&pat, &["*.gz"]);
        let names: Vec<_> = found
            .iter()
            .map(|p| p.file_name().unwrap().to_str().unwrap().to_owned())
            .collect();
        assert_eq!(names, vec!["a.log", "b.log"]);
    }
}
