//! Line framing: turning a byte stream into events.
//!
//! Three concerns live here, deliberately separated from the I/O that produces
//! the bytes so each is testable without a filesystem or socket:
//!
//! * [`LineSplitter`] — finds record boundaries in a byte stream, including a
//!   partial trailing line, with a hard cap so a binary file cannot grow the
//!   buffer without bound.
//! * [`MultilineJoiner`] — merges consecutive lines into one event when a
//!   stanza's `multiline.pattern` says the line does not start a new event.
//! * Lossy UTF-8 normalization, applied once, with a flag so the indexer can
//!   report that a source emitted non-text bytes.

use fwd_core::MAX_EVENT_BYTES;

/// Splits a stream into lines without copying the whole stream first.
///
/// Feed it whatever a `read` returned; it yields complete lines and keeps any
/// partial tail for the next call.
#[derive(Debug)]
pub struct LineSplitter {
    buf: Vec<u8>,
    /// Maximum bytes buffered before a line is force-emitted. A file with no
    /// newline (a binary blob, a minified JS file) must not exhaust memory.
    max_line: usize,
    /// When a line exceeds `max_line`, split at this boundary rather than
    /// discarding: partial data is better than none for forensics.
    forced: bool,
}

impl LineSplitter {
    #[must_use]
    pub fn new(max_line: usize) -> Self {
        Self {
            buf: Vec::with_capacity(8 * 1024),
            max_line: max_line.clamp(1024, MAX_EVENT_BYTES),
            forced: false,
        }
    }

    /// Appends bytes and returns all complete lines now available.
    pub fn push(&mut self, mut data: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            // Consume as many newline-terminated lines as the new input allows.
            if let Some(pos) = memchr(b'\n', data) {
                self.buf.extend_from_slice(&data[..pos]);
                data = &data[pos + 1..];
                let mut line = std::mem::take(&mut self.buf);
                // Strip a single trailing \r so CRLF files do not carry it into
                // field extraction (where it corrupts the last token).
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                out.push(line);
                self.forced = false;
                continue;
            }

            // No newline in the remainder: buffer it.
            self.buf.extend_from_slice(data);

            // Force-emit while over the cap, so a file with no newlines cannot
            // grow the buffer without bound. Loop, not a single emit: a 5 000
            // byte push against a 2 048 byte cap needs several chunks.
            while self.buf.len() > self.max_line {
                let chunk = std::mem::take(&mut self.buf);
                let cut = floor_char_boundary(&chunk, self.max_line);
                out.push(chunk[..cut].to_vec());
                self.buf = chunk[cut..].to_vec();
                self.forced = true;
            }
            break;
        }
        out
    }

    /// Emits any buffered partial line (called at EOF or on rotation).
    pub fn flush(&mut self) -> Option<Vec<u8>> {
        if self.buf.is_empty() {
            return None;
        }
        let mut line = std::mem::take(&mut self.buf);
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        Some(line)
    }

    /// True when the last emitted record was produced by the size cap rather
    /// than by a newline.
    #[must_use]
    pub fn last_was_forced(&self) -> bool {
        self.forced
    }

    #[must_use]
    pub fn pending_bytes(&self) -> usize {
        self.buf.len()
    }
}

fn memchr(needle: u8, haystack: &[u8]) -> Option<usize> {
    haystack.iter().position(|&b| b == needle)
}

fn floor_char_boundary(s: &[u8], mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && (s[idx] & 0xC0) == 0x80 {
        idx -= 1;
    }
    idx
}

/// Joins continuation lines into a single event according to a regex.
#[derive(Debug)]
pub struct MultilineJoiner {
    re: regex::Regex,
    max_lines: usize,
    max_bytes: usize,
    current: Vec<u8>,
    lines: usize,
}

impl MultilineJoiner {
    pub fn new(pattern: &str, max_lines: usize, max_bytes: usize) -> Result<Self, regex::Error> {
        Ok(Self {
            re: regex::Regex::new(pattern)?,
            max_lines: max_lines.max(1),
            max_bytes: max_bytes.max(1024),
            current: Vec::new(),
            lines: 0,
        })
    }

    /// Feeds one raw line; returns a completed event when the next line starts
    /// a new one, or when a limit forces a flush.
    pub fn push(&mut self, line: &[u8]) -> Option<Vec<u8>> {
        let starts_new = self.re.is_match(&String::from_utf8_lossy(line));
        let mut completed = None;

        if starts_new && !self.current.is_empty() {
            completed = Some(std::mem::take(&mut self.current));
            self.lines = 0;
        }

        if !self.current.is_empty() {
            self.current.push(b'\n');
        }
        self.current.extend_from_slice(line);
        self.lines += 1;

        // Limits: emit what we have rather than dropping continuation lines.
        let over_limit = self.lines >= self.max_lines || self.current.len() >= self.max_bytes;
        if over_limit && completed.is_none() {
            completed = Some(std::mem::take(&mut self.current));
            self.lines = 0;
        }
        completed
    }

    /// Emits the in-progress event (EOF, rotation, shutdown).
    pub fn flush(&mut self) -> Option<Vec<u8>> {
        if self.current.is_empty() && self.lines == 0 {
            return None;
        }
        self.lines = 0;
        Some(std::mem::take(&mut self.current))
    }
}

/// Returns `(text, had_invalid_bytes)`.
///
/// Log files are not always UTF-8 (Windows-1252, Latin-1, or raw binary in a
/// crash dump). Rejecting the line would lose the evidence, so invalid
/// sequences are replaced and the fact is reported.
#[must_use]
pub fn normalize_utf8(bytes: &[u8]) -> (String, bool) {
    match std::str::from_utf8(bytes) {
        Ok(s) => (s.to_owned(), false),
        Err(_) => (String::from_utf8_lossy(bytes).into_owned(), true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_on_newlines_and_keeps_partial_tail() {
        let mut s = LineSplitter::new(4096);
        let lines = s.push(b"one\ntwo\nthr");
        assert_eq!(lines, vec![b"one".to_vec(), b"two".to_vec()]);
        assert_eq!(s.pending_bytes(), 3);
        let more = s.push(b"ee\n");
        assert_eq!(more, vec![b"three".to_vec()]);
        assert_eq!(s.pending_bytes(), 0);
    }

    #[test]
    fn strips_crlf() {
        let mut s = LineSplitter::new(4096);
        assert_eq!(s.push(b"a\r\nb\r\n"), vec![b"a".to_vec(), b"b".to_vec()]);
    }

    #[test]
    fn flush_emits_partial_line() {
        let mut s = LineSplitter::new(4096);
        s.push(b"no newline at eof");
        assert_eq!(s.flush(), Some(b"no newline at eof".to_vec()));
        assert_eq!(s.flush(), None);
    }

    #[test]
    fn oversized_line_is_force_emitted_not_buffered_forever() {
        let mut s = LineSplitter::new(2048);
        let big = vec![b'a'; 5000];
        let lines = s.push(&big);
        assert!(!lines.is_empty());
        assert!(s.pending_bytes() <= 2048 + 4);
        assert!(s.last_was_forced());
        let total: usize = lines.iter().map(Vec::len).sum::<usize>() + s.pending_bytes();
        assert_eq!(total, 5000, "no bytes may be dropped");
    }

    #[test]
    fn force_split_does_not_break_utf8() {
        let mut s = LineSplitter::new(1024);
        // 'é' is two bytes; arrange the cap to land mid-character.
        let mut data = vec![b'x'; 1022];
        data.extend_from_slice("éés".as_bytes());
        let lines = s.push(&data);
        for l in &lines {
            std::str::from_utf8(l).expect("forced split produced invalid UTF-8");
        }
        if let Some(p) = s.flush() {
            std::str::from_utf8(&p).expect("tail produced invalid UTF-8");
        }
    }

    #[test]
    fn multiline_joins_continuation_lines() {
        let mut j = MultilineJoiner::new(r"^\d{4}-\d{2}-\d{2}", 100, 64 * 1024).unwrap();
        assert_eq!(j.push(b"2025-01-01 error start"), None);
        assert_eq!(j.push(b"  at foo()"), None);
        let done = j
            .push(b"2025-01-02 next event")
            .expect("first event completes");
        assert_eq!(
            String::from_utf8(done).unwrap(),
            "2025-01-01 error start\n  at foo()"
        );
        // And the second event is still open.
        assert_eq!(j.flush().unwrap(), b"2025-01-02 next event".to_vec());
    }

    #[test]
    fn multiline_respects_max_lines() {
        let mut j = MultilineJoiner::new(r"^START", 3, 1024 * 1024).unwrap();
        assert!(j.push(b"START a").is_none());
        assert!(j.push(b"b").is_none());
        let forced = j.push(b"c").expect("max_lines reached");
        assert!(String::from_utf8(forced).unwrap().contains('c'));
    }

    #[test]
    fn multiline_flushes_trailing_group() {
        let mut j = MultilineJoiner::new(r"^X", 100, 4096).unwrap();
        j.push(b"X one");
        j.push(b"cont");
        assert_eq!(j.flush().unwrap(), b"X one\ncont".to_vec());
        assert!(j.flush().is_none());
    }

    #[test]
    fn utf8_normalization_flags_invalid_input() {
        let (s, bad) = normalize_utf8(b"fine");
        assert_eq!(s, "fine");
        assert!(!bad);

        let (s, bad) = normalize_utf8(&[0x66, 0xFF, 0x6F]);
        assert!(bad);
        assert!(
            s.contains('f') && s.contains('o'),
            "replacement keeps the readable parts"
        );
    }
}
