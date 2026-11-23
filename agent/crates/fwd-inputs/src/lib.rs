//! Inputs: file tailing, syslog, journald.
//!
//! Implemented in Phase 2: file tailing with rotation/truncation detection and
//! per-file checkpointing, syslog TCP/UDP framing, and a JSON-lines input for
//! `journalctl -o json` pipelines.

#![forbid(unsafe_code)]

pub mod file_tail;
pub mod framing;
pub mod syslog;
pub mod timestamp;
