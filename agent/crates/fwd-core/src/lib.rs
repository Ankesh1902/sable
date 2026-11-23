//! Shared types for the Sable universal forwarder.
//!
//! This crate is deliberately dependency-light: it is linked into every other
//! forwarder crate and must not pull in a runtime, TLS stack or async executor.
//!
//! Layering:
//!   fwd-core  ← fwd-spool, fwd-inputs, fwd-transport  ← fwd-agent
//!
//! Nothing in `fwd-core` performs I/O, so every type here is trivially testable.

#![forbid(unsafe_code)]
#![deny(missing_debug_implementations)]

pub mod codec;
pub mod config;
pub mod crc;
pub mod error;
pub mod event;

pub use codec::{decode_events, encode_events, CODEC_VERSION};
pub use config::{
    Config, FileInput, InputKind, InputSpec, MultilineConfig, Overflow, SpoolSection,
    TransportSection,
};
pub use crc::crc32c;
pub use error::{CodecError, ConfigError};
pub use event::{now_ms, Event};

/// Maximum raw event size accepted by any stage. Events larger than this are
/// truncated once, at the input boundary, and flagged `FLAG_TRUNCATED` so the
/// indexer can report it rather than silently losing the tail.
pub const MAX_EVENT_BYTES: usize = 1024 * 1024;

/// Event flag bits shared with the on-disk journal format (storage spec §3.3).
pub mod flags {
    /// Extracted timestamp disagreed with index time by more than the index's
    /// allowed skew.
    pub const SKEW: u8 = 1 << 0;
    /// Raw text was truncated at [`MAX_EVENT_BYTES`].
    pub const TRUNCATED: u8 = 1 << 1;
    /// Timestamp was synthesized (no format matched); `time_ms` is ingest time.
    pub const TIME_SYNTHESIZED: u8 = 1 << 2;
}
