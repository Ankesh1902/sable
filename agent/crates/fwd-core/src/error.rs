//! Error types shared by the forwarder crates.
//!
//! Every variant carries enough context to appear verbatim in an operator log
//! line, because a forwarder failure is usually diagnosed from the endpoint's
//! own log with no other telemetry available.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("truncated frame: needed {needed} bytes, had {had}")]
    Truncated { needed: usize, had: usize },
    #[error("bad magic: expected {expected:#010x}, got {got:#010x}")]
    BadMagic { expected: u32, got: u32 },
    #[error("unsupported codec version {0}")]
    UnsupportedVersion(u16),
    #[error("frame checksum mismatch (declared {declared:#010x}, computed {computed:#010x})")]
    Checksum { declared: u32, computed: u32 },
    #[error("malformed payload: {0}")]
    Malformed(&'static str),
    #[error("event exceeds {} byte limit", crate::MAX_EVENT_BYTES)]
    EventTooLarge,
    #[error("too many events in one frame: {0} > {1}")]
    TooManyEvents(usize, usize),
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("unreadable config file {path}: {source}")]
    Read {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid TOML in {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid configuration: {0}")]
    Invalid(String),
}
