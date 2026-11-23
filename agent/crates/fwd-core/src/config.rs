//! Forwarder configuration: TOML file, validated into typed values.
//!
//! Validation is strict and happens once at startup, so a typo in a stanza is a
//! clear startup failure instead of an input that silently collects nothing
//! (the single most common forwarder support ticket in every logging product).
//!
//! ```toml
//! server = "ingest.example.com:8443"
//! forwarder_id = "3f2b8c1e-..."
//! spool_dir = "/var/lib/sable-forwarder/spool"
//! state_dir = "/var/lib/sable-forwarder/state"
//!
//! [transport]
//! ca_file = "/etc/sable/ca.pem"
//! cert_file = "/etc/sable/forwarder.pem"
//! key_file = "/etc/sable/forwarder-key.pem"
//! tls_server_name = "ingest.example.com"
//! ack_timeout_secs = 30
//!
//! [spool]
//! segment_bytes = 67108864
//! max_bytes = 4294967296
//! overflow = "throttle"
//!
//! [[input]]
//! type = "file"
//! path = "/var/log/nginx/*.log"
//! sourcetype = "access_combined"
//! exclude = ["*.gz"]
//!
//! [input.multiline]
//! pattern = "^(\\d{4}-\\d{2}-\\d{2})"
//! max_lines = 500
//! ```
//!
//! Secret material (the bearer token and TLS private key) is never placed in
//! this file by the installer; it is read from the paths above, which the
//! package manager sets to mode 0600 owned by the service account.

use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::ConfigError;

/// Behaviour when the on-disk spool reaches `max_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Overflow {
    /// Stop reading inputs until the spool drains. Default: no data is lost and
    /// the source (a file) can replay what was not read.
    Throttle,
    /// Drop the oldest spooled segment to make room. Appropriate for
    /// high-volume syslog where freshness beats completeness.
    DropOldest,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpoolSection {
    #[serde(default = "default_segment_bytes")]
    pub segment_bytes: u64,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
    #[serde(default = "default_overflow")]
    pub overflow: Overflow,
    /// fsync the segment every N appended bytes (0 disables, not recommended).
    #[serde(default = "default_fsync_bytes")]
    pub fsync_bytes: u64,
}

impl Default for SpoolSection {
    fn default() -> Self {
        Self {
            segment_bytes: default_segment_bytes(),
            max_bytes: default_max_bytes(),
            overflow: default_overflow(),
            fsync_bytes: default_fsync_bytes(),
        }
    }
}

fn default_segment_bytes() -> u64 {
    64 * 1024 * 1024
}
fn default_max_bytes() -> u64 {
    4 * 1024 * 1024 * 1024
}
fn default_overflow() -> Overflow {
    Overflow::Throttle
}
fn default_fsync_bytes() -> u64 {
    4 * 1024 * 1024
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransportSection {
    pub ca_file: PathBuf,
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub tls_server_name: String,
    #[serde(default = "default_ack_timeout")]
    pub ack_timeout_secs: u64,
    #[serde(default = "default_batch_bytes")]
    pub batch_bytes: usize,
    #[serde(default = "default_batch_events")]
    pub batch_events: usize,
    #[serde(default = "default_batch_linger_ms")]
    pub batch_linger_ms: u64,
    #[serde(default = "default_max_inflight")]
    pub max_inflight_batches: usize,
    /// Bearer token issued at enrollment. Read from a file so it never appears
    /// in the process table or in a config-management template.
    pub token_file: PathBuf,
}

impl TransportSection {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.batch_bytes == 0 || self.batch_bytes > crate::codec::MAX_FRAME_BYTES {
            return Err(ConfigError::Invalid(format!(
                "transport.batch_bytes must be 1..={}",
                crate::codec::MAX_FRAME_BYTES
            )));
        }
        if self.batch_events == 0 || self.batch_events > crate::codec::MAX_EVENTS_PER_FRAME {
            return Err(ConfigError::Invalid(format!(
                "transport.batch_events must be 1..={}",
                crate::codec::MAX_EVENTS_PER_FRAME
            )));
        }
        if self.max_inflight_batches == 0 {
            return Err(ConfigError::Invalid(
                "transport.max_inflight_batches must be >= 1".into(),
            ));
        }
        if self.ack_timeout_secs == 0 {
            return Err(ConfigError::Invalid(
                "transport.ack_timeout_secs must be >= 1; a zero timeout would retry forever"
                    .into(),
            ));
        }
        if self.tls_server_name.is_empty() {
            return Err(ConfigError::Invalid(
                "transport.tls_server_name is required for certificate verification".into(),
            ));
        }
        Ok(())
    }
}

fn default_ack_timeout() -> u64 {
    30
}
fn default_batch_bytes() -> usize {
    1024 * 1024
}
fn default_batch_events() -> usize {
    5000
}
fn default_batch_linger_ms() -> u64 {
    1000
}
fn default_max_inflight() -> usize {
    4
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultilineConfig {
    /// A line matching this regex starts a new event. Following lines are
    /// appended until the next match or `max_lines`.
    pub pattern: String,
    #[serde(default = "default_multiline_max_lines")]
    pub max_lines: usize,
    #[serde(default = "default_multiline_max_bytes")]
    pub max_bytes: usize,
}

fn default_multiline_max_lines() -> usize {
    500
}
fn default_multiline_max_bytes() -> usize {
    512 * 1024
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputKind {
    File,
    SyslogTcp,
    SyslogUdp,
}

/// One input stanza (`[[input]]`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputSpec {
    #[serde(rename = "type")]
    pub kind: InputKind,
    /// Glob for `file`; `bind` address for syslog (`0.0.0.0:514`).
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub bind: Option<String>,
    pub sourcetype: String,
    #[serde(default)]
    pub index: Option<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default)]
    pub multiline: Option<MultilineConfig>,
    /// Ignore files whose mtime is older than this many days at startup.
    #[serde(default)]
    pub ignore_older_days: Option<u64>,
}

impl InputSpec {
    fn validate(&self, n: usize) -> Result<(), ConfigError> {
        match self.kind {
            InputKind::File => {
                let p = self.path.as_deref().ok_or_else(|| {
                    ConfigError::Invalid(format!("input[{n}] of type file requires `path`"))
                })?;
                if p.is_empty() {
                    return Err(ConfigError::Invalid(format!("input[{n}].path is empty")));
                }
                if self.bind.is_some() {
                    return Err(ConfigError::Invalid(format!(
                        "input[{n}] is a file input but sets `bind`"
                    )));
                }
            }
            InputKind::SyslogTcp | InputKind::SyslogUdp => {
                ensure_bind(&self.bind, n)?;
                if self.path.is_some() {
                    return Err(ConfigError::Invalid(format!(
                        "input[{n}] is a syslog input but sets `path`"
                    )));
                }
                // Syslog framing is line-based; a multiline stanza would fight
                // the message boundary the protocol already provides.
                if self.multiline.is_some() {
                    return Err(ConfigError::Invalid(format!(
                        "input[{n}] is a syslog input and cannot use `multiline`"
                    )));
                }
            }
        }
        if self.sourcetype.trim().is_empty() {
            return Err(ConfigError::Invalid(format!(
                "input[{n}].sourcetype is empty"
            )));
        }
        if let Some(m) = &self.multiline {
            if m.max_lines == 0 {
                return Err(ConfigError::Invalid(format!(
                    "input[{n}].multiline.max_lines must be >= 1"
                )));
            }
            if m.pattern.is_empty() {
                return Err(ConfigError::Invalid(format!(
                    "input[{n}].multiline.pattern is empty"
                )));
            }
        }
        Ok(())
    }
}

fn ensure_bind(bind: &Option<String>, n: usize) -> Result<(), ConfigError> {
    let b = bind.as_deref().ok_or_else(|| {
        ConfigError::Invalid(format!("input[{n}] of type syslog requires `bind`"))
    })?;
    if b.parse::<std::net::SocketAddr>().is_err() {
        return Err(ConfigError::Invalid(format!(
            "input[{n}].bind `{b}` is not a valid ip:port"
        )));
    }
    Ok(())
}

/// Backwards-compatible alias used by the docs and tests.
pub type FileInput = InputSpec;

/// Fully validated forwarder configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// gRPC endpoint of the Sable gateway.
    pub server: String,
    /// Stable identity assigned at enrollment.
    pub forwarder_id: String,
    pub spool_dir: PathBuf,
    pub state_dir: PathBuf,
    #[serde(default)]
    pub transport: Option<TransportSection>,
    #[serde(default)]
    pub spool: SpoolSection,
    #[serde(default)]
    pub input: Vec<InputSpec>,
    /// Optional host override; defaults to the system hostname.
    #[serde(default)]
    pub host: Option<String>,
}

impl Config {
    /// Parses and validates TOML source text.
    pub fn from_toml_str(src: &str, path_label: &str) -> Result<Self, ConfigError> {
        let cfg: Config = toml::from_str(src).map_err(|source| ConfigError::Parse {
            path: path_label.to_owned(),
            source,
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reads and validates a configuration file.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.display().to_string(),
            source,
        })?;
        let mut cfg = Self::from_toml_str(&text, &path.display().to_string())?;
        // Relative paths in the file are resolved against the file's directory,
        // not the process CWD: a systemd unit's WorkingDirectory is not a
        // contract the operator should have to know about.
        if let Some(dir) = path.parent() {
            let fix = |p: &mut PathBuf| {
                if p.is_relative() {
                    *p = dir.join(&*p);
                }
            };
            fix(&mut cfg.spool_dir);
            fix(&mut cfg.state_dir);
            if let Some(t) = cfg.transport.as_mut() {
                fix(&mut t.ca_file);
                fix(&mut t.cert_file);
                fix(&mut t.key_file);
                fix(&mut t.token_file);
            }
        }
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.server.is_empty() {
            return Err(ConfigError::Invalid("server is required".into()));
        }
        if !self.server.contains(':') {
            return Err(ConfigError::Invalid(
                "server must be `host:port` (for example ingest.example.com:8443)".into(),
            ));
        }
        if self.forwarder_id.trim().is_empty() {
            return Err(ConfigError::Invalid("forwarder_id is required".into()));
        }
        if self.spool.segment_bytes < 1024 {
            return Err(ConfigError::Invalid(
                "spool.segment_bytes must be at least 1024".into(),
            ));
        }
        if self.spool.max_bytes < self.spool.segment_bytes {
            return Err(ConfigError::Invalid(
                "spool.max_bytes must be >= spool.segment_bytes (need room for one segment)".into(),
            ));
        }
        let transport = self.transport.as_ref().ok_or_else(|| {
            ConfigError::Invalid("a [transport] section with TLS material is required".into())
        })?;
        transport.validate()?;

        if self.input.is_empty() {
            return Err(ConfigError::Invalid(
                "at least one [[input]] stanza is required".into(),
            ));
        }
        for (i, spec) in self.input.iter().enumerate() {
            spec.validate(i)?;
        }

        // Duplicate file globs would double-collect every line.
        let mut seen = std::collections::HashSet::new();
        for spec in &self.input {
            if let Some(p) = &spec.path {
                if !seen.insert(p.clone()) {
                    return Err(ConfigError::Invalid(format!(
                        "duplicate file input path `{p}`; each file must be collected once"
                    )));
                }
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn transport(&self) -> &TransportSection {
        // validate() guarantees presence; this avoids Option everywhere else.
        self.transport
            .as_ref()
            .expect("transport validated at load")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = r#"
server = "ingest.example.com:8443"
forwarder_id = "f-123"
spool_dir = "/var/lib/sable/spool"
state_dir = "/var/lib/sable/state"

[transport]
ca_file = "/etc/sable/ca.pem"
cert_file = "/etc/sable/f.pem"
key_file = "/etc/sable/f-key.pem"
token_file = "/etc/sable/token"
tls_server_name = "ingest.example.com"

[[input]]
type = "file"
path = "/var/log/nginx/*.log"
sourcetype = "access_combined"
"#;

    #[test]
    fn good_config_parses() {
        let c = Config::from_toml_str(GOOD, "test").expect("should parse");
        assert_eq!(c.input.len(), 1);
        assert_eq!(c.spool.overflow, Overflow::Throttle);
    }

    #[test]
    fn unknown_key_is_rejected() {
        let bad = GOOD.replace("spool_dir", "spool_dri");
        let err = Config::from_toml_str(&bad, "test").unwrap_err();
        assert!(err.to_string().contains("invalid TOML"), "{err}");
    }

    #[test]
    fn missing_transport_is_rejected() {
        // Strip the section textually: round-tripping through `toml::Value`
        // reorders tables and would turn this into a syntax error instead of
        // exercising the validation rule we are testing.
        let start = GOOD.find("[transport]").unwrap();
        let end = GOOD.find("[[input]]").unwrap();
        let without = format!("{}{}", &GOOD[..start], &GOOD[end..]);
        let err = Config::from_toml_str(&without, "test").unwrap_err();
        assert!(err.to_string().contains("transport"), "{err}");
    }

    #[test]
    fn file_input_requires_path() {
        let bad = GOOD.replace(r#"path = "/var/log/nginx/*.log""#, "");
        let err = Config::from_toml_str(&bad, "test").unwrap_err();
        assert!(err.to_string().contains("requires `path`"), "{err}");
    }

    #[test]
    fn syslog_requires_valid_bind() {
        let doc = GOOD.replace(
            r#"type = "file"
path = "/var/log/nginx/*.log""#,
            r#"type = "syslog_udp"
bind = "not-an-address""#,
        );
        let err = Config::from_toml_str(&doc, "test").unwrap_err();
        assert!(err.to_string().contains("not a valid ip:port"), "{err}");
    }

    #[test]
    fn duplicate_file_paths_rejected() {
        let doc = format!(
            "{GOOD}\n[[input]]\ntype = \"file\"\npath = \"/var/log/nginx/*.log\"\nsourcetype = \"x\"\n"
        );
        let err = Config::from_toml_str(&doc, "test").unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");
    }

    #[test]
    fn no_inputs_rejected() {
        let doc: String = GOOD.split("[[input]]").next().unwrap().to_string();
        let err = Config::from_toml_str(&doc, "test").unwrap_err();
        assert!(err.to_string().contains("at least one"), "{err}");
    }

    #[test]
    fn spool_smaller_than_segment_rejected() {
        let doc = format!("{GOOD}\n[spool]\nsegment_bytes = 1048576\nmax_bytes = 1024\n");
        let err = Config::from_toml_str(&doc, "test").unwrap_err();
        assert!(err.to_string().contains("max_bytes"), "{err}");
    }

    #[test]
    fn zero_ack_timeout_rejected() {
        let doc = GOOD.replace(
            r#"tls_server_name = "ingest.example.com""#,
            "tls_server_name = \"ingest.example.com\"\nack_timeout_secs = 0",
        );
        let err = Config::from_toml_str(&doc, "test").unwrap_err();
        assert!(err.to_string().contains("ack_timeout_secs"), "{err}");
    }

    #[test]
    fn relative_paths_resolve_against_config_dir() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fwd.toml");
        let doc = GOOD
            .replace("\"/var/lib/sable/spool\"", "\"spool\"")
            .replace("\"/var/lib/sable/state\"", "\"state\"");
        std::fs::write(&path, doc).unwrap();
        let c = Config::load(&path).expect("load");
        assert_eq!(c.spool_dir, dir.path().join("spool"));
    }
}
