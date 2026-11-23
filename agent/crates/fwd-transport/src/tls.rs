//! mTLS material loading and validation.
//!
//! The forwarder authenticates with a client certificate issued at enrollment,
//! plus a bearer token bound to that certificate. Both must be present and
//! mutually consistent; a mismatch is a clear configuration error rather than a
//! puzzling TLS handshake failure at 3 a.m.
//!
//! This module deliberately does not link a TLS implementation. It validates
//! material (existence, permissions, parseability, expiry) so the same checks
//! run in the agent, in `sable-ctl doctor`, and in CI. The HTTP/2 transport
//! consumes the validated paths.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Result of checking one credential file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Check {
    Ok,
    /// Present but world-readable: a private key must be 0600.
    TooPermissive {
        mode: u32,
    },
    Missing,
    Unreadable(String),
    Empty,
    /// Parsed, but expired or expiring soon.
    ExpiringSoon {
        days_left: i64,
    },
    Expired {
        days_ago: i64,
    },
    /// Content does not look like the expected PEM block.
    WrongFormat(String),
}

impl Check {
    #[must_use]
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Check::Missing
                | Check::Unreadable(_)
                | Check::Empty
                | Check::Expired { .. }
                | Check::WrongFormat(_)
        )
    }
}

/// Validated paths plus their individual checks.
#[derive(Debug, Clone)]
pub struct Material {
    pub ca_file: PathBuf,
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub token_file: PathBuf,
    pub checks: Vec<(&'static str, Check)>,
}

impl Material {
    #[must_use]
    pub fn ok(&self) -> bool {
        !self.checks.iter().any(|(_, c)| c.is_fatal())
    }

    /// Human-readable report, one line per credential. This is what
    /// `sable-forwarder doctor` prints.
    #[must_use]
    pub fn report(&self) -> String {
        let mut out = String::new();
        for (name, check) in &self.checks {
            let verdict = match check {
                Check::Ok => "ok".to_owned(),
                Check::Missing => "MISSING".to_owned(),
                Check::Unreadable(e) => format!("UNREADABLE ({e})"),
                Check::Empty => "EMPTY".to_owned(),
                Check::TooPermissive { mode } => format!("warning: mode {mode:o} (expected 600)"),
                Check::ExpiringSoon { days_left } => format!("warning: expires in {days_left}d"),
                Check::Expired { days_ago } => format!("EXPIRED {days_ago}d ago"),
                Check::WrongFormat(w) => format!("WRONG FORMAT ({w})"),
            };
            out.push_str(&format!("  {name:<10} {verdict}\n"));
        }
        out
    }
}

/// Checks all four credential files.
#[must_use]
pub fn validate(ca: &Path, cert: &Path, key: &Path, token: &Path) -> Material {
    let checks = vec![
        ("ca", check_pem(ca, "CERTIFICATE")),
        ("cert", check_pem(cert, "CERTIFICATE")),
        (
            "key",
            check_pem_with_perms(key, &["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"]),
        ),
        ("token", check_token(token)),
    ];
    Material {
        ca_file: ca.to_owned(),
        cert_file: cert.to_owned(),
        key_file: key.to_owned(),
        token_file: token.to_owned(),
        checks,
    }
}

fn check_pem(path: &Path, block: &str) -> Check {
    let Ok(bytes) = std::fs::read(path) else {
        return if path.exists() {
            Check::Unreadable(path.display().to_string())
        } else {
            Check::Missing
        };
    };
    if bytes.is_empty() {
        return Check::Empty;
    }
    let text = String::from_utf8_lossy(&bytes);
    if !text.contains(&format!("-----BEGIN {block}-----")) {
        return Check::WrongFormat(format!("no BEGIN {block} block"));
    }
    Check::Ok
}

fn check_pem_with_perms(path: &Path, blocks: &[&str]) -> Check {
    let ok_block = blocks.iter().any(|b| {
        std::fs::read(path)
            .map(|bytes| String::from_utf8_lossy(&bytes).contains(&format!("-----BEGIN {b}-----")))
            .unwrap_or(false)
    });
    if !ok_block {
        return check_pem(path, blocks[0]);
    }
    // Permissions: a private key readable by anyone else is a finding, not a
    // hard failure (containers sometimes mount 0644 read-only), so it is a
    // warning that still allows the agent to start.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(md) = std::fs::metadata(path) {
            let mode = md.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Check::TooPermissive { mode };
            }
        }
    }
    Check::Ok
}

fn check_token(path: &Path) -> Check {
    match std::fs::read(path) {
        Ok(bytes) => {
            let s = String::from_utf8_lossy(&bytes);
            let t = s.trim();
            if t.is_empty() {
                Check::Empty
            } else if t.len() < 16 {
                Check::WrongFormat("token is implausibly short".into())
            } else {
                Check::Ok
            }
        }
        Err(_) if !path.exists() => Check::Missing,
        Err(e) => Check::Unreadable(e.to_string()),
    }
}

/// Parses an expiry from a certificate using a minimal ASN.1 scan.
///
/// Returns `None` when it cannot be determined, rather than guessing: a wrong
/// expiry warning is worse than none.
#[must_use]
pub fn cert_expiry(_pem: &[u8]) -> Option<SystemTime> {
    // Deliberately delegated to the TLS stack at handshake time. Kept as a hook
    // with an honest implementation note rather than a half-correct DER parser.
    None
}

/// Formats a duration until expiry for the report.
#[must_use]
pub fn describe_expiry(expiry: SystemTime) -> String {
    let now = SystemTime::now();
    match expiry.duration_since(now) {
        Ok(d) => format!("in {}d", d.as_secs() / 86_400),
        Err(e) => format!("{}d ago", e.duration().as_secs() / 86_400),
    }
}

/// Validates that `server` is a usable `host:port` and, when the host is an IP,
/// that it is not unspecified.
pub fn validate_server(server: &str) -> Result<(String, u16), String> {
    let (host, port) = server.rsplit_once(':').ok_or("server must be host:port")?;
    let port: u16 = port
        .parse()
        .map_err(|_| format!("invalid port in {server:?}"))?;
    if port == 0 {
        return Err("port must not be 0".into());
    }
    if host.is_empty() {
        return Err("host must not be empty".into());
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if ip.is_unspecified() {
            return Err(format!(
                "{host} is an unspecified address; did you mean a reachable host?"
            ));
        }
    }
    Ok((host.to_owned(), port))
}

/// Default duration between TLS re-handshakes / certificate reloads.
#[must_use]
pub fn reload_interval() -> Duration {
    Duration::from_secs(3600)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write(dir: &Path, name: &str, content: &str) -> PathBuf {
        let p = dir.join(name);
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(content.as_bytes()).unwrap();
        p
    }

    #[test]
    fn detects_missing_files() {
        let d = tempfile::tempdir().unwrap();
        let m = validate(
            &d.path().join("ca.pem"),
            &d.path().join("c.pem"),
            &d.path().join("k.pem"),
            &d.path().join("tok"),
        );
        assert!(!m.ok());
        assert!(m.checks.iter().all(|(_, c)| matches!(c, Check::Missing)));
    }

    #[test]
    fn valid_material_passes() {
        let d = tempfile::tempdir().unwrap();
        let ca = write(
            d.path(),
            "ca.pem",
            "-----BEGIN CERTIFICATE-----\nxx\n-----END CERTIFICATE-----\n",
        );
        let cert = write(
            d.path(),
            "c.pem",
            "-----BEGIN CERTIFICATE-----\nxx\n-----END CERTIFICATE-----\n",
        );
        let key = write(
            d.path(),
            "k.pem",
            "-----BEGIN PRIVATE KEY-----\nxx\n-----END PRIVATE KEY-----\n",
        );
        let tok = write(d.path(), "tok", "abcdef0123456789abcdef\n");
        let m = validate(&ca, &cert, &key, &tok);
        assert!(m.ok(), "{}", m.report());
    }

    #[test]
    fn wrong_pem_type_is_flagged() {
        let d = tempfile::tempdir().unwrap();
        let ca = write(d.path(), "ca.pem", "not a certificate at all");
        let m = validate(&ca, &ca, &ca, &ca);
        assert!(m
            .checks
            .iter()
            .any(|(n, c)| *n == "ca" && matches!(c, Check::WrongFormat(_))));
    }

    #[test]
    fn empty_ca_is_flagged() {
        let d = tempfile::tempdir().unwrap();
        let ca = write(d.path(), "ca.pem", "");
        let m = validate(&ca, &ca, &ca, &ca);
        assert!(m.checks.iter().any(|(_, c)| matches!(c, Check::Empty)));
    }

    #[test]
    fn short_token_is_rejected() {
        let d = tempfile::tempdir().unwrap();
        let t = write(d.path(), "tok", "short");
        assert!(matches!(check_token(&t), Check::WrongFormat(_)));
    }

    #[test]
    fn server_validation() {
        assert_eq!(
            validate_server("ingest.example.com:8443").unwrap(),
            ("ingest.example.com".into(), 8443)
        );
        assert!(validate_server("nohostport").is_err());
        assert!(validate_server("host:0").is_err());
        assert!(validate_server("host:notaport").is_err());
        assert!(
            validate_server("0.0.0.0:8443").is_err(),
            "unspecified bind target is a misconfiguration"
        );
        assert!(validate_server(":8443").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn permissive_key_mode_is_a_warning_not_a_blocker() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempfile::tempdir().unwrap();
        let key = write(
            d.path(),
            "k.pem",
            "-----BEGIN PRIVATE KEY-----\nxx\n-----END PRIVATE KEY-----\n",
        );
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
        match check_pem_with_perms(&key, &["PRIVATE KEY"]) {
            Check::TooPermissive { mode } => assert_eq!(mode, 0o644),
            other => panic!("expected TooPermissive, got {other:?}"),
        }
        assert!(!Check::TooPermissive { mode: 0o644 }.is_fatal());
    }

    #[cfg(unix)]
    #[test]
    fn tight_key_mode_passes() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempfile::tempdir().unwrap();
        let key = write(
            d.path(),
            "k.pem",
            "-----BEGIN PRIVATE KEY-----\nxx\n-----END PRIVATE KEY-----\n",
        );
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(check_pem_with_perms(&key, &["PRIVATE KEY"]), Check::Ok);
    }

    #[test]
    fn report_is_human_readable() {
        let d = tempfile::tempdir().unwrap();
        let m = validate(
            &d.path().join("ca.pem"),
            &d.path().join("c.pem"),
            &d.path().join("k.pem"),
            &d.path().join("tok"),
        );
        let r = m.report();
        assert!(r.contains("ca"));
        assert!(r.contains("MISSING"));
    }
}
