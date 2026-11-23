//! End-to-end crash safety: kill the forwarder with `SIGKILL` while it is
//! actively spooling and prove that
//!
//! 1. the spool reopens without manual repair,
//! 2. every event still readable from the spool is byte-identical to a line in
//!    the source file (no torn or interleaved records), and
//! 3. the events form a contiguous prefix of the source — nothing was skipped,
//!    which is the property that makes at-least-once delivery honest.
//!
//! This exercises the real binary, not the library, because the failure mode
//! being defended against is a process dying between two syscalls. A unit test
//! cannot reproduce that.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn write_file(path: &Path, text: &str) {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    f.write_all(text.as_bytes()).unwrap();
}

fn append_lines(path: &Path, from: usize, count: usize) -> usize {
    let mut buf = String::with_capacity(count * 64);
    for i in from..from + count {
        buf.push_str(&format!(
            "2025-03-01T12:{:02}:{:02}Z host app[{i}]: request {} completed in {}ms\n",
            (i / 60) % 60,
            i % 60,
            i,
            i % 97
        ));
    }
    let n = buf.len();
    write_file(path, &buf);
    n
}

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "sable-crash-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(dir.join("spool")).unwrap();
        std::fs::create_dir_all(dir.join("state")).unwrap();
        std::fs::create_dir_all(dir.join("etc")).unwrap();
        std::fs::create_dir_all(dir.join("logs")).unwrap();
        Self { dir }
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.dir.join(rel)
    }

    /// Writes config plus placeholder credential files.
    ///
    /// The credentials only have to *exist and look like* PEM for the agent to
    /// start; nothing in this test talks to a network.
    fn config(&self) -> PathBuf {
        let ca = self.path("etc/ca.pem");
        write_file(
            &ca,
            "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
        );
        let cert = self.path("etc/forwarder.pem");
        write_file(
            &cert,
            "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
        );
        let key = self.path("etc/forwarder-key.pem");
        write_file(
            &key,
            "-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n",
        );
        let token = self.path("etc/token");
        write_file(&token, "0123456789abcdef0123456789abcdef\n");

        let cfg = self.path("etc/forwarder.toml");
        let text = format!(
            "server = \"127.0.0.1:8443\"\n\
             forwarder_id = \"test-forwarder\"\n\
             spool_dir = \"{}\"\n\
             state_dir = \"{}\"\n\
             \n\
             [spool]\n\
             segment_bytes = 262144\n\
             max_bytes = 33554432\n\
             fsync_bytes = 65536\n\
             \n\
             [transport]\n\
             ca_file = \"{}\"\n\
             cert_file = \"{}\"\n\
             key_file = \"{}\"\n\
             token_file = \"{}\"\n\
             tls_server_name = \"localhost\"\n\
             ack_timeout_secs = 5\n\
             batch_events = 256\n\
             batch_bytes = 65536\n\
             batch_linger_ms = 100\n\
             \n\
             [[input]]\n\
             type = \"file\"\n\
             path = \"{}/*.log\"\n\
             sourcetype = \"test_app\"\n",
            self.path("spool").display(),
            self.path("state").display(),
            ca.display(),
            cert.display(),
            key.display(),
            token.display(),
            self.path("logs").display(),
        );
        write_file(&cfg, &text);
        cfg
    }

    fn bin() -> &'static str {
        env!("CARGO_BIN_EXE_sable-forwarder")
    }

    fn spawn(&self, cfg: &Path) -> std::process::Child {
        Command::new(Self::bin())
            .arg("run")
            .arg(cfg)
            .env("SABLE_LOG", "warn")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("forwarder binary must start")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Reads every event currently in the spool, in order.
fn read_spool(spool_dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut segments: Vec<PathBuf> = std::fs::read_dir(spool_dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("seg-") && n.ends_with(".spool"))
        })
        .collect();
    segments.sort();

    for path in segments {
        let bytes = std::fs::read(&path).unwrap();
        let mut pos = 0usize;
        while pos + 8 <= bytes.len() {
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
            if len == 0 || pos + 8 + len > bytes.len() {
                break; // torn tail: expected after a hard kill
            }
            let body = &bytes[pos + 8..pos + 8 + len];
            if fwd_core::crc32c(body) != crc {
                break; // torn tail
            }
            if let Ok(events) = fwd_core::decode_events(body) {
                for e in events {
                    out.push(String::from_utf8_lossy(&e.raw).into_owned());
                }
            }
            pos += 8 + len;
        }
    }
    out
}

#[test]
fn sigkill_mid_write_loses_nothing_already_spooled() {
    let fx = Fixture::new();
    let cfg = fx.config();
    let log = fx.path("logs/app.log");

    // Enough data to span several segments and keep the agent busy.
    let total_lines = 20_000;
    append_lines(&log, 0, total_lines);

    let mut child = fx.spawn(&cfg);

    // Wait until the spool actually contains records, so the kill lands while
    // the collector is mid-stream rather than during startup.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut spooled = Vec::new();
    while Instant::now() < deadline {
        spooled = read_spool(&fx.path("spool"));
        if spooled.len() > 2_000 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        spooled.len() > 2_000,
        "forwarder did not spool enough data to make the test meaningful: {}",
        spooled.len()
    );

    // Keep writing during the kill so the agent is genuinely mid-batch.
    append_lines(&log, total_lines, 5_000);
    std::thread::sleep(Duration::from_millis(30));

    child.kill().expect("SIGKILL must be deliverable");
    child.wait().expect("reap the killed process");

    // (1) The spool must reopen without repair.
    let after_kill = read_spool(&fx.path("spool"));
    assert!(
        after_kill.len() >= spooled.len(),
        "kill lost spooled data: had {} before, {} after",
        spooled.len(),
        after_kill.len()
    );

    // (2) Every surviving event is an exact line from the source.
    let source = std::fs::read_to_string(&log).unwrap();
    let source_lines: Vec<&str> = source.lines().collect();
    for line in &after_kill {
        assert!(
            source_lines.contains(&line.as_str()),
            "spooled event is not a verbatim source line: {line:?}"
        );
    }

    // (3) No gaps: the spooled events are a prefix of the source, in order.
    for (i, line) in after_kill.iter().enumerate() {
        assert_eq!(
            line, source_lines[i],
            "gap or reordering at event {i} after a hard kill"
        );
    }
}

#[test]
fn restart_after_kill_loses_nothing_and_duplicates_only_the_uncheckpointed_tail() {
    let fx = Fixture::new();
    let cfg = fx.config();
    let log = fx.path("logs/app.log");

    let first_batch = 6_000;
    append_lines(&log, 0, first_batch);

    let mut child = fx.spawn(&cfg);
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if read_spool(&fx.path("spool")).len() > 1_000 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    child.kill().unwrap();
    child.wait().unwrap();

    // Restart against the same spool and state directory. The second run must
    // pick up from the persisted checkpoint: reading the file from the start
    // again would duplicate everything, which is the failure this test hunts.
    let mut restarted = fx.spawn(&cfg);
    std::thread::sleep(Duration::from_secs(3));
    restarted.kill().unwrap();
    restarted.wait().unwrap();

    let events = read_spool(&fx.path("spool"));

    // (1) Nothing is lost. This is the guarantee that matters.
    let source = std::fs::read_to_string(&log).unwrap();
    let source_lines: Vec<&str> = source.lines().collect();
    for (i, expected) in source_lines.iter().enumerate() {
        assert!(
            events.iter().any(|e| e == expected),
            "line {i} was lost across the restart: {expected:?}"
        );
    }

    // (2) Duplicates are bounded. Delivery is at-least-once: a hard kill can
    // re-send whatever was spooled after the last checkpoint write, which is at
    // most one checkpoint interval. It must not re-send the whole file, which
    // would mean the checkpoint was ignored entirely.
    let mut sorted = events.clone();
    sorted.sort();
    sorted.dedup();
    let duplicates = events.len() - sorted.len();
    assert!(
        duplicates < first_batch / 2,
        "restart re-sent {duplicates} of {first_batch} lines; \
         that is a whole-file re-read, not a checkpoint-window replay"
    );
}

#[test]
fn graceful_stop_does_not_duplicate_lines() {
    let fx = Fixture::new();
    let cfg = fx.config();
    let log = fx.path("logs/app.log");

    let total = 4_000;
    append_lines(&log, 0, total);

    let mut child = fx.spawn(&cfg);

    // Wait for it to catch up, then stop it the way systemd would.
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if read_spool(&fx.path("spool")).len() >= total {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // SIGTERM: the agent flushes, then commits checkpoints.
    #[cfg(unix)]
    {
        let status = Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status()
            .expect("kill must be available");
        assert!(status.success());
    }
    #[cfg(not(unix))]
    {
        child.kill().unwrap();
    }
    let _ = child.wait();

    // Restart and confirm it does not re-read what the graceful stop committed.
    let mut second = fx.spawn(&cfg);
    std::thread::sleep(Duration::from_secs(2));
    second.kill().unwrap();
    second.wait().unwrap();

    let events = read_spool(&fx.path("spool"));
    let mut sorted = events.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        events.len(),
        "graceful stop duplicated {} event(s); the checkpoint was not committed",
        events.len() - sorted.len()
    );
    assert_eq!(sorted.len(), total, "graceful stop lost events");
}
