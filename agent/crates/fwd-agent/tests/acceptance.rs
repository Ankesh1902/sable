//! Phase 2 acceptance measurements.
//!
//! These are marked `#[ignore]` because they take seconds and their thresholds
//! describe a *release* build on representative hardware. CI runs them
//! explicitly after `cargo build --release`; a developer runs them with
//! `cargo test --release -p fwd-agent --test acceptance -- --ignored`.
//!
//! Targets (from `docs/phase1/07-phase-plan.md`):
//!
//! | property            | target      |
//! |---------------------|-------------|
//! | tail throughput     | ≥ 150k lines/s |
//! | resident memory     | < 40 MiB    |
//! | static binary size  | < 12 MiB    |

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Generates `count` realistic fixed-width log lines and returns the bytes.
fn generate(count: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(count * 110);
    for i in 0..count {
        buf.extend_from_slice(
            format!(
                "10.0.0.{} - - [01/Mar/2025:12:{:02}:{:02} +0000] \"GET /api/v1/items/{} HTTP/1.1\" 200 {} \"-\" \"curl/8.4\"\n",
                i % 250,
                (i / 60) % 60,
                i % 60,
                i,
                100 + (i % 900),
            )
            .as_bytes(),
        );
    }
    buf
}

fn tempdir(tag: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!(
        "sable-acc-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
#[ignore = "acceptance measurement: run explicitly in release mode"]
fn tail_throughput_meets_target() {
    // Measured through the real reading path — tailer, splitter, UTF-8
    // validation and timestamp parsing — because those are what the 150k
    // lines/s figure describes. Spool writes are measured separately below so a
    // slow disk does not masquerade as slow tailing.
    use fwd_inputs::file_tail::{CheckpointStore, Tailer};
    use fwd_inputs::framing::{normalize_utf8, LineSplitter};
    use fwd_inputs::timestamp::parse;

    let dir = tempdir("tail");
    let path = dir.join("app.log");
    let lines = 400_000usize;
    let data = generate(lines);
    std::fs::write(&path, &data).unwrap();

    let store = CheckpointStore::default();
    let mut tailer = Tailer::open(&path, &store).unwrap();
    let mut splitter = LineSplitter::new(256 * 1024);

    let start = Instant::now();
    let mut seen = 0usize;
    loop {
        let read = tailer.read_chunk(256 * 1024).unwrap();
        if read.data.is_empty() {
            if read.event.is_none() {
                break;
            }
            continue;
        }
        for line in splitter.push(&read.data) {
            // The full per-line work a file input performs.
            let (text, _) = normalize_utf8(&line);
            let _ = parse(&text);
            seen += 1;
        }
    }
    for line in splitter.push(b"") {
        let _ = line;
    }
    let elapsed = start.elapsed();
    let per_sec = seen as f64 / elapsed.as_secs_f64();

    println!(
        "tail throughput: {:.0} lines/s ({seen} lines in {:?})",
        per_sec, elapsed
    );
    std::fs::remove_dir_all(&dir).ok();

    assert!(seen >= lines, "only {seen} of {lines} lines were read");
    assert!(
        per_sec >= 150_000.0,
        "tail throughput {:.0} lines/s is below the 150k lines/s target",
        per_sec
    );
}

#[test]
#[ignore = "acceptance measurement: run explicitly in release mode"]
fn spool_write_throughput_is_not_the_bottleneck() {
    use fwd_core::{encode_events, Event};
    use fwd_spool::Spool;

    let dir = tempdir("spool");
    // A 256 MiB spool with 8 MiB segments keeps the test inside a container.
    let spool = Spool::open(&dir, 256 * 1024 * 1024, 8 * 1024 * 1024, 4 * 1024 * 1024).unwrap();

    let batch: Vec<u8> = generate(500);
    let frame = encode_events(
        &batch
            .split_inclusive(|&b| b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| Event::new(0, "h", "/var/log/app.log", "access", l.to_vec()))
            .collect::<Vec<_>>(),
    )
    .unwrap();

    let batches = 2_000usize;
    let start = Instant::now();
    for _ in 0..batches {
        spool.append(&frame).unwrap();
    }
    spool.sync().unwrap();
    let elapsed = start.elapsed();
    let events = batches * 500;
    let per_sec = events as f64 / elapsed.as_secs_f64();

    println!(
        "spool write: {:.0} events/s ({events} events in {:?})",
        per_sec, elapsed
    );
    std::fs::remove_dir_all(&dir).ok();

    // The spool must comfortably outrun the tailer, or it becomes the ceiling
    // on end-to-end throughput.
    assert!(
        per_sec >= 150_000.0,
        "spool write {:.0} events/s is below the 150k lines/s target",
        per_sec
    );
}

/// Peak resident set size of `pid`, in bytes, once the process has settled.
#[cfg(target_os = "linux")]
fn peak_rss_bytes(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kib * 1024);
        }
    }
    None
}

#[test]
#[ignore = "acceptance measurement: Linux only, needs the built binary"]
#[cfg(target_os = "linux")]
fn resident_memory_stays_under_40_mib() {
    let dir = tempdir("rss");
    let logs = dir.join("logs");
    let spool = dir.join("spool");
    let state = dir.join("state");
    let etc = dir.join("etc");
    for d in [&logs, &spool, &state, &etc] {
        std::fs::create_dir_all(d).unwrap();
    }

    let ca = etc.join("ca.pem");
    std::fs::write(
        &ca,
        "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let cert = etc.join("forwarder.pem");
    std::fs::write(
        &cert,
        "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let key = etc.join("forwarder-key.pem");
    std::fs::write(
        &key,
        "-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n",
    )
    .unwrap();
    let token = etc.join("token");
    std::fs::write(&token, "0123456789abcdef0123456789abcdef\n").unwrap();

    let cfg = etc.join("forwarder.toml");
    std::fs::write(
        &cfg,
        format!(
            "server = \"127.0.0.1:8443\"\nforwarder_id = \"rss\"\n\
             spool_dir = \"{}\"\nstate_dir = \"{}\"\n\
             [spool]\nsegment_bytes = 4194304\nmax_bytes = 67108864\n\n\
             [transport]\nca_file = \"{}\"\ncert_file = \"{}\"\nkey_file = \"{}\"\n\
             token_file = \"{}\"\ntls_server_name = \"localhost\"\n\n\
             [[input]]\ntype = \"file\"\npath = \"{}/*.log\"\nsourcetype = \"access\"\n",
            spool.display(),
            state.display(),
            ca.display(),
            cert.display(),
            key.display(),
            token.display(),
            logs.display(),
        ),
    )
    .unwrap();

    // A large file plus continuous appends: the agent must stay flat rather
    // than growing with the amount of data it has seen.
    let log = logs.join("app.log");
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)
        .unwrap();
    f.write_all(&generate(200_000)).unwrap();
    drop(f);

    let mut child = Command::new(env!("CARGO_BIN_EXE_sable-forwarder"))
        .arg("run")
        .arg(&cfg)
        .env("SABLE_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("forwarder must start");

    // Let it ingest, then keep feeding it while sampling memory, so the peak
    // reflects sustained work rather than startup.
    std::thread::sleep(Duration::from_secs(3));
    let mut worst = 0u64;
    for round in 0..6 {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        f.write_all(&generate(50_000)).unwrap();
        drop(f);
        std::thread::sleep(Duration::from_millis(700));
        worst = worst.max(peak_rss_bytes(child.id()).unwrap_or(0));
        if round == 0 {
            assert!(worst > 0, "could not read VmHWM; not a Linux target?");
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    std::fs::remove_dir_all(&dir).ok();

    let mib = worst as f64 / (1024.0 * 1024.0);
    println!("peak RSS: {mib:.1} MiB");
    assert!(
        worst < 40 * 1024 * 1024,
        "peak RSS {mib:.1} MiB exceeds the 40 MiB target"
    );
}
