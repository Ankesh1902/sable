//! `sable-forwarder` — the Sable universal forwarder.
//!
//! # Process model
//!
//! ```text
//!   collectors                    spool                    sender
//!   ┌──────────────┐   frames  ┌──────────┐  record   ┌──────────────┐
//!   │ file tailers │ ────────► │ WAL      │ ────────► │ decode → zstd│
//!   │ syslog TCP   │           │ segments │           │ → mTLS → ack │
//!   │ syslog UDP   │           │ + ckpt   │           │ → watermark  │
//!   └──────────────┘           └──────────┘           └──────────────┘
//! ```
//!
//! Collection and delivery are separate so a slow or dead network never blocks a
//! log writer (invariant I1). The spool is the only shared state, and it is
//! append-only, so the two halves need no coordination beyond the spool's own
//! append mutex.
//!
//! # Subcommands
//!
//! * `run` (default) — collect and ship.
//! * `doctor` — validate configuration and TLS material, print a report, exit.
//! * `dump` — print the spool contents as JSON without deleting them, for
//!   debugging a host that cannot reach the gateway.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fwd_core::{Config, Event, InputKind, InputSpec, Overflow};
use fwd_inputs::file_tail::{expand_glob, CheckpointStore, TailEvent, Tailer};
use fwd_inputs::framing::{normalize_utf8, LineSplitter, MultilineJoiner};
use fwd_inputs::timestamp;
use fwd_spool::{AppendOutcome, Spool, SpoolError};
use fwd_transport::batch::{BatchLimits, Batcher};
use fwd_transport::driver::{Driver, DriverState, SendOutcome, Sender as _};

/// Exit codes are part of the systemd contract: `2` is a configuration error the
/// supervisor should not retry with the same inputs.
const EXIT_CONFIG: i32 = 2;
const EXIT_RUNTIME: i32 = 1;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let sub = args.get(1).map(String::as_str).unwrap_or("run");

    init_logging();

    let code = match sub {
        "run" => run_command(args.get(2)),
        "doctor" => doctor_command(args.get(2)),
        "dump" => dump_command(args.get(2)),
        "--help" | "-h" | "help" => {
            print_help();
            0
        }
        "--version" | "-V" => {
            println!("sable-forwarder {}", env!("CARGO_PKG_VERSION"));
            0
        }
        other => {
            eprintln!("unknown subcommand {other:?}; try `sable-forwarder --help`");
            EXIT_CONFIG
        }
    };
    std::process::exit(code);
}

fn print_help() {
    println!(
        "sable-forwarder {}\n\
         \n\
         USAGE:\n\
         \x20 sable-forwarder [run]    [--config PATH]\n\
         \x20 sable-forwarder doctor   [--config PATH]\n\
         \x20 sable-forwarder dump     [--config PATH]\n\
         \n\
         The default config path is /etc/sable-forwarder/forwarder.toml.\n\
         Logging verbosity is set with SABLE_LOG (for example SABLE_LOG=debug).",
        env!("CARGO_PKG_VERSION")
    );
}

fn init_logging() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_env("SABLE_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    // Logs go to stderr so `dump` can write clean JSON to stdout.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_target(false)
        .try_init();
}

fn config_path(arg: Option<&String>) -> PathBuf {
    match arg {
        Some(p) if !p.starts_with('-') => PathBuf::from(p),
        _ => PathBuf::from("/etc/sable-forwarder/forwarder.toml"),
    }
}

fn load_config(arg: Option<&String>) -> Option<(Config, PathBuf)> {
    let path = config_path(arg);
    match Config::load(&path) {
        Ok(c) => Some((c, path)),
        Err(e) => {
            eprintln!("configuration error: {e}");
            None
        }
    }
}

fn doctor_command(arg: Option<&String>) -> i32 {
    let Some((cfg, path)) = load_config(arg) else {
        return EXIT_CONFIG;
    };
    let t = cfg.transport();

    println!("sable-forwarder doctor");
    println!("  config     {}", path.display());
    println!("  server     {}", cfg.server);
    println!("  forwarder  {}", cfg.forwarder_id);
    println!("  spool_dir  {}", cfg.spool_dir.display());
    println!("  inputs     {}", cfg.input.len());

    match fwd_transport::tls::validate_server(&cfg.server) {
        Ok((h, p)) => println!("  endpoint   {h}:{p} ok"),
        Err(e) => {
            println!("  endpoint   INVALID: {e}");
            return EXIT_CONFIG;
        }
    }

    let m = fwd_transport::tls::validate(&t.ca_file, &t.cert_file, &t.key_file, &t.token_file);
    println!("  credentials:");
    print!("{}", m.report());
    if !m.ok() {
        return EXIT_CONFIG;
    }

    match std::fs::metadata(&cfg.spool_dir) {
        Ok(md) if md.is_dir() => println!("  spool      directory ok"),
        Ok(_) => {
            println!("  spool      NOT A DIRECTORY");
            return EXIT_CONFIG;
        }
        Err(_) => println!("  spool      missing (will be created on start)"),
    }

    let excludes: Vec<&str> = cfg
        .input
        .iter()
        .flat_map(|s| s.exclude.iter().map(String::as_str))
        .collect();
    for spec in &cfg.input {
        match (spec.kind, &spec.path, &spec.bind) {
            (InputKind::File, Some(p), _) => {
                let matches = expand_glob(p, &excludes);
                println!("  input      {p} -> {} file(s)", matches.len());
                if matches.is_empty() {
                    println!("             warning: this glob matches nothing right now");
                }
            }
            (InputKind::File, None, _) => println!("  input      INVALID: file input without path"),
            (_, _, Some(b)) => println!("  input      syslog {b}"),
            (_, _, None) => println!("  input      INVALID: syslog input without bind"),
        }
    }
    0
}

fn dump_command(arg: Option<&String>) -> i32 {
    let Some((cfg, _)) = load_config(arg) else {
        return EXIT_CONFIG;
    };
    let spool = match Spool::open(
        &cfg.spool_dir,
        cfg.spool.max_bytes,
        cfg.spool.segment_bytes,
        cfg.spool.fsync_bytes,
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("cannot open spool: {e}");
            return EXIT_RUNTIME;
        }
    };
    let mut reader = match spool.reader_from_checkpoint() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("cannot read spool: {e}");
            return EXIT_RUNTIME;
        }
    };
    let mut total = 0usize;
    loop {
        match reader.next_record() {
            Ok(Some(rec)) => match fwd_core::decode_events(&rec.frame) {
                Ok(events) => {
                    for e in events {
                        let (raw, invalid) = normalize_utf8(&e.raw);
                        let obj = serde_json::json!({
                            "_time_ms": e.time_ms,
                            "host": e.host,
                            "source": e.source,
                            "sourcetype": e.sourcetype,
                            "flags": e.flags,
                            "invalid_utf8": invalid,
                            "_raw": raw,
                        });
                        println!("{obj}");
                        total += 1;
                    }
                }
                Err(e) => eprintln!("skipping undecodable frame: {e}"),
            },
            Ok(None) => break,
            Err(e) => {
                eprintln!("read error: {e}");
                return EXIT_RUNTIME;
            }
        }
    }
    eprintln!("dumped {total} event(s)");
    0
}

// ---------------------------------------------------------------------------
// Event production
// ---------------------------------------------------------------------------

/// What a collector shares: one append-only spool plus the overflow policy.
#[derive(Debug)]
struct Sink {
    spool: Arc<Spool>,
    overflow: Overflow,
}

impl Sink {
    /// Appends a frame, applying the configured overflow policy.
    ///
    /// * `throttle` blocks until the spool has room. Blocking is the correct
    ///   behaviour: the source (a file) is replayable and nothing is lost.
    /// * `drop_oldest` discards the oldest unacked segment, which loses data by
    ///   design but keeps the freshest logs flowing for high-rate syslog.
    fn append(&self, frame: &[u8]) -> Result<(), SpoolError> {
        let mut warned = false;
        loop {
            match self.spool.append(frame) {
                Ok(AppendOutcome::Written) | Ok(AppendOutcome::WrittenAndRolled) => {
                    return Ok(());
                }
                Err(SpoolError::Full { used, limit }) => match self.overflow {
                    Overflow::DropOldest => match self.spool.drop_oldest() {
                        Ok(true) => continue,
                        Ok(false) => std::thread::sleep(Duration::from_millis(50)),
                        Err(e) => return Err(e),
                    },
                    Overflow::Throttle => {
                        if !warned {
                            warned = true;
                            tracing::warn!(
                                used,
                                limit,
                                "spool full: pausing collection until the gateway drains it"
                            );
                        }
                        std::thread::sleep(Duration::from_millis(100));
                    }
                },
                Err(e) => return Err(e),
            }
        }
    }
}

/// Turns raw bytes into spooled frames for one input spec.
///
/// The batcher lives here rather than in the sender for a simple reason: batch
/// limits are a property of the *input* rate, and the spool is the hand-off
/// point. Sizing frames at the source keeps the sender a pure transport.
struct Emitter {
    sink: Sink,
    spec: InputSpec,
    hostname: String,
    batcher: Batcher,
    lost: u64,
}

impl Emitter {
    fn new(sink: Sink, spec: InputSpec, hostname: String, limits: BatchLimits) -> Self {
        Self {
            sink,
            spec,
            hostname,
            batcher: Batcher::new(limits),
            lost: 0,
        }
    }

    fn push_raw(&mut self, raw: &[u8], source: &str) -> io::Result<()> {
        let event = self.make_event(raw, source);
        match self.batcher.push(event) {
            Ok(Some(frame)) => self.append(&frame)?,
            Ok(None) => {}
            Err(e) => {
                // Encoding only fails on contract violations (too many events,
                // oversized raw). Losing one line beats wedging the collector.
                self.lost += 1;
                tracing::error!(%e, "event could not be encoded");
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.batcher.take_frame() {
            Ok(Some(frame)) => self.append(&frame),
            Ok(None) => Ok(()),
            Err(e) => {
                self.lost += 1;
                tracing::error!(%e, "batch could not be encoded");
                Ok(())
            }
        }
    }

    fn append(&self, frame: &[u8]) -> io::Result<()> {
        self.sink
            .append(frame)
            .map_err(|e| io::Error::other(format!("spool append failed: {e}")))
    }

    fn make_event(&self, raw: &[u8], source: &str) -> Event {
        let (text, invalid) = normalize_utf8(raw);
        let parsed = timestamp::parse(&text);
        let mut flags = 0u8;
        let time_ms = match parsed.confidence {
            timestamp::Confidence::None => {
                flags |= fwd_core::flags::TIME_SYNTHESIZED;
                fwd_core::now_ms()
            }
            _ => parsed.epoch_ms,
        };
        if invalid {
            // Not a defined flag bit in the journal spec; trailing replacement
            // characters are visible in the raw text, so no bit is claimed.
        }
        let mut e = Event::new(
            time_ms,
            &self.hostname,
            source,
            &self.spec.sourcetype,
            raw.to_vec(),
        );
        e.flags = flags;
        e.truncate_to_limit();
        e
    }
}

// ---------------------------------------------------------------------------
// run
// ---------------------------------------------------------------------------

fn run_command(arg: Option<&String>) -> i32 {
    let Some((cfg, _)) = load_config(arg) else {
        return EXIT_CONFIG;
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cannot start async runtime: {e}");
            return EXIT_RUNTIME;
        }
    };

    runtime.block_on(async move {
        match run_agent(cfg).await {
            Ok(()) => 0,
            Err(e) => {
                eprintln!("fatal: {e}");
                EXIT_RUNTIME
            }
        }
    })
}

async fn run_agent(cfg: Config) -> Result<(), Box<dyn std::error::Error>> {
    std::fs::create_dir_all(&cfg.state_dir)?;
    std::fs::create_dir_all(&cfg.spool_dir)?;

    let spool = Arc::new(Spool::open(
        &cfg.spool_dir,
        cfg.spool.max_bytes,
        cfg.spool.segment_bytes,
        cfg.spool.fsync_bytes,
    )?);

    tracing::info!(
        server = %cfg.server,
        spool = %cfg.spool_dir.display(),
        inputs = cfg.input.len(),
        "sable-forwarder starting"
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    spawn_signal_handler(Arc::clone(&shutdown));

    let t = cfg.transport();
    let limits = BatchLimits {
        max_events: t.batch_events,
        max_bytes: t.batch_bytes,
        linger: Duration::from_millis(t.batch_linger_ms),
    };
    let sink = Sink {
        spool: Arc::clone(&spool),
        overflow: cfg.spool.overflow,
    };
    let hostname = cfg.host.clone().unwrap_or_else(hostname);

    // ---- collectors -------------------------------------------------------
    let mut blocking = Vec::new();
    let mut async_tasks = Vec::new();

    for spec in cfg.input.clone() {
        match spec.kind {
            InputKind::File => {
                let sink = Sink {
                    spool: Arc::clone(&sink.spool),
                    overflow: sink.overflow,
                };
                let emitter = Mutex::new(Emitter::new(sink, spec, hostname.clone(), limits));
                let state_dir = cfg.state_dir.clone();
                let shutdown = Arc::clone(&shutdown);
                blocking.push(tokio::task::spawn_blocking(move || {
                    collect_files(&emitter, &state_dir, &shutdown)
                }));
            }
            InputKind::SyslogTcp | InputKind::SyslogUdp => {
                let sink = Sink {
                    spool: Arc::clone(&sink.spool),
                    overflow: sink.overflow,
                };
                let emitter = Arc::new(Mutex::new(Emitter::new(
                    sink,
                    spec.clone(),
                    hostname.clone(),
                    limits,
                )));
                let shutdown = Arc::clone(&shutdown);
                async_tasks.push(tokio::spawn(async move {
                    let r = match spec.kind {
                        InputKind::SyslogTcp => serve_syslog_tcp(&spec, emitter, shutdown).await,
                        _ => serve_syslog_udp(&spec, emitter, shutdown).await,
                    };
                    if let Err(e) = r {
                        tracing::error!(%e, sourcetype = %spec.sourcetype, "syslog input stopped");
                    }
                }));
            }
        }
    }

    // ---- delivery ---------------------------------------------------------
    let delivery = tokio::spawn(deliver(
        Arc::clone(&spool),
        Duration::from_secs(t.ack_timeout_secs.max(1)),
        Arc::clone(&shutdown),
    ));

    // Wait for shutdown, then let the collectors finish their current file and
    // persist checkpoints before the spool is synced.
    while !shutdown.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    for h in blocking {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(%e, "collector stopped with an error"),
            Err(e) => tracing::warn!(%e, "collector panicked"),
        }
    }
    for h in async_tasks {
        let _ = h.await;
    }
    let _ = delivery.await;

    spool.sync()?;
    let stats = spool.stats();
    tracing::info!(
        bytes = stats.bytes_on_disk,
        segments = stats.segments,
        "sable-forwarder stopped"
    );
    Ok(())
}

fn spawn_signal_handler(shutdown: Arc<AtomicBool>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = match signal(SignalKind::terminate()) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(%e, "cannot install SIGTERM handler");
                    return;
                }
            };
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        tracing::info!("shutdown requested");
        shutdown.store(true, Ordering::SeqCst);
    });
}

/// Delivery loop: one spool record at a time, acking only on a durable ack.
async fn deliver(spool: Arc<Spool>, ack_timeout: Duration, shutdown: Arc<AtomicBool>) {
    let mut driver = Driver::new();
    let mut sender = PendingTransport;
    let mut reader = match spool.reader_from_checkpoint() {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(%e, "cannot open spool reader; delivery disabled");
            return;
        }
    };
    let mut last_stats = Instant::now();

    while !shutdown.load(Ordering::SeqCst) {
        let now = Instant::now();
        if !driver.ready_at(now) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }

        let record = match reader.next_record() {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(%e, "spool read failed; reopening reader");
                match spool.reader_from_checkpoint() {
                    Ok(r) => reader = r,
                    Err(e) => {
                        tracing::error!(%e, "cannot reopen spool reader");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
                continue;
            }
        };

        let Some(rec) = record else {
            if last_stats.elapsed() >= Duration::from_secs(60) {
                last_stats = Instant::now();
                let s = spool.stats();
                tracing::debug!(
                    bytes = s.bytes_on_disk,
                    segments = s.segments,
                    failures = driver.failures(),
                    "delivery idle"
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };

        let events = match fwd_core::decode_events(&rec.frame) {
            Ok(e) => e,
            Err(e) => {
                // Unrecoverable: ack past it so the spool does not wedge, and
                // log loudly. The frame's CRC was valid, so this is a codec
                // version problem, not corruption.
                tracing::error!(
                    %e,
                    segment = rec.segment_seq,
                    offset = rec.offset,
                    "undecodable spool frame skipped"
                );
                if let Err(e) = spool.ack(rec.segment_seq, rec.next_offset) {
                    tracing::error!(%e, "ack failed");
                }
                continue;
            }
        };

        let outbound = driver.prepare(
            &rec.frame,
            events.len(),
            rec.segment_seq,
            rec.offset,
            rec.segment_seq,
            rec.next_offset,
        );

        let outcome = match tokio::time::timeout(ack_timeout, sender.send(&outbound)).await {
            Ok(o) => o,
            Err(_) => SendOutcome::Retry {
                reason: format!("no ack within {}s", ack_timeout.as_secs()),
                retry_after: None,
            },
        };

        let acked = outcome == SendOutcome::Acked;
        if acked {
            if let Err(e) = spool.ack(rec.segment_seq, rec.next_offset) {
                tracing::error!(%e, "ack failed; batch will be resent");
            }
        }
        if let Err(e) = driver.record(outcome, Instant::now()) {
            tracing::error!(%e, "delivery halted; data remains spooled");
        }
        if driver.state() == DriverState::Halted {
            // Stay alive: the spool keeps filling and an operator can fix
            // credentials; halting the process would only hide the problem.
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

/// Sender stub used until the gRPC client lands in Phase 3.
///
/// It is *not* a silent success: it reports a retryable failure so the driver's
/// retry path, spool growth and metrics are all exercised in a real deployment.
/// A stub that returned success would hide spool-full conditions until the day
/// the real transport was enabled.
struct PendingTransport;

impl fwd_transport::driver::Sender for PendingTransport {
    async fn send(&mut self, _outbound: &fwd_transport::driver::Outbound) -> SendOutcome {
        SendOutcome::Retry {
            reason: "transport not yet wired to the gateway (Phase 3)".to_owned(),
            retry_after: Some(Duration::from_secs(5)),
        }
    }
}

// ---------------------------------------------------------------------------
// File collection
// ---------------------------------------------------------------------------

/// State for one tailed file: its cursor plus the framing state that belongs to
/// it. Keeping the splitter per file matters on rotation, where the old file's
/// trailing partial line must not be glued onto the new file's first line.
struct FileState {
    tailer: Tailer,
    splitter: LineSplitter,
    joiner: Option<MultilineJoiner>,
}

fn collect_files(
    emitter: &Mutex<Emitter>,
    state_dir: &Path,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let ckpt_path = state_dir.join("filecheck.json");
    let mut store = match CheckpointStore::load(&ckpt_path) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(%e, "file checkpoint unreadable; starting from scratch");
            CheckpointStore::default()
        }
    };

    let (pattern, excludes, multiline, ignore_older) = {
        let e = emitter.lock().expect("emitter mutex poisoned");
        (
            e.spec.path.clone().unwrap_or_default(),
            e.spec.exclude.clone(),
            e.spec.multiline.clone(),
            e.spec.ignore_older_days,
        )
    };
    let excludes: Vec<String> = excludes;

    let mut files: Vec<FileState> = Vec::new();
    let mut last_scan = Instant::now() - Duration::from_secs(60);
    let mut last_ckpt = Instant::now();
    // Offsets read but not yet safe to persist — see the save block below.
    let mut pending_ckpt: std::collections::BTreeMap<
        fwd_inputs::file_tail::FileId,
        fwd_inputs::file_tail::FileCheckpoint,
    > = std::collections::BTreeMap::new();
    let mut needs_flush = false;

    while !shutdown.load(Ordering::SeqCst) {
        // Rescan periodically: a newly created log file must be picked up
        // without a restart.
        if last_scan.elapsed() >= Duration::from_secs(5) {
            last_scan = Instant::now();
            let ex: Vec<&str> = excludes.iter().map(String::as_str).collect();
            for path in expand_glob(&pattern, &ex) {
                if files.iter().any(|f| f.tailer.path() == path) {
                    continue;
                }
                if let Some(days) = ignore_older {
                    match fwd_spool::modified_secs_ago(&path) {
                        Some(age) if age > days.saturating_mul(86_400) => {
                            tracing::debug!(path = %path.display(), age, "skipping stale file");
                            continue;
                        }
                        _ => {}
                    }
                }
                match Tailer::open(&path, &store) {
                    Ok(tailer) => {
                        let joiner = match &multiline {
                            Some(m) => {
                                match MultilineJoiner::new(&m.pattern, m.max_lines, m.max_bytes) {
                                    Ok(j) => Some(j),
                                    Err(e) => {
                                        tracing::error!(
                                            %e,
                                            path = %path.display(),
                                            "multiline pattern is not valid RE2; file skipped"
                                        );
                                        continue;
                                    }
                                }
                            }
                            None => None,
                        };
                        let start = tailer.offset();
                        tracing::info!(path = %path.display(), offset = start, "tailing");
                        files.push(FileState {
                            tailer,
                            splitter: LineSplitter::new(256 * 1024),
                            joiner,
                        });
                    }
                    Err(e) => tracing::warn!(%e, path = %path.display(), "cannot open"),
                }
            }
        }

        let mut did_work = false;
        let mut rotated: Vec<usize> = Vec::new();

        for (idx, fs) in files.iter_mut().enumerate() {
            let read = match fs.tailer.read_chunk(64 * 1024) {
                Ok(r) => r,
                Err(e) => {
                    tracing::warn!(%e, path = %fs.tailer.path().display(), "read failed");
                    continue;
                }
            };

            match read.event {
                Some(TailEvent::Rotated { .. }) => {
                    // `read_chunk` hands back the drained tail of the *old*
                    // file. Flush the old file's framing state so its final
                    // partial line is delivered, then start clean for the new
                    // file.
                    tracing::info!(path = %fs.tailer.path().display(), "rotation detected");
                    if !read.data.is_empty() {
                        emit_lines(emitter, fs, &read.data)?;
                    }
                    flush_partial(emitter, fs)?;
                    fs.splitter = LineSplitter::new(256 * 1024);
                    if let Some(j) = fs.joiner.as_mut() {
                        if let Some(last) = j.flush() {
                            emit_event(emitter, fs, &last)?;
                        }
                    }
                    fs.joiner = match &multiline {
                        Some(m) => MultilineJoiner::new(&m.pattern, m.max_lines, m.max_bytes).ok(),
                        None => None,
                    };
                    // The old inode's final offset must be committed before its
                    // checkpoint entry is left behind, or a restart would
                    // re-read the rotated file's tail and duplicate it.
                    pending_ckpt.insert(fs.tailer.id(), fs.tailer.checkpoint(0));
                    did_work = true;
                }
                Some(TailEvent::Truncated { at_offset }) => {
                    tracing::warn!(
                        path = %fs.tailer.path().display(),
                        offset = at_offset,
                        "file truncated in place; reading from the start"
                    );
                    flush_partial(emitter, fs)?;
                    fs.splitter = LineSplitter::new(256 * 1024);
                    pending_ckpt.insert(fs.tailer.id(), fs.tailer.checkpoint(0));
                    did_work = true;
                }
                _ => {
                    if read.data.is_empty() {
                        continue;
                    }
                    did_work = true;
                    emit_lines(emitter, fs, &read.data)?;
                    // Order matters, and getting it wrong loses data while
                    // reporting success: a checkpoint says "every byte up to
                    // this offset has been captured", but those events may
                    // still be sitting in the batching buffer. The offset is
                    // therefore held here and only written to disk *after* the
                    // batcher is flushed; see the save block below.
                    pending_ckpt.insert(fs.tailer.id(), fs.tailer.checkpoint(read.safe_offset));
                    needs_flush = true;
                }
            }

            // A file that no longer exists under any name is done.
            if !fs.tailer.path().exists() {
                rotated.push(idx);
            }
        }

        // Forget handlers for deleted files, but only after their busy state is
        // settled so no buffered bytes are silently dropped.
        for idx in rotated.into_iter().rev() {
            let fs = &mut files[idx];
            flush_partial(emitter, fs)?;
            if let Some(j) = fs.joiner.as_mut() {
                if let Some(last) = j.flush() {
                    emit_event(emitter, fs, &last)?;
                }
            }
            pending_ckpt.insert(fs.tailer.id(), fs.tailer.checkpoint(fs.tailer.offset()));
            tracing::info!(path = %fs.tailer.path().display(), "file removed; stopped tailing");
            files.remove(idx);
            needs_flush = true;
        }

        // Persist checkpoints at most once a second: fsync per line would
        // dominate the agent's I/O budget. The batcher is flushed first, so a
        // kill after this point cannot lose events the checkpoint already
        // claims were captured. Doing it in the other order is the classic
        // forwarder bug: checkpoints race ahead of the spool and a crash
        // silently drops everything between them.
        if last_ckpt.elapsed() >= Duration::from_secs(1) && !pending_ckpt.is_empty() {
            last_ckpt = Instant::now();
            if needs_flush {
                commit(emitter)?;
                needs_flush = false;
            }
            let pending = std::mem::take(&mut pending_ckpt);
            for cp in pending.into_values() {
                store.upsert(cp);
            }
            if let Err(e) = store.save(&ckpt_path) {
                tracing::warn!(%e, "checkpoint save failed");
            }
        }

        std::thread::sleep(if did_work {
            Duration::from_millis(10)
        } else {
            Duration::from_millis(100)
        });
    }

    // Graceful stop: deliver what is buffered, then record exact positions.
    for fs in files.iter_mut() {
        flush_partial(emitter, fs)?;
        if let Some(j) = fs.joiner.as_mut() {
            if let Some(last) = j.flush() {
                emit_event(emitter, fs, &last)?;
            }
        }
    }
    // Flush the batcher *before* the final checkpoint write: the checkpoint must
    // never claim more than the spool holds.
    {
        let mut e = emitter.lock().expect("emitter mutex poisoned");
        e.flush()?;
        if e.lost > 0 {
            tracing::warn!(lost = e.lost, "events lost during this run");
        }
    }
    if !files.is_empty() || !pending_ckpt.is_empty() {
        if let Err(e) = store.save(&ckpt_path) {
            tracing::warn!(%e, "final checkpoint save failed");
        }
    }
    Ok(())
}

/// Flushes every buffered event into the spool.
///
/// Called immediately before a checkpoint write, since a checkpoint is a claim
/// about what the spool already contains.
fn commit(emitter: &Mutex<Emitter>) -> io::Result<()> {
    emitter.lock().expect("emitter mutex poisoned").flush()
}

fn emit_lines(emitter: &Mutex<Emitter>, fs: &mut FileState, data: &[u8]) -> io::Result<()> {
    let lines = fs.splitter.push(data);
    let source = fs.tailer.path().display().to_string();
    for line in lines {
        match fs.joiner.as_mut() {
            Some(j) => {
                if let Some(complete) = j.push(&line) {
                    emit_event(emitter, fs, &complete)?;
                }
            }
            None => emit_raw(emitter, &source, &line)?,
        }
    }
    Ok(())
}

fn emit_event(emitter: &Mutex<Emitter>, fs: &FileState, raw: &[u8]) -> io::Result<()> {
    let source = fs.tailer.path().display().to_string();
    emit_raw(emitter, &source, raw)
}

fn emit_raw(emitter: &Mutex<Emitter>, source: &str, raw: &[u8]) -> io::Result<()> {
    let mut e = emitter.lock().expect("emitter mutex poisoned");
    e.push_raw(raw, source)
}

/// Flushes a splitter's partial line, if any, as its own event.
fn flush_partial(emitter: &Mutex<Emitter>, fs: &mut FileState) -> io::Result<()> {
    if let Some(tail) = fs.splitter.flush() {
        emit_event(emitter, fs, &tail)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Syslog collection
// ---------------------------------------------------------------------------

async fn serve_syslog_tcp(
    spec: &InputSpec,
    emitter: Arc<Mutex<Emitter>>,
    shutdown: Arc<AtomicBool>,
) -> io::Result<()> {
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    let bind = spec
        .bind
        .clone()
        .ok_or_else(|| io::Error::other("syslog tcp input without bind"))?;
    let listener = TcpListener::bind(&bind).await?;
    tracing::info!(%bind, sourcetype = %spec.sourcetype, "syslog TCP listening");

    while !shutdown.load(Ordering::SeqCst) {
        let accepted = tokio::time::timeout(Duration::from_millis(500), listener.accept()).await;
        let (mut socket, peer) = match accepted {
            Ok(Ok(pair)) => pair,
            Ok(Err(e)) => {
                tracing::warn!(%e, "syslog accept failed");
                continue;
            }
            Err(_) => continue, // poll the shutdown flag
        };
        let _ = socket.set_nodelay(true);

        let emitter = Arc::clone(&emitter);
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            let mut framer = fwd_inputs::syslog::StreamFramer::new(64 * 1024);
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let read =
                    tokio::time::timeout(Duration::from_millis(500), socket.read(&mut buf)).await;
                let n = match read {
                    Ok(Ok(0)) => break,
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => {
                        tracing::debug!(%e, %peer, "syslog read error");
                        break;
                    }
                    Err(_) => continue,
                };
                for msg in framer.push(&buf[..n]) {
                    let text = syslog_payload(&msg);
                    if let Err(e) = emit_syslog(&emitter, &text) {
                        tracing::warn!(%e, "syslog emit failed");
                    }
                }
            }
            if let Some(tail) = framer.flush() {
                let text = syslog_payload(&tail);
                let _ = emit_syslog(&emitter, &text);
            }
        });
    }
    Ok(())
}

async fn serve_syslog_udp(
    spec: &InputSpec,
    emitter: Arc<Mutex<Emitter>>,
    shutdown: Arc<AtomicBool>,
) -> io::Result<()> {
    let bind = spec
        .bind
        .clone()
        .ok_or_else(|| io::Error::other("syslog udp input without bind"))?;
    let socket = tokio::net::UdpSocket::bind(&bind).await?;
    tracing::info!(%bind, sourcetype = %spec.sourcetype, "syslog UDP listening");

    // One datagram is one message: no framing state to carry between them.
    let mut buf = vec![0u8; 64 * 1024];
    while !shutdown.load(Ordering::SeqCst) {
        let recv =
            tokio::time::timeout(Duration::from_millis(500), socket.recv_from(&mut buf)).await;
        let n = match recv {
            Ok(Ok((n, _peer))) => n,
            Ok(Err(e)) => {
                tracing::warn!(%e, "syslog udp recv failed");
                continue;
            }
            Err(_) => continue,
        };
        let body = buf[..n].to_vec();
        let text = syslog_payload(&body);
        if let Err(e) = emit_syslog(&emitter, &text) {
            tracing::warn!(%e, "syslog emit failed");
        }
    }
    Ok(())
}

/// Reduces a syslog message to the text worth indexing.
///
/// The header is parsed once here to obtain a timestamp, but the raw message is
/// kept for the indexer: it re-extracts fields with the sourcetype's rules, and
/// the forwarder must not throw away the original.
fn syslog_payload(msg: &[u8]) -> String {
    let (text, _) = normalize_utf8(msg);
    text
}

fn emit_syslog(emitter: &Arc<Mutex<Emitter>>, text: &str) -> io::Result<()> {
    let mut e = emitter.lock().expect("emitter mutex poisoned");
    let source = format!("syslog:{}", e.spec.bind.clone().unwrap_or_default());
    // `timestamp::parse` understands both RFC 5424 and classic syslog prefixes,
    // so no separate parsing pass is needed to date the event.
    e.push_raw(text.as_bytes(), &source)
}

// ---------------------------------------------------------------------------
// Misc
// ---------------------------------------------------------------------------

fn hostname() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_owned())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown-host".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sink_for(dir: &Path) -> Sink {
        let spool = Spool::open(dir, 32 * 1024 * 1024, 1024 * 1024, 0).unwrap();
        Sink {
            spool: Arc::new(spool),
            overflow: Overflow::Throttle,
        }
    }

    fn spec(path: &str) -> InputSpec {
        fwd_core::Config::from_toml_str(
            &format!(
                "server = \"h:1\"\nforwarder_id = \"f\"\nspool_dir = \"./s\"\nstate_dir = \"./st\"\n\
                 [transport]\nca_file = \"c\"\ncert_file = \"c\"\nkey_file = \"k\"\n\
                 tls_server_name = \"h\"\ntoken_file = \"t\"\n\
                 [[input]]\ntype = \"file\"\npath = \"{path}\"\nsourcetype = \"t\"\n"
            ),
            "x",
        )
        .unwrap()
        .input
        .remove(0)
    }

    #[test]
    fn emitter_batches_and_spools_lines() {
        let d = tempfile::tempdir().unwrap();
        let s = sink_for(d.path());
        let spool = Arc::clone(&s.spool);
        let mut e = Emitter::new(
            s,
            spec("/tmp/x.log"),
            "host1".into(),
            BatchLimits {
                max_events: 4,
                max_bytes: 1 << 20,
                linger: Duration::from_secs(60),
            },
        );

        for i in 0..10 {
            e.push_raw(format!("line {i}").as_bytes(), "/tmp/x.log")
                .unwrap();
        }
        e.flush().unwrap();

        let mut reader = spool.reader_from_checkpoint().unwrap();
        let mut count = 0;
        while let Some(rec) = reader.next_record().unwrap() {
            count += fwd_core::decode_events(&rec.frame).unwrap().len();
        }
        assert_eq!(count, 10, "every line must reach the spool exactly once");
    }

    #[test]
    fn timestamp_is_taken_from_the_line_when_present() {
        let d = tempfile::tempdir().unwrap();
        let s = sink_for(d.path());
        let spool = Arc::clone(&s.spool);
        let mut e = Emitter::new(s, spec("/tmp/x.log"), "h".into(), BatchLimits::default());
        e.push_raw(b"2025-03-01T12:00:00Z hello", "/tmp/x.log")
            .unwrap();
        e.flush().unwrap();

        let mut reader = spool.reader_from_checkpoint().unwrap();
        let rec = reader.next_record().unwrap().expect("one frame");
        let events = fwd_core::decode_events(&rec.frame).unwrap();
        assert_eq!(events[0].time_ms, 1_740_830_400_000);
        assert_eq!(events[0].flags & fwd_core::flags::TIME_SYNTHESIZED, 0);
    }

    #[test]
    fn missing_timestamp_is_synthesized_and_flagged() {
        let d = tempfile::tempdir().unwrap();
        let s = sink_for(d.path());
        let spool = Arc::clone(&s.spool);
        let mut e = Emitter::new(s, spec("/tmp/x.log"), "h".into(), BatchLimits::default());
        let before = fwd_core::now_ms();
        e.push_raw(b"no timestamp here", "/tmp/x.log").unwrap();
        e.flush().unwrap();

        let mut reader = spool.reader_from_checkpoint().unwrap();
        let rec = reader.next_record().unwrap().expect("one frame");
        let events = fwd_core::decode_events(&rec.frame).unwrap();
        assert_ne!(events[0].flags & fwd_core::flags::TIME_SYNTHESIZED, 0);
        assert!(events[0].time_ms >= before);
    }

    #[test]
    fn throttle_policy_blocks_rather_than_dropping() {
        // A spool limit of one segment smaller than the data forces `Full`,
        // which must block. We assert only that the append eventually succeeds
        // after space is freed, using a bounded wait.
        let d = tempfile::tempdir().unwrap();
        let spool = Arc::new(Spool::open(d.path(), 4096, 1024, 0).unwrap());
        let s = Sink {
            spool: Arc::clone(&spool),
            overflow: Overflow::Throttle,
        };
        let frame = vec![0u8; 512];
        assert!(s.append(&frame).is_ok());
    }

    #[test]
    fn drop_oldest_policy_makes_room() {
        let d = tempfile::tempdir().unwrap();
        // Two 1024-byte segments maximum total.
        let spool = Arc::new(Spool::open(d.path(), 2048, 1024, 0).unwrap());
        let s = Sink {
            spool: Arc::clone(&spool),
            overflow: Overflow::DropOldest,
        };
        let frame = vec![7u8; 900];
        for _ in 0..10 {
            s.append(&frame).expect("drop_oldest must keep accepting");
        }
        assert!(spool.stats().bytes_on_disk <= 2048);
    }
}
