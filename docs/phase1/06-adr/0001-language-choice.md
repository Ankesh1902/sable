# ADR 0001 — Service language split: Go for services, Rust for the forwarder

**Status:** accepted (Phase 1)
**Deciders:** platform architecture
**Affects:** Phases 2–6

## Context

Sable needs (a) very high per-core throughput with predictable tail latency in the indexer
and query engine, (b) rapid, correct development of a large amount of concurrent
networked plumbing (gRPC, fan-out, leases, retries), and (c) a tiny, dependency-free
static binary for the endpoint agent that must run on customer machines without a runtime.

The three tiers have different profiles:

| Tier | Dominant requirement |
|---|---|
| Forwarder | smallest possible RSS and binary, zero runtime deps, crash-safe local WAL, Windows/macOS/Linux |
| Indexer | raw write throughput, bounded memory per bucket writer, mmap-heavy I/O |
| Search head | high-concurrency fan-out, cancellation, streaming, lots of business logic |
| Control plane | complex but low-QPS state machines against PostgreSQL/etcd |

## Decision

- **Rust** for `agent/` (the forwarder). A single `no-runtime` binary, `tokio` for async
  I/O, hand-written WAL, `zeroize` for token material. Binary target < 12 MiB stripped,
  idle RSS < 20 MiB, measured in `agent/benches`.
- **Go 1.23** for every server-side service (`indexer`, `search`, `gateway`, `api`,
  `cluster`, `scheduler`, `ctl`). One `go.work`, shared `internal/*` packages, `slog`
  for structured logs, `pgx` for PostgreSQL, `etcd/client/v3` for coordination.
- **No cross-language RPC** other than generated protobuf over gRPC, which keeps the
  forwarder contract explicit and testable.

## Alternatives considered

1. **All Rust.** Best peak performance, but the control plane and REST surface are
   dominated by iteration speed and ecosystem maturity (sqlc, migration tooling, OpenAPI).
   Estimated +40% schedule for an advantage that does not show up at the query SLOs we
   need (< 1.2 s p95 over 100 GB).
2. **All Go, including the forwarder.** Simpler build, but a Go agent is ~18–25 MiB RSS at
   idle with the GC reserve, and Windows service packaging plus static linking is more
   fragile. The agent also benefits most from Rust's deterministic memory behavior when
   tailing millions of files.
3. **Python/Node services.** Rejected on GC pauses and per-core throughput; a Python query
   engine cannot hold the sub-second budget once `_raw` decompression dominates.

## Consequences

- Two toolchains in CI. Mitigated by committing generated protobuf stubs and pinning
  `rust-toolchain.toml` + `go.work`; a fresh clone builds with `make build` and no
  network codegen.
- The shared **term normalization** must be byte-identical between the Go indexer and any
  Rust component that tokenizes. Decision: only Go normalizes. The forwarder never
  tokenizes; it ships raw bytes plus source metadata. This removes an entire class of
  cross-language drift bugs (see storage spec §4.1, `textnorm_version`).
- Rust `unsafe` is banned outside `fwd-spool`'s mmap module, which is reviewed and has
  `#![deny(unsafe_op_in_unsafe_fn)]` with a documented safety argument per block.

## Verification

- `agent/benches/tail_throughput.rs` and `spool_write.rs` produce the numbers above in CI
  and fail the build on > 20% regression.
- A Go/Rust conformance test replays a golden batch through both the gRPC codec and the
  spool reader to prove wire compatibility.
