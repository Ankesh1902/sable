# Sable — Phase Plan & Acceptance Criteria

Each phase ends with **runnable software**, not a document. A phase is done when its
acceptance tests pass in CI on a clean checkout. No phase may stub a contract belonging
to a later phase; it may only leave it unimplemented with a compile-time interface.

---

## Phase 1 — Architecture & specifications (this phase)

**Deliverables**
- `01-architecture.md`, `02-storage-format.md`, `03-spl-grammar.ebnf`,
  `04-monorepo.md`, `05-postgres-schema.sql`, ADRs 0001–0004, this plan.

**Acceptance (all verified)**
- [x] `psql -v ON_ERROR_STOP=1 -f docs/phase1/05-postgres-schema.sql` applies cleanly on
      a fresh PostgreSQL 15+ database. *Verified: 32 tables, exit 0.*
- [x] `test/schema/schema_selftest.sql` passes: bucket immutability, corrupt-state guard,
      RF/SF constraint, replica cap, audit append-only, soft-delete name reuse,
      cross-tenant RLS denial, fail-closed unset tenant, RBAC grant uniqueness.
      *Verified: 23/23 checks, `ALL CHECKS PASSED`.*
- [x] Every table named in the architecture appears in the DDL, and every DDL table is
      used by a phase task below.
- [x] Grammar covers all commands required by the brief; the parser has no features to
      invent in Phase 4.
- [x] Monorepo tree maps 1:1 to phase deliverables.

**Not in scope:** no application code.

---

## Phase 2 — Universal Forwarder (`agent/`, Rust)

**Scope**
- File tailing with inode/file-id tracking, rotation detection, and truncation handling.
- Syslog TCP (RFC6587 octet framing + newline) and UDP inputs.
- journald (Linux), Windows Event Log, host metrics, one-shot `exec` input.
- Multiline framing per stanza, per-stanza include/exclude globs, backfill via
  `ignore_older`.
- WAL spool with segment files, fsync policy, ack watermark, and crash recovery.
- Batcher: 1 MiB / 5 000 events / 1 s, zstd, idempotency keys.
- mTLS gRPC client with enrollment, token rotation, exponential backoff with jitter,
  and a bounded spool with an explicit overflow policy.

**Acceptance**
1. `agent/benches/tail_throughput.rs`: ≥ 150 k lines/s tailing a 1 GiB file on 2 vCPU,
   RSS < 40 MiB.
2. Kill -9 mid-batch, restart: zero duplicates *lost*; at-least-once delivery proven by
   replaying the spool against a fake server and comparing multiset of events.
3. Disconnect the indexer for 30 min while generating 2 GB: spool grows, forwarder applies
   the overflow policy, then drains in order after reconnect with no gaps.
4. Log rotation (`mv` + create), rename, and truncate all detected within 2 s.
5. Static binary < 12 MiB; runs on Linux amd64/arm64, macOS, Windows (service install
   smoke-tested in CI).
6. mTLS: a forwarder with a revoked cert is rejected with `PERMISSION_DENIED` and stops
   retrying after the revocation is observed.

---

## Phase 3 — Indexer, ingestion pipeline, bucket storage engine (Go)

**Scope**
- `sable-gateway`: mTLS, forwarder auth, per-tenant rate limits, shard routing.
- Pipeline: line breaking, timestamp extraction, props application, indexed-field
  extraction, transforms.
- HOT bucket writer: group commit, in-memory term dict + postings, segment flush.
- Seal: build `terms.dict/post`, `fields.col/str`, `bloom.bin`, `time.idx`, `stats.json`,
  manifest with per-file SHA-256, atomic rename.
- Reader implementing `Bucket` (storage spec §11), including corrupt-block degradation.
- Replicator with credit window; `RF`/`SF` placement; bucket leases via etcd.
- Lifecycle jobs: hot→warm→cold→frozen, merge, split, retention, S3 multipart upload and
  verification, GC.
- `_internal` index emission for ingest and bucket events.

**Acceptance**
1. **Round-trip fidelity:** 10 M synthetic events (nginx + syslog + JSON) written, sealed,
   read back; `_raw`, `_time`, and every indexed field identical. Zero diffs.
2. **Corruption:** flipping any single byte in journal/postings/columns causes either a
   correct read or `ErrBlockCorrupt` with the right doc range — never silently wrong data.
   Fuzz target runs 10 M iterations in CI.
3. **Throughput:** single indexer sustains ≥ 100 k EPS at < 25% CPU per core budget with
   p99 ingest ack < 250 ms.
4. **RF failover:** kill the primary of a HOT bucket; follower promotes within lease TTL
   (15 s); forwarder retries land there; `bucket_replicas` converges to RF=2; no data loss.
5. **Torn write:** simulate crash by truncating the journal mid-frame; on restart the
   indexer truncates to the last valid block and resends are accepted exactly once.
6. **Seal atomicity:** crash between any two seal steps leaves either a valid sealed bucket
   or a GC-able directory — never a registered bucket with missing files.
7. **Cold tier:** a bucket uploaded to S3, local files removed, search still returns
   identical results via range reads with the block cache.
8. **Merge:** 40 small buckets merge into 1; results of a query before and after are
   identical (same doc set, same `_raw`), and parent buckets are unlinked only after the
   catalog swap.

---

## Phase 4 — Distributed query engine (`internal/spl/`, Go)

**Scope**
- Lexer, parser, AST, printer, semantic analysis — implementing `03-spl-grammar.ebnf`
  exactly.
- Planner: time normalization, bucket pruning, filter pushdown, map/reduce split, RBAC
  filter injection, scan budgeting.
- Coordinator: fan-out with credit-based backpressure, cancellation, partial-failure
  tolerance, async jobs with S3 results.
- Map execution inside the indexer: bloom → postings → column prune → journal decode →
  extraction → partial aggregate (t-digest, HLL, top-k).
- All commands from the grammar, with mergeable aggregate implementations.
- Result shaping: paginated rows, time histogram, field summary.

**Acceptance**
1. **Grammar conformance:** every valid example in `test/testdata/spl/valid` parses and
   round-trips; every invalid one returns the documented error code. No panics under
   fuzz.
2. **Correctness:** 40 golden Splunk-style queries over a fixed 5 M-event corpus match
   recorded results exactly (including `perc95`, `dc`, `transaction` grouping, `timechart`
   `by` with `limit` and `useother`).
3. **Latency:** p95 < 1.2 s for a 24 h / 100 GB / 32-way scan at reunification on the
   reference hardware; p95 planning < 25 ms.
4. **Pushdown proof:** a query with a selective `host=` and `status>=500` reads < 5% of
   bucket bytes, asserted by a byte-counter hook in the reader.
5. **RBAC:** a plan for a restricted role never references a non-granted index (unit test
   asserts on the plan AST); a granted `search_filter` is conjoined and its effect is
   visible in results.
6. **Budgets:** exceeding `scan_budget_bytes` stops the query with `RESULT_TRUNCATED` and
   correct counts; cancellation frees indexer goroutines within 100 ms.
7. **Partial failure:** one indexer of 8 fails mid-query; results still return with a
   `PARTIAL_RESULTS` warning naming the missing bucket set.

---

## Phase 5 — RBAC, multi-tenancy, alerting, API (Go)

**Scope**
- Argon2id passwords, sessions, TOTP, API tokens, forwarder enrollment/rotation/revocation.
- Capability model + index grants with mandatory search filters; RLS-backed store layer.
- REST API (OpenAPI 3.1) for search, saved searches, alerts, dashboards, users/roles,
  forwarders, cluster, audit, health.
- SSE streaming for search progress and results.
- Scheduler: singleton lease, cron parser, realtime sliding windows, throttle/dedup FSM,
  dispatch to webhook/Slack/PagerDuty/Email with retries and `secret_ref` resolution.
- Audit logging through `write_audit`.

**Acceptance**
1. **Isolation suite:** a user in tenant A cannot read, search, or infer tenant B data by
   any endpoint, including via saved searches, dashboards, alerts, and error messages.
2. **Grant semantics:** `index=prod_web host=us-east-*` filter is enforced for a PowerUser
   and visible in `explain`; removing the grant returns 403 with an audit row.
3. **Cron correctness:** DST transitions, `@every`, 5- and 6-field expressions, and missed
   windows after scheduler failover (no double-fire, no missed fire beyond one tick).
4. **Realtime alerting:** sliding window fires within `window+slide`; dedup suppresses
   within `throttle_sec`; `max_fires_per_hour` caps dispatch and emits a suppression event.
5. **Dispatch reliability:** an unreachable webhook retries with backoff, marks `dead`
   after `max_retries`, and never blocks the scheduler loop (p99 scheduling jitter < 50 ms).
6. **Secrets:** no secret value is ever logged or returned by the API; `secret_ref`
   resolution failure is a config error surfaced in the UI, not a crash.
7. **Audit:** every mutating endpoint and every denied authorization produces exactly one
   audit row; `audit_log` rejects UPDATE/DELETE.

---

## Phase 6 — Web UI, packaging, deployment (React/TS + manifests)

**Scope**
- Search bar (Monaco, SPL highlighting, field autocomplete), time range picker, histogram
  with brush-to-zoom, field sidebar with top values, virtualized results/event views.
- Dashboard builder (grid layout, timechart/table/single-value/map panels, shared time
  range and refresh).
- Alert editor, saved search management, settings (indexes, roles, forwarders), cluster
  health view, audit browser.
- Dockerfiles (distroless), Compose local cluster, Helm chart with HPA/PDB/NetworkPolicy,
  kind-based e2e.

**Acceptance**
1. Playwright: log in → run a search → see histogram + results → drill into a field value
   → save as dashboard panel → view dashboard, all against the Compose cluster.
2. Alert round-trip: create a rule in the UI → force a trigger via a fixture log → see the
   firing event and the delivered webhook (local receiver).
3. RBAC in UI: a User role cannot see the Settings/Cluster routes and gets a clear 403
   page; no data leaks through cached React Query entries between tenant switches.
4. Accessibility: keyboard-only search run, focus traps in dialogs, AA contrast on the
   dark theme; axe-core clean on the main routes.
5. `helm lint` and `helm template` pass for dev/staging/prod values; `kubectl apply`
   on kind brings a working cluster in < 5 min on 8 GB.
6. No console errors on any route; Lighthouse performance ≥ 85 on the search route.

---

## Cross-cutting gates (every phase)

| Gate | Tool | Failure mode |
|---|---|---|
| Format & vet | `gofmt -l`, `go vet`, `golangci-lint`, `cargo fmt --check`, `clippy -D warnings` | build fails |
| Race detector | `go test -race`, `cargo test` under `--release` where relevant | build fails |
| Module boundaries | `depguard` rules from `04-monorepo.md` | build fails |
| Generated code in sync | `make gen && git diff --exit-code` | build fails |
| Migration safety | `golang-migrate` up/down/up on a scratch DB | build fails |
| Security | `govulncheck`, `cargo audit`, `npm audit --audit-level=high`, secret scan | build fails |
| Docs | every public package has a doc comment; `spl-reference.md` covers every grammar command | review gate |

## Reference hardware for the SLO claims

8 vCPU / 32 GiB indexer, NVMe local volume, 10 GbE; PostgreSQL 16 with 4 vCPU / 16 GiB;
MinIO on equivalent hardware. All latency numbers in this plan assume this profile and are
re-measured per release in `tools/bench`.
