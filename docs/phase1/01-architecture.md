# Sable — Phase 1.1 System Architecture Blueprint

**Status:** normative. Phases 2–6 implement this document; deviations require an ADR in
`docs/adr/`.

**One-line definition:** Sable is a horizontally scalable, multi-tenant log management and
SIEM platform with a Splunk-compatible tier split (Forwarder / Indexer / Search Head), a
schema-on-read search engine over immutable time-partitioned buckets, and an SPL-style
piped query language.

---

## 1. Design invariants

These are non-negotiable and drive every later decision.

| # | Invariant | Consequence |
|---|---|---|
| I1 | **Forwarders never block the data source.** | Every input writes into a bounded queue backed by an on-disk spool; sources are only throttled when the spool exceeds a high-water mark, and the policy is explicit (`drop_oldest` / `block` / `throttle`). |
| I2 | **A batch is only acknowledged after durability.** | `ack_policy=primary` → fsync of the journal frame before ack. `ack_policy=rf` → `RF` replicas have the frame. Forwarders delete spool segments only on ack, so an indexer crash loses nothing that the source already handed over. |
| I3 | **Buckets are immutable once sealed.** | Search never takes a write lock; retention is a manifest/state change, not a rewrite. Compaction produces *new* buckets and atomically swaps the catalog pointer. |
| I4 | **Schema-on-read.** | Ingest extracts only `_time`, `host`, `source`, `sourcetype`, `_raw`, and declared indexed fields. Everything else is extracted at search time by `rex`/`eval` or by sourcetype-time extraction rules. |
| I5 | **Catalog is authoritative, object storage is the source of truth.** | PostgreSQL holds bucket metadata and placement (fast, transactional); S3/MinIO holds the bytes. Any indexer can serve a bucket after downloading its manifest. |
| I6 | **Every searchable byte is checksummed.** | CRC32C per block, SHA-256 per file in the manifest. A bucket with a bad hash is marked `corrupt` and excluded from results, not silently returned. |
| I7 | **Tenant isolation is enforced twice.** | RBAC in the API/search layer *and* PostgreSQL row-level security. A missing `WHERE tenant_id` is a bug, not a data leak. |
| I8 | **Time is UTC nanoseconds internally.** | Timezones exist only at the presentation edge. Bucket boundaries and `timechart` spans are computed in UTC. |

---

## 2. Deployment topology

```
                          ┌──────────────────────────────────────────────┐
                          │              Operators / Analysts            │
                          │        browser · curl · sable-ctl            │
                          └───────────────────────┬──────────────────────┘
                                                  │ HTTPS 443
                          ┌───────────────────────▼──────────────────────┐
                          │  Edge: nginx / cloud LB (TLS termination)    │
                          └───────┬───────────────────────────┬──────────┘
                                  │                           │
                    ┌─────────────▼───────────┐     ┌─────────▼──────────────┐
                    │  sable-api  (BFF, x N)  │     │  sable-gateway (x N)   │
                    │  authn/authz, REST,     │     │  mTLS ingest front end │
                    │  static UI assets,      │     │  token verify, rate    │
                    │  SSE/WebSocket proxy    │     │  limit, shard routing  │
                    └───────┬─────────────────┘     └─────────┬──────────────┘
                            │ gRPC (mTLS)                     │ gRPC streaming (mTLS, zstd)
                            │                                 │
        ┌───────────────────▼─────────────────┐               │
        │        sable-search  (x N)          │               │
        │  ┌───────────────┐ ┌─────────────┐  │               │
        │  │ SPL frontend  │ │ Coordinator │  │               │
        │  │ lexer/parser  │ │ plan · map  │  │               │
        │  │ planner       │ │ reduce ·    │  │               │
        │  └───────────────┘ │ merge       │  │               │
        │                    └─────────────┘  │               │
        └───────┬──────────────────┬──────────┘               │
                │ map RPC (mTLS)   │ results to object store  │
                │                  ▼                          │
                │        ┌──────────────────┐                 │
                │        │  S3 / MinIO      │◄────────────────┼──── tiering
                │        │  bucket objects  │                 │
                │        └────────▲─────────┘                 │
                │                 │                           │
        ┌───────▼─────────────────┴───────────────────────────▼───────────┐
        │                     sable-indexer  (x N, RF/SF aware)           │
        │  ┌──────────────┐ ┌──────────────┐ ┌───────────────────────────┐ │
        │  │ ingest svc   │ │ bucket writer│ │ search map service        │ │
        │  │ parse·route  │ │ journal·idx  │ │ term scan · postings ·    │ │
        │  │ ·replicate   │ │ ·bloom·cols  │ │ column prune · partial agg│ │
        │  └──────┬───────┘ └──────┬───────┘ └───────────────────────────┘ │
        │         └────────────────┴───────────────┐                      │
        │              local NVMe volume            │                      │
        │        /data/volumes/vNNN/<index>/buckets │                      │
        └───────────────────────┬───────────────────┴──────────────────────┘
                                │ manifests, leases, heartbeats
        ┌───────────────────────▼─────────────────────────────────────────┐
        │  Control plane                                                  │
        │  ┌────────────────────┐  ┌───────────────┐  ┌────────────────┐  │
        │  │ PostgreSQL 16      │  │ etcd 3-node   │  │ sable-cluster  │  │
        │  │ users, roles,      │  │ membership,   │  │ leader-elected │  │
        │  │ grants, catalog,   │  │ bucket leases,│  │ lifecycle,     │  │
        │  │ saved searches,    │  │ leader election│ │ rebalance,     │  │
        │  │ alerts, audit      │  │ watch-tree    │  │ merge, health  │  │
        │  └────────────────────┘  └───────────────┘  └───────┬────────┘  │
        │                                                     │           │
        │                              ┌──────────────────────▼────────┐  │
        │                              │ sable-scheduler (singleton    │  │
        │                              │ lease): cron saved searches,  │  │
        │                              │ realtime windows, alert dedup │  │
        │                              └───────────────────────────────┘  │
        └─────────────────────────────────────────────────────────────────┘

  Data sources ──► sable-forwarder (x 10k)
   files · syslog · journald · WinEvent · host metrics · exec
   [inputs] → [bounded queue] → [WAL spool, zstd] → [batcher] → mTLS/gRPC ──► gateway
```

### 2.1 Process inventory and ports

| Component | Default port | Protocol | Notes |
|---|---|---|---|
| `sable-gateway` | 8443 | gRPC + HTTP/2 over mTLS | Ingest streaming, `POST /v1/raw`, `GET /healthz` |
| `sable-gateway` (admin) | 8444 | HTTPS mTLS | `/metrics`, `/debug/pprof` (loopback only by default) |
| `sable-indexer` ingest | 9100 | gRPC mTLS | `Ingest`, `Ack` |
| `sable-indexer` peer | 9101 | gRPC mTLS | Segment replication, bucket transfer |
| `sable-indexer` search | 9102 | gRPC mTLS | `MapSearch` streaming |
| `sable-indexer` ops | 9103 | HTTP | Health, metrics, capacity |
| `sable-search` | 9200 | HTTPS + SSE | Query API used by `sable-api` |
| `sable-search` internal | 9201 | gRPC mTLS | Coordinator ↔ coordinator federated search |
| `sable-api` | 9300 | HTTP | UI BFF, static assets, `/api/v1/*` |
| `sable-scheduler` | 9301 | HTTP | Health + manual trigger |
| PostgreSQL | 5432 | TCP + TLS | `sslmode=verify-full` mandatory |
| etcd | 2379 / 2380 | mTLS | Client / peer |
| MinIO | 9000 | S3 API + TLS | Bucket objects |

No component trusts the network. Every service-to-service call is mTLS with SPIFFE-style
SANs (`spiffe://sable/indexer`, `spiffe://sable/search`, …) and per-service authorization
in the gRPC interceptor. Forwarders use a per-forwarder credential (token) *plus* mTLS
client certs issued at enrollment.

---

## 3. Data flow: write path

```
1. Input          tail(file) / syslog(TCP,UDP) / journald / WinEvent / metrics
                    │  raw bytes + source metadata
2. Normalize      timestamp extraction (sourcetype rules → RFC5424 → ISO8601 → now)
                  line framing (auto: newline, syslog, JSON, multiline stanza)
                    │  Event{_time, _raw, host, source, sourcetype, fields}
3. Durable queue  spool segment ~64 MiB, append + fsync every 250 ms or 1 MiB
                  ack watermark persisted in checkpoint DB → at-least-once delivery
                    │
4. Batch          up to 1 MiB / 5 000 events / 1 s, zstd-3, idempotency key
                  (forwarder_guid, spool_segment, seq)
                    │  mTLS gRPC bidi stream
5. Gateway        verify token + cert, enforce index allowlist, decompress,
                  compute target bucket = f(index, _time), pick primary from
                  shard map, forward, propagate ack downstream
                    │
6. Indexer        dedup on idempotency key (LRU of 1M keys, 10 min),
                  assign _seq (monotonic per index), split by
                  (index, time-partition) → active HOT bucket writer
                    │
7. Bucket writer  append to journal (group commit), update in-memory term
                  dict + postings, doc column block; flush segment when
                  journal ≥ 128 MiB or 5 min idle → seal
                    │
8. Replication    stream sealed/hot frames to RF-1 followers (pipeline,
                  backpressure via credit window). Acks: primary fsync,
                  then RF quorum per ack_policy.
                    │  ack → forwarder deletes spool segment
9. Seal/publish   flush index files, compute SHA-256 per file, write
                  manifest.json.tmp, fsync, rename to manifest.json,
                  upload to S3 (multipart, parallel), CAS-update
                  buckets row (manifest_epoch+1) in PostgreSQL.
```

**Ordering guarantees.** Per `(forwarder, source, file)` the forwarder preserves order.
Across forwarders there is no global order; `_seq` is assigned at the indexer and is
monotonic per index, but search must not assume `_seq` correlates with `_time` (clock skew
is expected and events are searched by `_time`).

**Dedup.** Indexers keep a bounded dedup table keyed by the batch idempotency key; on
restart the table is empty, so duplicates are possible after an indexer crash. Consumers
that require exactly-once semantics use `stats dc(_raw)` or the `dedup` command;
`_seq`-based dedup is documented as best-effort (this matches Splunk's practical behavior).

**Clock skew handling.** Forwarders report `clock_offset_ms` on every batch. Events whose
extracted timestamp differs from `_indextime` by more than the index's
`max_clock_skew` (default 24 h) are still indexed but flagged `_skew=1` and counted in
`_internal` so operators can see the problem.

---

## 4. Data flow: read path

```
SPL text
  │
  ▼
[sable-api] ── authorize ──► user, tenant, role capabilities
  │                          effective index grants + per-index filters
  ▼
[sable-search] SPL frontend
   lexer → parser → AST → semantic analysis (field resolution, type check)
   → logical plan (pipes as operators)
  │
  ▼
Query planner
   • normalize time range (earliest/latest, relative time, timezone)
   • prune buckets via catalog min/max _time + index/sourcetype stats
   • push filters: term sets, field comparisons, CIDR, time predicate
   • split map vs reduce:  search/where/rex/eval/stats-partial  vs  sort/head/
     table/timechart-final/dedup/transaction
   • inject RBAC filters: AND (host=us-east-* AND sourcetype!=debug)
  │
  ▼
Coordinator fans out MapSearch to indexers holding searchable copies
   (SF copies; prefer local-rack, then least-loaded)
   streaming partial results with backpressure (credit-based, 8 MiB window)
  │
  ▼
Indexer map phase
   bloom probe → term postings → doc-id set ops → column prune
   → decompress journal slice → parse _raw → apply field extractions
   → partial aggregate (t-digest / HLL / count-sum / values set)
   → stream partial results
  │
  ▼
Reduce phase
   stats merges (t-digest merge for perc95, HLL union for dc)
   sort with bounded heap, head/tail, transaction grouping
  │
  ▼
Results: paginated JSON/NDJSON + histogram + field summary → API → UI (SSE progress)
```

**Latency budget (p95, 24 h window, 100 GB scanned, warm cache):**

| Stage | Budget |
|---|---|
| parse + plan | 15 ms |
| bucket pruning | 10 ms |
| map fan-out (parallel, 32-way) | 900 ms |
| reduce | 150 ms |
| result serialization | 40 ms |
| **total** | **< 1.2 s** |

Large exports and long-running searches are asynchronous: submitted as `search_jobs`,
executed by the coordinator with a result prefix in object storage, polled or streamed by
SSE.

---

## 5. Bucket lifecycle and tiering

```
                 write                 seal (size/time)              age/size
   ┌────────┐  ───────►  ┌────────┐  ─────────────►  ┌────────┐  ───────────►  ┌────────┐
   │  HOT   │            │  WARM  │                  │  COLD  │                │ FROZEN │
   │ active │            │ local  │                  │ S3 only│                │archive │
   │ w+r    │            │ NVMe   │                  │ +cache │                │ or del │
   └────────┘            └────────┘                  └────────┘                └────────┘
        │                     │                          │                        │
        └── merge small ──────┘                          └── restore on demand ───┘
            (compaction, new bucket id, catalog CAS swap)
```

| State | Writable | Searchable | Bytes on indexer NVMe | Bytes in S3 |
|---|---|---|---|---|
| `hot` | yes | yes (live tail + search) | yes | no (upload on seal; optional 5 min checkpoint) |
| `warm` | no | yes | yes | yes |
| `cold` | no | yes (cache-on-read, `cold_cache_bytes` LRU) | metadata only | yes |
| `frozen` | no | no (restore job required) | no | yes (archive class) or deleted |
| `corrupt` | no | no | quarantine | yes | 

Transitions are executed by `sable-cluster` (leader) as **jobs** with idempotent steps and
recorded in `bucket_ops`. A transition is committed by a compare-and-swap on
`buckets.manifest_epoch`; a worker that lost its lease aborts without side effects.

**Retention.** Per-index `retention_days`; enforcement at 03:00 tenant-local time +
on-demand. Frozen → delete is a two-step (mark `pending_delete`, 24 h grace) so an operator
can cancel.

**Rebalance.** Cluster manager computes per-node bytes/`capacity_bytes`; when the spread
exceeds `rebalance_threshold` (default 15%), it moves whole buckets (never shards a
bucket), max 2 concurrent transfers per node, throttled to 100 MiB/s.

---

## 6. Clustering, HA, failure domains

- **Membership:** etcd leases (TTL 10 s, heartbeat 3 s). Node is `degraded` after 1 missed
  heartbeat, `down` after 3.
- **Bucket primary:** a lease key `/sable/leases/bucket/<bucket_id>` with TTL 15 s. Only
  the lease holder accepts writes for a HOT bucket. On lease loss, a follower promotes
  (`bucket_replicas.state=syncing` → `ready`) and the forwarders' retries land there.
- **RF/SF:** `replication_factor` (copies of bytes) and `search_factor` (copies that may
  serve queries). Constraint `SF ≤ RF`. Placement is failure-domain aware: replicas are
  spread across distinct `failure_domain` values when `RF ≤ #domains`, otherwise
  round-robin with a warning.
- **Split brain:** writes require a valid lease; reads are allowed from any
  `ready && verified` replica. The catalog CAS prevents two manifests with the same
  epoch. etcd quorum loss → cluster enters `read-only-degraded`: searches continue,
  ingestion is rejected at the gateway with `503` and forwarders spool.
- **PostgreSQL:** primary + streaming replica (Patroni), synchronous_commit=remote_write
  for catalog writes, automatic failover; services use a `target_session_attrs=read-write`
  connection string.
- **Search head HA:** stateless; session state in signed cookies; in-flight searches are
  resumable by re-planning (results deterministic given bucket set + snapshot time).
- **Scheduler HA:** singleton via etcd lease `sable/scheduler/leader`; on failover the new
  leader loads `next_run_at` from PostgreSQL, so no missed cron windows beyond one tick.
- **Disaster recovery:** documented RPO — catalog: 0 (sync replica), buckets: 0 once
  sealed and uploaded (RF acks), in-flight HOT data: up to 15 s; forwarder spool covers
  longer outages up to `spool_max_bytes`.

---

## 7. Backpressure model (end to end)

| Stage | Mechanism | Shedding policy |
|---|---|---|
| Forwarder input | bounded channel + spool high-water | `throttle` (default: pause file reads), `drop_oldest` (syslog), `block` |
| Forwarder transport | in-flight batch cap, exponential backoff + jitter | never drop acked-pending data; retry until spool limit |
| Gateway | token-bucket per forwarder and per tenant; max concurrent streams | `429` with `Retry-After`; stream reset with `RESOURCE_EXHAUSTED` |
| Indexer ingest | bounded write queue (default 200k events), disk watermark 85% | reject with `UNAVAILABLE`; gateway reroutes to another RF copy |
| Replication | credit window per follower | primary slows commits; if follower stalls > 30 s, drop to `stale` and re-replicate from journal |
| Search | per-tenant concurrent search cap; per-query scan budget | queue, then `429`; long queries become async jobs |
| Reduce | bounded merge memory, spill to temp | spill, not OOM |

Watermarks and their actions are exposed in `_internal` (`sable:queue`, `sable:spool_high`,
`sable:search_throttled`).

---

## 8. Observability of the platform itself

The `_internal` index (one per tenant, plus a global `_internal_platform` for admins)
receives structured events from every component:

| sourcetype | key fields | purpose |
|---|---|---|
| `sable:ingest` | `events`, `bytes`, `batch_ms`, `codec_ratio`, `ack_ms` | throughput, compression, latency |
| `sable:query` | `search_id`, `user`, `scan_bytes`, `buckets`, `map_ms`, `reduce_ms`, `rows` | query SLOs, slow query forensics |
| `sable:bucket` | `bucket_id`, `state_from`, `state_to`, `bytes`, `docs`, `reason` | lifecycle audit trail |
| `sable:forwarder` | `guid`, `host`, `spool_bytes`, `epsm`, `clock_offset_ms` | fleet health (from heartbeats) |
| `sable:replication` | `bucket_id`, `follower`, `lag_bytes`, `state` | RF health |
| `sable:auth` | `user`, `action`, `result`, `ip`, `reason` | security audit (mirrors `audit_log`) |

Retention for `_internal`: 30 days hot/warm, then frozen. Alert on: ingest drop > 5%,
search p95 > 5 s, replication lag > 1 GiB, node disk > 85%, any bucket `corrupt`.

---

## 9. Capacity model (planning numbers used by defaults)

Assumptions: 1 KB average event, zstd ratio 4:1 on logs, index overhead 20% of compressed
raw, RF=2, retention 90 days.

| EPS | raw/day | compressed/day | indexed/day | 90-day RF=2 footprint |
|---|---|---|---|---|
| 1 000 | 86 GB | 21 GB | 25 GB | ~4.5 TB |
| 10 000 | 864 GB | 216 GB | 260 GB | ~47 TB |
| 100 000 | 8.6 TB | 2.2 TB | 2.6 TB | ~470 TB |

Defaults: HOT bucket size 750 MB compressed or 30 min, whichever first; WARM if age > 7 d
or node disk > 70%; COLD if age > 30 d; FROZEN at retention. Search over COLD pulls only
referenced blocks (HTTP range requests), cached in `cold_cache`.

---

## 10. Threat model summary

| Threat | Control |
|---|---|
| Rogue forwarder injecting into a foreign index | per-forwarder token bound to tenant + index allowlist; gateway rejects `403` |
| Stolen forwarder token | tokens are hashed at rest, rotate via `sable-ctl forwarder rotate`, optional cert pinning, revocation list watched over etcd |
| Analyst reading another tenant's logs | RBAC index grants + RLS + mandatory tenant predicate in every query plan; query planner refuses a plan whose indexes are not all granted |
| Malicious SPL (regex DoS, huge scan) | RE2 (linear time, no backrefs), scan budget per query, max result rows, per-tenant concurrency |
| Tampered bucket bytes | SHA-256 manifest verification on seal and on first read after restart; quarantine on mismatch |
| Replay of ingest batches | idempotency key + bounded dedup window; TLS prevents passive capture |
| Secret leakage in alert configs | webhook URLs and SMTP creds stored as `secret_ref` (Vault/KMS), never plaintext; UI redacts |

Regex note: because the engine uses **RE2**, `rex` supports named groups `(?P<name>...)`
but not backreferences or lookarounds. This is documented in the SPL reference and is a
deliberate availability trade-off.

---

## 11. Component responsibilities (contract-level)

| Component | Owns | Must never |
|---|---|---|
| `sable-forwarder` | input lifecycle, local spool, checkpointing, delivery | parse/aggregate for search, talk to PostgreSQL |
| `sable-gateway` | TLS termination, auth of forwarders, admission control, routing | write buckets, make retention decisions |
| `sable-indexer` | journal/index writing, replication of its buckets, map-phase execution, local retention of bytes | own cluster placement decisions, serve UI |
| `sable-search` | SPL semantics, planning, reduce, result shaping, quotas | read bucket files directly without a map RPC |
| `sable-cluster` | membership, placement, lifecycle jobs, rebalance, health | serve queries, ingest |
| `sable-scheduler` | cron, realtime windows, alert state machine, dispatch | execute searches inline (delegates to search API) |
| `sable-api` | authentication, sessions, RBAC, CRUD, UI hosting, SSE proxy | store log data |
| PostgreSQL | metadata, catalog, authz, alerts, audit | store raw events |
| S3/MinIO | sealed bucket bytes, async search results, archive | serve metadata lookups |

---

## 12. Phase exit criteria

Phase 1 is complete when the following exist and are internally consistent:

- [x] This architecture document, including write/read paths and failure semantics.
- [x] `02-storage-format.md` — byte-level bucket specification with versioned manifest.
- [x] `03-spl-grammar.ebnf` — grammar accepted by the Phase 4 parser without change.
- [x] `04-monorepo.md` — file tree that maps 1:1 to Phase 2–6 deliverables.
- [x] `05-postgres-schema.sql` — executable DDL (`psql -f` clean).
- [x] `06-adr/` — decisions recorded with alternatives and consequences.
- [x] `07-phase-plan.md` — per-phase acceptance tests and demo scripts.
