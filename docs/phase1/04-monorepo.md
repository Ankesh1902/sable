# Sable — Phase 1.4 Monorepo Directory Structure

Single repository, two compiled languages (Go for services, Rust for the forwarder), one
web app. Every path below is normative for Phases 2–6; each phase's deliverable list maps
to specific directories.

```
sable/
├── README.md
├── LICENSE                                  Apache-2.0
├── SECURITY.md
├── CONTRIBUTING.md
├── CODE_OF_CONDUCT.md
├── AGENTS.md                                project notes for humans + agents
├── Makefile                                 build/test/lint/e2e entry points
├── Taskfile.yml                             alternative task runner (Go users)
├── .golangci.yml
├── .editorconfig
├── .gitignore
├── .dockerignore
├── buf.yaml / buf.gen.yaml                  protobuf toolchain (buf)
├── go.work                                  Go 1.23 workspace
│
├── docs/
│   ├── phase1/                              ← THIS PHASE
│   │   ├── 01-architecture.md
│   │   ├── 02-storage-format.md
│   │   ├── 03-spl-grammar.ebnf
│   │   ├── 04-monorepo.md
│   │   ├── 05-postgres-schema.sql
│   │   ├── 06-adr/
│   │   │   ├── 0001-language-choice.md
│   │   │   ├── 0002-storage-engine.md
│   │   │   ├── 0003-coordination.md
│   │   │   └── 0004-query-language.md
│   │   └── 07-phase-plan.md
│   ├── architecture/                        diagrams, sequence flows (mermaid + ascii)
│   ├── operations/                          runbooks, sizing, upgrade, DR drills
│   │   ├── runbook-ingest-backlog.md
│   │   ├── runbook-bucket-corruption.md
│   │   └── runbook-failover.md
│   ├── reference/
│   │   ├── spl-reference.md                 user-facing command reference
│   │   ├── rest-api.md                      OpenAPI 3.1 rendered
│   │   ├── props-conf.md                    sourcetype configuration
│   │   └── forwarder-config.md
│   └── adr/                                 ADRs added after Phase 1
│
├── api/
│   ├── proto/
│   │   ├── ingest/v1/ingest.proto            Ingest, Ack, Heartbeat, Enroll
│   │   ├── search/v1/search.proto            Query, MapSearch, FetchResults
│   │   ├── bucket/v1/bucket.proto            BucketTransfer, Replicate
│   │   ├── cluster/v1/cluster.proto          Membership, Lease, Placement
│   │   └── common/v1/common.proto            Event, Batch, Error, Span
│   ├── openapi/
│   │   └── sable-api.v1.yaml                REST surface for the UI/CLI
│   └── buf.lock
│
├── cmd/                                      one main package per binary
│   ├── sable-forwarder/main.go               (Phase 2 — thin wrapper over agent pkg)
│   ├── sable-indexer/main.go                 (Phase 3)
│   ├── sable-search/main.go                  (Phase 4)
│   ├── sable-gateway/main.go                 (Phase 3)
│   ├── sable-api/main.go                     (Phase 5)
│   ├── sable-cluster/main.go                 (Phase 3/5)
│   ├── sable-scheduler/main.go               (Phase 5)
│   └── sable-ctl/main.go                     CLI: enroll, rotate, rebalance, restore, query
│
├── internal/                                 private Go packages (no external import path)
│   ├── config/                               config loading (env, yaml, flags), validation
│   │   ├── config.go
│   │   └── validate.go
│   ├── applog/                               structured logging (slog) + _internal emitter
│   │   ├── logger.go
│   │   └── internal_index.go
│   ├── textnorm/                             term normalization (shared by index+query)
│   │   ├── normalize.go
│   │   └── timestamp.go                      timestamp extraction (sourcetype rules)
│   ├── spl/                                  ── PHASE 4 ──
│   │   ├── lexer/
│   │   │   ├── lexer.go
│   │   │   ├── token.go
│   │   │   └── lexer_test.go
│   │   ├── ast/
│   │   │   ├── node.go
│   │   │   ├── walk.go
│   │   │   └── print.go                      AST → SPL round-trip (for explain + UI)
│   │   ├── parser/
│   │   │   ├── parser.go
│   │   │   ├── precedence.go
│   │   │   └── parser_test.go                golden corpus in testdata/
│   │   ├── planner/
│   │   │   ├── plan.go                       logical plan nodes
│   │   │   ├── pushdown.go                   map/reduce split
│   │   │   ├── prune.go                      bucket pruning from catalog
│   │   │   └── rbac.go                       inject role search filters
│   │   ├── eval/                             expression evaluator (functions)
│   │   │   ├── eval.go
│   │   │   ├── funcs_math.go
│   │   │   ├── funcs_str.go
│   │   │   ├── funcs_time.go
│   │   │   └── funcs_json.go
│   │   ├── commands/                         one file per pipe command
│   │   │   ├── registry.go
│   │   │   ├── search.go
│   │   │   ├── rex.go
│   │   │   ├── eval_cmd.go
│   │   │   ├── stats.go                     partial agg + merge
│   │   │   ├── timechart.go
│   │   │   ├── where.go
│   │   │   ├── sort.go
│   │   │   ├── head_tail.go
│   │   │   ├── table_fields.go
│   │   │   ├── dedup.go
│   │   │   ├── transaction.go
│   │   │   ├── chart.go
│   │   │   ├── streamstats_eventstats.go
│   │   │   ├── topk.go                      top/rare (heavy hitters)
│   │   │   ├── bin.go
│   │   │   └── lookup.go
│   │   ├── exec/
│   │   │   ├── coordinator.go                fan-out, credits, cancellation
│   │   │   ├── mapexec.go                    indexer-side execution
│   │   │   ├── reduce.go
│   │   │   ├── spill.go                      disk spill for sort/large stats
│   │   │   └── result.go                     result stream framing
│   │   ├── agg/                              mergeable aggregates
│   │   │   ├── tdigest.go
│   │   │   ├── hll.go
│   │   │   ├── topk.go
│   │   │   └── moments.go                    count/sum/min/max/var
│   │   └── timeutil/                         relative time, span math, timezone
│   │       ├── relative.go
│   │       └── span.go
│   ├── bucket/                               ── PHASE 3 ──
│   │   ├── format/                           on-disk types (mirrors 02-storage-format.md)
│   │   │   ├── manifest.go
│   │   │   ├── journal.go
│   │   │   ├── terms.go
│   │   │   ├── postings.go
│   │   │   ├── columns.go
│   │   │   ├── bloom.go
│   │   │   ├── timeidx.go
│   │   │   ├── crc.go
│   │   │   └── varint.go
│   │   ├── writer/
│   │   │   ├── hot.go                        append, group commit, seal trigger
│   │   │   ├── seal.go                       build index files, manifest
│   │   │   ├── memory.go                     in-memory term dict + postings builder
│   │   │   └── spill.go                      external sort for time.idx
│   │   ├── reader/
│   │   │   ├── reader.go                     Bucket interface (02-storage-format §11)
│   │   │   ├── postings_iter.go
│   │   │   ├── column_reader.go
│   │   │   ├── cache.go                      cold-tier block cache (LRU, byte-budget)
│   │   │   └── verify.go                     SHA-256 verification, quarantine
│   │   ├── lifecycle/
│   │   │   ├── state.go                      hot→warm→cold→frozen FSM
│   │   │   ├── merge.go                      compaction
│   │   │   ├── split.go
│   │   │   ├── retention.go
│   │   │   └── s3.go                         multipart upload, range read
│   │   └── catalog/                          metadata repo (PostgreSQL)
│   │       ├── repo.go
│   │       ├── buckets.go
│   │       └── delsets.go
│   ├── ingest/                               ── PHASE 3 ──
│   │   ├── gateway/
│   │   │   ├── server.go                     mTLS gRPC ingest
│   │   │   ├── auth.go                       forwarder token verify
│   │   │   ├── ratelimit.go
│   │   │   └── router.go                     index/shard → indexer
│   │   ├── pipeline/
│   │   │   ├── parser.go                     line framing, multiline, JSON
│   │   │   ├── timestamp.go
│   │   │   ├── props.go                      sourcetype config application
│   │   │   ├── transform.go                  regex/sed-like transforms
│   │   │   └── fields.go                     INDEXED_FIELDS extraction
│   │   ├── replicator/
│   │   │   ├── primary.go                    credit-window forwarding
│   │   │   ├── follower.go
│   │   │   └── dedup.go
│   │   └── internal/                         _internal metric emitter for ingest
│   │       └── metrics.go
│   ├── cluster/                              ── PHASE 3/5 ──
│   │   ├── membership/
│   │   │   ├── etcd.go                       leases, watch, heartbeat
│   │   │   └── node.go                       node identity, failure domain
│   │   ├── placement/
│   │   │   ├── rf.go                         RF/SF aware placement
│   │   │   ├── rebalance.go
│   │   │   └── health.go
│   │   ├── lease/
│   │   │   └── bucket_lease.go
│   │   └── jobs/
│   │       ├── job.go                        idempotent job framework
│   │       ├── tiering.go
│   │       └── gc.go
│   ├── auth/                                 ── PHASE 5 ──
│   │   ├── password.go                       argon2id
│   │   ├── jwt.go                            session tokens
│   │   ├── totp.go
│   │   ├── rbac.go                           capability + index grant evaluation
│   │   ├── forwarder_token.go                enroll/rotate/revoke
│   │   └── middleware.go                     HTTP/gRPC interceptors
│   ├── alerting/                             ── PHASE 5 ──
│   │   ├── scheduler.go                      singleton leader, cron
│   │   ├── cron.go                           cron parser (5/6-field, @every)
│   │   ├── realtime.go                       sliding-window
│   │   ├── throttle.go                       dedup + suppression
│   │   ├── state.go                          firing/resolved FSM
│   │   └── dispatch/
│   │       ├── dispatch.go                   interface + retry/backoff
│   │       ├── webhook.go
│   │       ├── slack.go
│   │       ├── pagerduty.go
│   │       ├── email.go
│   │       └── secretref.go                  resolve secret_ref via KMS/Vault
│   ├── api/                                  ── PHASE 5 ──
│   │   ├── server.go
│   │   ├── router.go
│   │   ├── handlers/
│   │   │   ├── search.go                     POST /search, SSE /search/{id}/stream
│   │   │   ├── indexes.go
│   │   │   ├── saved_searches.go
│   │   │   ├── alerts.go
│   │   │   ├── dashboards.go
│   │   │   ├── users_roles.go
│   │   │   ├── forwarders.go
│   │   │   ├── cluster.go
│   │   │   ├── audit.go
│   │   │   └── health.go
│   │   ├── client/search_client.go           gRPC client to search tier
│   │   ├── sse/hub.go
│   │   └── middleware/                       auth, tenant, ratelimit, request-id, recovery
│   ├── store/                                ── PHASE 5 ──
│   │   ├── pg.go                             pgxpool, RLS session vars, tx helpers
│   │   ├── migrations/
│   │   │   ├── 0001_init.up.sql
│   │   │   ├── 0001_init.down.sql
│   │   │   ├── 0002_catalog.up.sql
│   │   │   ├── 0002_catalog.down.sql
│   │   │   ├── 0003_alerts.up.sql
│   │   │   ├── 0003_alerts.down.sql
│   │   │   ├── 0004_audit_rls.up.sql
│   │   │   └── 0004_audit_rls.down.sql
│   │   └── queries/                          sqlc-generated
│   │       ├── users.sql
│   │       ├── roles.sql
│   │       ├── buckets.sql
│   │       ├── saved_searches.sql
│   │       └── alerts.sql
│   ├── metrics/                              prometheus collectors + OTLP traces
│   │   ├── registry.go
│   │   ├── ingest.go
│   │   ├── search.go
│   │   └── cluster.go
│   └── testkit/                              shared test harness
│       ├── pgtest.go                         ephemeral PG (testcontainers)
│       ├── s3test.go                         MinIO container
│       ├── fixtures.go                       synthetic nginx/syslog corpora
│       └── golden.go                         golden-file helpers
│
├── agent/                                    ── PHASE 2 (Rust) ──
│   ├── Cargo.toml                            workspace
│   ├── rust-toolchain.toml
│   ├── crates/
│   │   ├── fwd-core/                         config, event model, errors
│   │   │   ├── src/{lib,config,event,error}.rs
│   │   │   └── tests/
│   │   ├── fwd-inputs/
│   │   │   ├── src/{lib,file_tail,syslog_tcp,syslog_udp,journald,win_event,metrics,exec,multiline}.rs
│   │   │   └── tests/
│   │   ├── fwd-spool/                        WAL spool + checkpointing
│   │   │   ├── src/{lib,segment,checkpoint,index,recover}.rs
│   │   │   └── tests/
│   │   ├── fwd-transport/                    mTLS gRPC client, batching, backoff
│   │   │   ├── src/{lib,batch,client,retry,ack,enroll}.rs
│   │   │   └── tests/
│   │   ├── fwd-metrics/                      internal counters, heartbeat
│   │   │   └── src/lib.rs
│   │   └── fwd-ffi/                          optional C ABI for embedded use
│   │       └── src/lib.rs
│   ├── proto/                                copied/generated from api/proto
│   ├── packaging/
│   │   ├── systemd/sable-forwarder.service
│   │   ├── deb/DEBIAN/{control,postinst,prerm}
│   │   ├── rpm/sable-forwarder.spec
│   │   ├── msi/Product.wxs
│   │   └── homebrew/sable-forwarder.rb
│   └── benches/
│       ├── tail_throughput.rs                lines/sec tailing 1 GiB file
│       └── spool_write.rs
│
├── web/                                      ── PHASE 6 (React + TS) ──
│   ├── package.json
│   ├── pnpm-lock.yaml
│   ├── tsconfig.json
│   ├── vite.config.ts
│   ├── tailwind.config.ts
│   ├── postcss.config.js
│   ├── index.html
│   ├── public/
│   └── src/
│       ├── main.tsx
│       ├── app/
│       │   ├── App.tsx
│       │   ├── router.tsx
│       │   └── providers.tsx                 auth, tenant, query client
│       ├── lib/
│       │   ├── api.ts                        typed client generated from OpenAPI
│       │   ├── sse.ts                        search progress stream
│       │   ├── spl-language.ts               Monaco language definition
│       │   ├── spl-completions.ts            command/field autocomplete
│       │   └── format.ts
│       ├── components/
│       │   ├── SearchBar.tsx                 Monaco + time range picker + run
│       │   ├── TimeRangePicker.tsx           relative time presets
│       │   ├── Histogram.tsx                 uPlot, brush-to-zoom
│       │   ├── FieldSidebar.tsx              top values, filters, quick stats
│       │   ├── ResultsTable.tsx              virtualized, column resize
│       │   ├── EventList.tsx                 raw event viewer, expand JSON
│       │   ├── StatsPanel.tsx
│       │   ├── JobProgress.tsx
│       │   ├── SavedSearchDialog.tsx
│       │   ├── AlertEditor.tsx
│       │   ├── DashboardGrid.tsx             react-grid-layout
│       │   ├── panels/{TimechartPanel,TablePanel,SingleValuePanel,MapPanel}.tsx
│       │   └── ui/                           shadcn-style primitives
│       ├── routes/
│       │   ├── SearchRoute.tsx
│       │   ├── DashboardsRoute.tsx
│       │   ├── AlertsRoute.tsx
│       │   ├── SettingsRoute.tsx             indexes, roles, forwarders
│       │   ├── ClusterRoute.tsx
│       │   └── LoginRoute.tsx
│       ├── hooks/
│       └── styles/
│   └── e2e/
│       ├── playwright.config.ts
│       └── specs/{search,alerts,dashboards,rbac}.spec.ts
│
├── deploy/
│   ├── docker/
│   │   ├── Dockerfile.indexer                multi-stage, distroless
│   │   ├── Dockerfile.search
│   │   ├── Dockerfile.gateway
│   │   ├── Dockerfile.api
│   │   ├── Dockerfile.cluster
│   │   ├── Dockerfile.scheduler
│   │   ├── Dockerfile.web                    static build served by api
│   │   └── Dockerfile.forwarder
│   ├── compose/
│   │   ├── docker-compose.yml                full local cluster
│   │   ├── docker-compose.observability.yml  prometheus, grafana, loki
│   │   └── .env.example
│   ├── helm/sable/
│   │   ├── Chart.yaml
│   │   ├── values.yaml
│   │   ├── values.{dev,staging,prod}.yaml
│   │   └── templates/
│   │       ├── _helpers.tpl
│   │       ├── postgresql.yaml               or external secret ref
│   │       ├── etcd.yaml
│   │       ├── minio.yaml
│   │       ├── gateway-{deployment,service,hpa,pdb}.yaml
│   │       ├── indexer-{statefulset,service,pdb}.yaml
│   │       ├── search-{deployment,service,hpa}.yaml
│   │       ├── api-{deployment,service,ingress}.yaml
│   │       ├── cluster-{deployment,rbac}.yaml
│   │       ├── scheduler-{deployment,serviceaccount}.yaml
│   │       ├── servicemonitor.yaml
│   │       ├── networkpolicy.yaml
│   │       └── NOTES.txt
│   ├── k8s/                                  raw manifests for the e2e CI cluster
│   │   └── kind-config.yaml
│   └── certs/                                dev only: mkcert-generated mTLS material
│       └── generate.sh
│
├── tools/
│   ├── splgen/                               SPL corpus generator for parser fuzzing
│   ├── loggen/                               synthetic log generator (nginx, syslog, JSON)
│   ├── bucketdump/                           human-readable bucket inspector (debug)
│   ├── bench/                                load generators (ingest, search)
│   └── license-header/
│
├── scripts/
│   ├── dev-up.sh                             compose up + migrate + seed
│   ├── dev-down.sh
│   ├── gen-proto.sh
│   ├── gen-web-client.sh                     openapi → TS
│   ├── migrate.sh                            golang-migrate wrapper
│   ├── seed.sh                               demo tenant, users, indexes, data
│   └── e2e.sh                                kind cluster + smoke tests
│
└── test/
    ├── integration/                          cross-service Go tests (build tag `integration`)
    │   ├── ingest_to_search_test.go
    │   ├── replication_failover_test.go
    │   ├── bucket_lifecycle_test.go
    │   ├── spl_end_to_end_test.go
    │   ├── rbac_isolation_test.go
    │   └── alert_dispatch_test.go
    ├── chaos/                                toxiproxy scenarios
    │   ├── network_partition_test.go
    │   ├── disk_full_test.go
    │   └── slow_indexer_test.go
    ├── load/                                 k6 + vegeta scripts
    │   ├── ingest.js
    │   └── search.js
    └── testdata/
        ├── logs/{nginx,syslog,json,windows,csv}/
        └── spl/{valid,invalid}/              golden parser corpus
```

## Phase → directory map

| Phase | Primary directories | Acceptance artifact |
|---|---|---|
| 1 | `docs/phase1/` | this doc set |
| 2 | `agent/`, `cmd/sable-forwarder`, `api/proto/ingest` | `agent/benches`, spool recovery tests |
| 3 | `internal/bucket/`, `internal/ingest/`, `internal/cluster/`, `cmd/sable-indexer`, `cmd/sable-gateway` | `test/integration/bucket_*`, `replication_*` |
| 4 | `internal/spl/`, `cmd/sable-search` | `test/testdata/spl`, `test/integration/spl_end_to_end` |
| 5 | `internal/auth/`, `internal/alerting/`, `internal/api/`, `internal/store/`, `cmd/sable-{api,scheduler,cluster}` | `rbac_isolation`, `alert_dispatch` |
| 6 | `web/`, `deploy/` | Playwright specs, helm lint, compose smoke |

## Module boundaries (enforced by `depguard`)

- `internal/bucket/*` may not import `internal/spl/*` (storage knows nothing of query
  semantics, except the shared `textnorm`).
- `internal/spl/*` may not import `internal/store` (planner receives catalog snapshots
  through an interface).
- `internal/api/*` may not import `internal/bucket/*` (all reads go through search RPC).
- `agent/*` is a separate Cargo workspace; it has no Go dependency and appears on the wire
  only via generated protobuf.
- `web/` talks only to `api/openapi/sable-api.v1.yaml`; no direct gRPC from the browser.

## Generated code policy

Generated files are committed (proto stubs, sqlc, OpenAPI client) so a fresh clone builds
without codegen toolchains, and CI verifies `make gen && git diff --exit-code`.
