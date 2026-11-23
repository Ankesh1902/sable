# Sable

An open-source distributed log management, SIEM and observability platform with a
Splunk-compatible tier split: **Universal Forwarder → Indexer → Search Head**, a
schema-on-read bucket storage engine, and an SPL-style piped query language.

Status: **all six phases implemented.** Specs and ADRs are frozen in `docs/phase1/`;
the forwarder, storage engine, ingest pipeline, search head and web console are
written and tested. See `AGENTS.md` for build, test and demo commands.

## Read this first

| Document | What it fixes |
|---|---|
| [`docs/phase1/01-architecture.md`](docs/phase1/01-architecture.md) | Tiers, data flow, failure semantics, SLOs, threat model |
| [`docs/phase1/02-storage-format.md`](docs/phase1/02-storage-format.md) | Byte-level bucket layout, manifest, journal, index, bloom, lifecycle |
| [`docs/phase1/03-spl-grammar.ebnf`](docs/phase1/03-spl-grammar.ebnf) | Normative query grammar + error codes |
| [`docs/phase1/04-monorepo.md`](docs/phase1/04-monorepo.md) | Repository tree and module boundaries |
| [`docs/phase1/05-postgres-schema.sql`](docs/phase1/05-postgres-schema.sql) | Executable PostgreSQL DDL (RBAC, catalog, alerts, audit, RLS) |
| [`docs/phase1/06-adr/`](docs/phase1/06-adr/) | Language, storage engine, coordination, and SPL dialect decisions |
| [`docs/phase1/07-phase-plan.md`](docs/phase1/07-phase-plan.md) | Per-phase deliverables and acceptance tests |

## Quick start

```bash
export PATH=$HOME/.local/go/bin:$PATH

# 1. Seed a demo corpus (main + security indexes) and start the search head,
#    which serves both the API and the web console.
go run ./cmd/sable-seed -demo -root ./data
go run ./cmd/sable-search-head -addr 127.0.0.1:9001 -root ./data \
  -indexes main,security -workspace ./data/workspace.json
# open http://127.0.0.1:9001
```

Try `index=main status>=500 | stats count by host` — the console shows a timeline,
a field sidebar with top values, and the Statistics tab for the aggregation.

## What is implemented

| Phase | Component | Where |
|---|---|---|
| 1 | Specs, ADRs, SPL grammar, PostgreSQL DDL | `docs/phase1/` |
| 2 | Rust universal forwarder (128 tests) | `agent/` |
| 3 | Bucket storage engine, ingest pipeline, gateway, replicator, placement, leases, etcd | `internal/bucket`, `internal/ingest`, `internal/cluster` |
| 4 | SPL lexer, parser, planner with map/reduce split, distributed aggregation | `internal/spl` |
| 5 | Search head: discovery, local/remote shards, field extraction, result analysis | `internal/searchhead` |
| 6 | Web console (Splunk-style), saved searches, alerts, settings | `internal/ui`, `internal/workspace` |

## Testing

```bash
go test ./...              # all packages
go test -race ./...        # race detector
go vet ./... && gofmt -l .
cd agent && cargo test     # forwarder
```

Browser checks for the console live in `tools/` and expect it running on
`127.0.0.1:3000`: `node tools/ui-check.mjs` and `node tools/ui-layout.mjs`.

## Verifying the Phase 1 schema

The DDL and its security semantics are tested, not asserted:

```bash
# fresh database
createdb sable
psql -d sable -v ON_ERROR_STOP=1 -f docs/phase1/05-postgres-schema.sql

# 23 assertions: bucket immutability, corrupt-state guard, RF/SF, replica cap,
# audit append-only, soft-delete name reuse, cross-tenant RLS denial, fail-closed
# unset tenant, RBAC grant uniqueness
psql -d sable -v ON_ERROR_STOP=1 -f test/schema/schema_selftest.sql
# => ALL CHECKS PASSED
```

Last verified on PostgreSQL 15.20: schema applies in one transaction (32 tables) and all
22 self-tests pass, including the fail-closed RLS check when `app.tenant_id` is unset.

## Design in one paragraph

Forwarders tail files, syslog and host metrics, spool to disk when the network is down, and
ship zstd batches over mTLS. The gateway authenticates and routes; indexers write immutable,
time-partitioned buckets (Hot → Warm → Cold → Frozen) to local NVMe and S3, with an inverted
index, bloom filters, columnar fields and a CRC'd raw journal. Search heads parse a pipe-based
SPL dialect, prune buckets from the catalog, push map work (term sets, column pruning, partial
aggregations) down to indexers, and reduce with mergeable sketches. PostgreSQL is the source
of truth for tenant metadata, RBAC and the bucket catalog; etcd provides leases and leader
election for placement, lifecycle jobs and the alert scheduler.

## License

Apache-2.0.
