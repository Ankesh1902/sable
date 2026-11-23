# Phase 3 — Indexer, ingestion pipeline, bucket storage engine

Go implementation, per `docs/phase1/04-monorepo.md`. This file tracks build state so a
future session knows exactly what is verified and what is not.

## Layout

```
go.work                       workspace
cmd/sable-indexer/            indexer binary (HOT writer + reader + lifecycle)
cmd/sable-gateway/            mTLS ingest gateway (forwarder-facing)
cmd/sable-cluster/            control plane: leases, placement, jobs
internal/bucket/format/       on-disk types (manifest, journal, terms, postings, columns,
                              bloom, time.idx) — mirrors 02-storage-format.md
internal/bucket/writer/       HOT writer, group commit, seal
internal/bucket/reader/       Bucket reader, corrupt-block degradation, block cache
internal/textnorm/            shared term normalization + timestamp extraction
internal/ingest/              gateway auth/ratelimit/router, pipeline, replicator
```

## Status

| Area | State |
|---|---|
| `format` (manifest, varint, crc, journal block framing) | landed, unit tested |
| `textnorm` (NFKC + tokenizer + timestamp) | landed, unit tested |
| `writer` (HOT append, seal) | in progress |
| `reader` (scan, block fetch, degradation) | in progress |
| gateway / pipeline / replicator | not started |
| lifecycle, catalog, cluster | not started |

## Verification rule

Nothing in this file is claimed as working until `go test ./...` has been run and its exit
status observed. A module that has not been compiled is described as *written*, never as
*working*.
