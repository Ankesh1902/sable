# ADR 0002 — Custom segmented bucket format instead of embedding Tantivy/Bleve

**Status:** accepted (Phase 1)
**Deciders:** storage & search
**Affects:** Phase 3, Phase 4

## Context

The spec allows "Tantivy/Bleve core wrapped in a custom time-bucket lifecycle manager."
The deciding question is not raw search speed — both are excellent — but whether an
embedded engine's assumptions match Sable's requirements:

| Requirement | Embedded engine behavior | Impact |
|---|---|---|
| Immutable, time-partitioned buckets with Hot→Warm→Cold→Frozen | assumes an open index directory, mutates segments in place | lifecycle becomes a wrapper that must never reopen a sealed index; merges fight the engine's own merger |
| `_raw` byte-exact retention for `rex`/`transaction` | stores documents as stored fields; per-doc overhead and no block-level random access | larger buckets, slower field extraction, no cheap "give me docs 1000–1064" |
| Object-store-first reads (S3 range GET, cold cache) | mmap-oriented local FS, seeks all over | cold tier becomes effectively unusable; must download whole index |
| Map-phase partial aggregation inside the indexer | no hook; would mean materializing all matching docs over RPC | destroys the sub-second budget and saturates the network |
| Bloom + postings + column pruning with a known memory ceiling | internal, tunable but opaque | cannot guarantee per-query memory; risk of OOM in the indexer |
| Multi-tenant physical isolation of index bytes | single index per directory | needs one engine instance per bucket, large fixed overhead per bucket |

Sable's search pattern is also narrower than a general text engine's: keyword/boolean term
matching, CIDR, field comparison, regex extraction on a pruned doc set, and aggregations.
It does not need BM25 ranking, phrase queries, or distributed scoring.

## Decision

Implement a **custom bucket format** (see `02-storage-format.md`) with:

- append-only **journal** of zstd blocks with per-block CRC and a doc directory,
- **front-coded term dictionary + blocked delta-varint postings**,
- **split-block bloom filters** for negative lookups,
- **columnar** storage for indexed fields with null bitmaps,
- **time→doc-range index** because doc order is arrival order,
- SHA-256 manifest as the commit point, and a `Bucket` reader interface the search tier
  consumes.

Dependencies are limited to `klauspost/compress` (zstd), a Roaring bitmap library, an
xxh3 implementation, and `cespare/xxhash`. Everything else is ~4k lines of owned code.

## Alternatives considered

1. **Tantivy (Rust) exposed via CGO/FFI.** Loses the single-language Go server, adds a C
   ABI to a network service, and still cannot do object-store range reads or in-indexer
   partial aggregation without forking it.
2. **Bleve (pure Go).** Closest fit, but its index is mutable and locally mmap'd; sealing
   and shipping to S3 means copying an opaque directory tree we cannot prune by column or
   verify per block. Cold-tier search would need full downloads.
3. **ClickHouse / Loki-style columnar store.** Excellent for aggregation, but adopting it
   means a second distributed system to operate, and it does not give us Splunk-shaped
   buckets, RF/SF placement, or `_raw`-exact regex semantics without fighting its model.

## Consequences

- We own the format and its migrations. Mitigated by a versioned manifest, a golden
  round-trip test corpus, and `tools/bucketdump` for inspection.
- We must be disciplined about the reader contract; corrupt blocks degrade to partial
  results with warnings instead of failing a query.
- Upside: bucket bytes are verifiable, range-readable, and safe to serve from a cold
  object store, and the map phase can aggregate in place.

## Verification

- Round-trip property tests: write N random events → seal → read → compare `_raw` and all
  indexed fields byte-for-byte (`internal/bucket/*_test.go`, fuzz target on the journal).
- Corruption tests: flip a byte in each region and assert the reader returns
  `ErrBlockCorrupt` with the right doc range rather than wrong data.
- Benchmark gate: 100 GB synthetic scan must plan, map, and reduce inside the latency
  budget in `01-architecture.md` §4.
