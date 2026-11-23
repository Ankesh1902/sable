# Project notes

freecode reads this file before every change. Add anything it should always remember about this project.

## Sable — distributed log management platform (Splunk-compatible)

### Status
- **Phase 1 (specs/ADRs):** complete. Authoritative docs in `docs/phase1/`.
- **Phase 2 (Rust forwarder):** complete in `agent/`.
- **Phase 3:** complete. Storage engine, ingest pipeline, gateway admission,
  replicator, placement, leases, etcd adapter, lifecycle jobs and `_internal`
  emission are all written and tested. Both binaries (`cmd/sable-indexer`,
  `cmd/sable-gateway`) build, vet clean, and have been smoke-tested end to end
  over real HTTP (gateway → indexer: 3 events accepted, sealed and registered).
- **Phase 4 (SPL):** complete in `internal/spl` — lexer, parser, planner with
  map/reduce split, distributed aggregation with exact `avg`/`stdev` (Welford),
  `dc`, sort/top-N pushdown, `timechart`, and `top` as parser sugar over
  `stats | sort | head`.
- **Phase 5 (search head):** complete in `internal/searchhead` — local and
  remote searchers, catalog and node discovery, hybrid mode, search-time field
  extraction, and result analysis (histogram, field stats, patterns).
- **Phase 6 (UI):** complete in `internal/ui` — Splunk-style Search & Reporting
  console, embedded assets, no build step. Also `internal/workspace` (saved
  searches, alerts, settings) with an HTTP surface and an alert scheduler.

### Build and test
```sh
export PATH=$HOME/.local/go/bin:$PATH    # Go is not on PATH by default
go test ./... -race                      # full tree, 1s–12s per package
go vet ./... && gofmt -l .
go build ./cmd/...
```
Run the binaries:
```sh
go build -o /tmp/sable-indexer ./cmd/sable-indexer
go build -o /tmp/sable-gateway ./cmd/sable-gateway
/tmp/sable-indexer -addr 127.0.0.1:9100 -root ./data -etcd 127.0.0.1:2379
SABLE_FORWARDER_TOKEN=... /tmp/sable-gateway -addr 127.0.0.1:9000 \
  -indexers 127.0.0.1:9100 -upstream-token ...
```
`-etcd ""` runs the indexer single-node with local leases (it warns at startup).
That is only safe with exactly one indexer.
Scale/crash acceptance lives in `internal/acceptance/`:
`SABLE_ACCEPTANCE_SCALE=10000000`, `SABLE_FUZZ_ITERS=10000000`,
`SABLE_ACCEPTANCE_BUCKET_EVENTS` (docs per sealed bucket, default 250k).

The round-trip criterion is 10M events, but **not** one 10M-doc bucket. `Seal`
builds the term index in memory (`postings.Builder` holds every posting in a Go
map), so a single 10M-doc seal needs several GB and gets OOM-killed under the
4 GB cgroup. The test seals a series of bounded buckets, exactly as an indexer
rolls at `max-hot-docs`. Keep it that way: it is the production shape, and it is
what makes the 10M run fit.

### Cluster architecture notes
- `internal/cluster/etcd` adapts `clientv3` to `lease.KV` and is the only place
  the etcd client is imported. `PutIfNotExist` uses a txn compare on
  `CreateRevision`, never Get-then-Put.
- `jobs.Scheduler.Stop()` stops scheduling first and drains in-flight passes for
  `DrainTimeout` (default 30s) before cancelling them. Cancelling immediately
  loses half-done uploads; draining is what makes shutdown restart-safe.
- `Catalog.Register` does not make a bucket visible. Visibility is a separate
  `AddActive` / `SwapActive`, so a merge child never appears before the swap.
- `_internal` writes go through the normal ingest path, with a recursion guard
  that drops events about `_internal` buckets themselves.

### Verification rules
- Never claim a result without observing the exit status of the command that
  produced it. Record measured numbers, not intended ones.
- Known limit: the workspace has a 4 GB memory cgroup. Scale tests **must
  stream** (`generateRange`) rather than materialise the corpus, or they get
  OOM-killed (this happened at 10M events).
- The 10M-event round-trip criterion streams and writes a JUnit report; see
  `test-results/` for the last observed run.

### Demo dashboard
`cmd/sable-demo` is a local dev tool, not a shipped service. It drives the real
engine (ingest → seal → search → corrupt) and reports only measured values.
```sh
export PATH=$HOME/.local/go/bin:$PATH
go run ./cmd/sable-demo -addr 0.0.0.0:$PORT     # preview panel uses this
```
Verify it in a browser with Playwright at `/opt/freecode-tools/node_modules/playwright/index.mjs`
(needs `playwright install chromium` and `playwright install-deps chromium`).

### Web console
The UI is embedded plain HTML/CSS/JS in `internal/ui/assets/`, served same-origin
with the API. **The URL is the state**: query, time range, result tab and pinned
fields all live in query params, so every view is bookmarkable. Do not add
client-side state that cannot be reconstructed from the URL.

- `internal/searchhead/analysis.go` computes the timeline, field stats and log
  patterns from the merged rows the response already carries, so the numbers
  cannot disagree with the table. Sampling strides rather than taking a prefix —
  a prefix would summarise only the oldest events and read as a trend.
- Field extraction is split on purpose. A query extracts only the fields it
  names (`referencedFields`). Discovery extraction (`ExtractAll`) runs over a
  bounded sample so the sidebar can show what exists. `bucket_id`/`doc_id` are
  marked `internal` and hidden: they are on every row and would otherwise
  dominate the field list.
- In local mode (head owns a bucket root, no indexer) the status collector
  reports the local store, not the configured upstream. Probing a non-existent
  indexer there reported a healthy head as "unreachable".

### Seeding demo data
```sh
go run ./cmd/sable-seed -demo -root /tmp/preview-data   # main + security
/tmp/sable-search-head -addr 0.0.0.0:$PORT -root /tmp/preview-data \
  -indexes main,security -workspace /tmp/preview-data/workspace.json
```
Browser checks: `node tools/ui-check.mjs` (function) and
`node tools/ui-layout.mjs` (geometry/scrolling). They expect the preview running
on 127.0.0.1:3000.

### Design decisions worth remembering
- Bucket format is custom (ADR 0002), not Tantivy/Bleve. PostgreSQL is the durable
  source of truth; etcd only holds leases (ADR 0003). SPL: RE2 only (ADR 0004).
- `internal/textnorm` is the single normalizer for indexer and planner; changing
  it requires a `textnorm_version` bump.
- Tokenizer keeps runs whole per §4.1, so `item` is **not** a term inside
  `/item/261`. This surprises users; the demo explains it on the page.
- High-cardinality terms stay indexed; the planner skips them by `doc_freq`.
  Deleting them would be silent data loss.
- A sealed bucket is immutable: `writer.Open` refuses a directory containing
  `manifest.json`.
- Where code deviates from the spec, the deviation is documented at the call site.
- Tests were corrected (not the code) where they contradicted the spec's own
  arithmetic: `TestLateEventWidensSpan`, `TestNegativeTimesUseFloorDivision`,
  `TestCandidatesNarrowsToIntersectingBuckets`, `TestTokenizeStandard`.

### Test-harness notes
- `go vet` rejects `p.Marshal()[:]` on non-addressable array returns; assign to a
  variable first.
- `pkill -f sable-indexer` kills the invoking shell (the pattern matches its own
  command line). Kill by listening port instead.
- `go run` of a helper that imports `internal/...` must live inside the module,
  not in `/tmp`; a throwaway `./tmp_mkframe` package works. Delete it after.
- The bucket key is partition-derived, so a late event for an already-sealed
  partition rolls to `<id>_2`, `_3`, … (`indexer.freeBucketID`). The lease and the
  writable check must use the rolled id, not the candidate.
- Capture test JSON for the demo/UI with `go test ./... -json > test-results/go-test.json`.
