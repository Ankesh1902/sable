# Sable — Phase 1.2 Storage & Bucket Specification

**Format version:** `SBLB` / `1`
**Endianness:** little-endian for all integers.
**Strings:** UTF-8. Length-prefixed as `u32 byte_len` unless stated otherwise.
**Checksums:** CRC32C (Castagnoli, masked per RFC 3720) for blocks/frames;
SHA-256 for whole files and manifest digest.
**Compression:** Zstandard (`zstd`), frame format, no dictionaries stored inline (the
dictionary ID, if used, is recorded in the manifest and resolved from
`<bucket>/dict/<id>.zdict`).

This document is normative. A reader that encounters an unknown `format_major` must refuse
the bucket. Writers must bump `format_major` only for incompatible changes; additive
changes bump `format_minor` and readers must ignore unknown fields in the manifest.

---

## 1. Directory layout

A bucket is a **self-contained directory** that can be copied with `cp -r` / `tar` and
served by any indexer.

```
<bucket_root>/<index>/<state>/<YYYY>/<MM>/<DD>/
└── b_<index>_<YYYYMMDDTHHMMSSZ>_<seq:010d>_<hash8>/      bucket dir, immutable once sealed
    ├── manifest.json              # authoritative metadata (see §2). Written LAST, atomically.
    ├── journal.jrnl               # append-only raw event journal + event directory (§3)
    ├── journal.jrnl.crc           # per-block CRC32C table, fixed 4 B per block (§3.5)
    ├── terms.dict                 # sorted term dictionary (§4)
    ├── terms.post                 # postings lists, blocked/varint (§4.3)
    ├── fields.col                 # columnar field store (§5)
    ├── fields.str                 # string dictionary + value columns (§5.4)
    ├── bloom.bin                  # split-block bloom filter over terms (§6)
    ├── time.idx                   # time → doc-range index for pruning (§7)
    ├── stats.json                 # per-field summary, cardinality, numeric histograms
    ├── summary                      # optional search-time aggregates (stats/tsidx-like)
    ├── fields.usr                 # extracted field definitions used at index time (small)
    ├── dict/
    │   └── <zdict_id>.zdict       # zstd dictionary, if used
    └── .sealing                   # empty marker present while sealing; removed after verify
```

Rules:

- `<hash8>` is the first 8 hex chars of the bucket's `content_hash` (SHA-256 over the
  canonical manifest with the `content_hash` field cleared). It makes bucket paths
  collision-resistant and verifiable by eye.
- `<seq>` is a monotonically increasing per-index counter allocated from
  `index_catalog.next_bucket_seq` inside a transaction — no two buckets share a seq, even
  across restarts.
- No file inside a sealed bucket is ever modified in place. Retention/compaction creates a
  new bucket directory.
- `manifest.json` is the **commit point**. If a crash leaves files without a manifest, the
  directory is garbage and removed by the `gc` job after 1 h.

---

## 2. `manifest.json`

```jsonc
{
  "format": { "magic": "SBLB", "major": 1, "minor": 0 },
  "bucket_id": "b_main_20250301T000000Z_0000000042_9f3a1c22",
  "tenant_id": "t_acme",
  "index": "main",
  "state": "warm",                     // hot|warm|cold|frozen|corrupt
  "created_at": "2025-03-01T00:00:03.114Z",
  "sealed_at": "2025-03-01T00:30:00.000Z",
  "time_range": { "min_ms": 1740787200000, "max_ms": 1740788999999 },
  "doc_count": 148213,
  "deleted_count": 0,                  // tombstones applied from delsets
  "raw_bytes": 152084736,
  "stored_bytes": 38120448,
  "codec": { "name": "zstd", "level": 3, "dict_id": 0 },
  "files": [
    { "name": "journal.jrnl",  "bytes": 33102848, "blocks": 253, "sha256": "…64 hex…" },
    { "name": "terms.dict",    "bytes": 2108416,  "sha256": "…" },
    { "name": "terms.post",    "bytes": 6114304,  "sha256": "…" },
    { "name": "fields.col",    "bytes": 1811456,  "sha256": "…" },
    { "name": "fields.str",    "bytes": 942080,   "sha256": "…" },
    { "name": "bloom.bin",     "bytes": 524288,   "sha256": "…" },
    { "name": "time.idx",      "bytes": 8192,     "sha256": "…" },
    { "name": "stats.json",    "bytes": 14336,    "sha256": "…" },
    { "name": "summary",       "bytes": 0,        "sha256": "…" },
    { "name": "journal.jrnl.crc","bytes": 1012,   "sha256": "…" }
  ],
  "sourcetypes": ["access_combined", "syslog"],
  "hosts": ["web-01", "web-02"],
  "sources": ["/var/log/nginx/access.log"],
  "indexed_fields": ["host", "source", "sourcetype", "status", "bytes"],
  "event_id_range": { "first": 184201, "last": 332414 },
  "doc_id_encoding": "blocked_u32",    // see §3.4
  "segments": [                         // column segment directory
    { "field": "_raw", "start_doc": 0, "num_docs": 65536, "enc": "zstd-raw" },
    { "field": "_raw", "start_doc": 65536, "num_docs": 82677, "enc": "zstd-raw" }
  ],
  "bloom": { "kp": 10, "block_docs": 8192, "num_blocks": 19, "hash": "xxh3-128" },
  "replication": { "rf": 2, "sf": 2, "copies": ["idx-a", "idx-b"] },
  "lineage": { "parents": [], "op": "ingest" },   // or "merge" | "restore" | "split"
  "content_hash": "sha256:…",
  "manifest_epoch": 3,
  "signature": { "alg": "ed25519", "key_id": "idx-a-2025", "sig": "base64…" }
}
```

`stats.json` (kept separate so the manifest stays small and hot):

```jsonc
{
  "fields": {
    "status": {
      "type": "long", "count": 148213, "nulls": 0,
      "min": 200, "max": 504, "avg": 297.4,
      "top": [["200", 99123], ["404", 30112], ["500", 1201]],
      "cardinality_est": 11, "hll": "base64…"          // HLL++ p=14, sparse
    },
    "bytes": { "type": "long", "min": 0, "max": 9182734, "sum": 81237401233,
               "tdigest": "base64…" },                  // t-digest, compression 100
    "clientip": { "type": "ip", "cardinality_est": 41233, "top": [["10.1.2.3", 8821]] },
    "uri": { "type": "string", "cardinality_est": 9421, "top": [["/healthz", 55102]] }
  },
  "time": { "min_ms": 1740787200000, "max_ms": 1740788999999, "per_minute": [812, 903, …] }
}
```

Integrity rules:

1. `files[].sha256` covers the file bytes exactly.
2. `content_hash` = SHA-256 of `manifest.json` serialized with **sorted keys**, 2-space
   indent, and `content_hash` set to `""`. This is the value used in bucket paths and
   catalog rows.
3. `signature` is optional (off by default) and covers `content_hash`. Enables tamper
   evidence across an untrusted object store.
4. A reader must verify `journal.jrnl.crc` length == `4 * journal_blocks` and refuse
   mismatched manifests.

---

## 3. `journal.jrnl` — raw event journal

The journal is the only file that receives appends while the bucket is HOT. It stores
compressed raw events plus a per-block directory so a search can random-access one block
without decompressing the whole file.

### 3.1 File header (64 bytes)

| Offset | Size | Field | Value / notes |
|---|---|---|---|
| 0 | 4 | magic | `JRNL` (0x4C4E524A LE) |
| 4 | 2 | version | 1 |
| 6 | 2 | flags | bit0 = dictionary used |
| 8 | 8 | bucket_id_hash | xxh3-64 of bucket_id string; guards against mis-typed files |
| 16 | 4 | block_size_target | default 131072 (128 KiB uncompressed) |
| 20 | 4 | codec | 1 = zstd |
| 24 | 8 | num_events_hint | 0 while HOT, patched at seal (best-effort) |
| 32 | 32 | reserved | zero |

### 3.2 Block framing

Blocks are appended consecutively after the header. Every block has an 8-byte prefix:

```
+0  u32  compressed_len
+4  u32  uncompressed_len
```

followed by one zstd frame. `compressed_len == 0` marks an **index block** (§3.5) rather
than an event block. Total block record length = `8 + compressed_len`, aligned to 8 bytes
with zero padding (padding is not counted in `compressed_len`).

### 3.3 Uncompressed block payload

A block decompresses to a self-describing container:

```
+0    u16  n_events            (<= 4096)
+2    u16  flags               bit0 = has_embedded_doc_ids
+4    u32  events_len          byte length of the events region
+8    u32  dict_len            byte length of the local string-dict region
+12   bytes[n_events]  event_len_varint     (LEB128)
      bytes[events_len] events blob
      bytes[dict_len]   local string dict (see below)
```

Each event entry in `events blob`:

```
+0  i64  ts_ms           extracted event time, UTC ms (may be 0 if unknown)
+8  i64  index_time_ms   when the indexer accepted it
+16 u32  doc_id          absolute doc id within the bucket
+20 u8   flags           bit0=_skew, bit1=has_raw, bit2=_truncated
+21 u16  host_ref        index into local string dict
+23 u16  source_ref
+25 u16  sourcetype_ref
+27 u32  raw_len
+31 bytes[raw_len] raw   UTF-8 (lossy-normalized) raw event text
```

The **local string dict** is a flat sequence of `u16 len + UTF-8 bytes` entries; ref
`0xFFFF` means "absent". The dict is rebuilt per block and deduplicated, so a block of
1 000 nginx lines from two hosts stores `web-01`/`web-02` once each.

> Why raw text and not pre-tokenized fields: Sable is schema-on-read. Indexed fields get
> their own columns (§5), but `_raw` remains available byte-exact (after lossy UTF-8
> normalization, which is recorded with `_truncated`/replacement flags) so `rex`, `eval`
> and `transaction` behave like Splunk.

### 3.4 Doc IDs

Doc ids are **absolute, 0-based, and dense within a bucket**. They are assigned at append
time in `_time`-arrival order, *not* sorted by `_time` (events can arrive late). Sorting is
a query-time concern via §7. Deleted docs are represented by tombstones in the catalog, not
by rewriting postings; search filters deleted ids at map phase from a compact delsets file
in the bucket (`delsets/` directory, Roaring bitmap, format `SBLD/1`).

`doc_id_encoding: blocked_u32` means postings refer to 32-bit doc ids; the reserved bit
layout leaves room for a future `u64`.

### 3.5 `journal.jrnl.crc`

A flat array of `u32` CRC32C values, one per **event block**, computed over the compressed
payload (`compressed_len` bytes). Index blocks carry their own CRC inside the payload. The
table lets a reader validate a block in ~microseconds without trusting the whole file, and
lets the repair job identify a single damaged block after a torn write.

During HOT appends the CRC table is buffered and flushed with the same group commit as the
journal; on seal it is written in full and its SHA-256 recorded in the manifest.

### 3.6 Torn-write recovery

At startup an indexer scans the active bucket: reads the last block prefix, checks
`offset + 8 + compressed_len ≤ file_size` and CRC. On mismatch it truncates to the last
valid block boundary and logs `sable:bucket action=truncate_torn`. Truncation is safe
because unreplicated frames are re-sent by the forwarder (I2).

---

## 4. Inverted index: `terms.dict` + `terms.post`

### 4.1 Term normalization

A term key is `"<field>\x1f<value>"`, byte-compared. `_raw` terms are `"\x01<token>"`.
Normalization pipeline (identical in indexer and query planner — a shared Go package
`internal/textnorm` guarantees this):

1. Unicode NFKC.
2. Lowercase (Unicode simple case fold; locale-independent).
3. Split on non-alphanumeric except `_ . - @ /` (configurable via `tokenizer` in
   sourcetype props; default is "standard").
4. Drop tokens of length 1 unless the sourcetype sets `min_token_len=1`.
5. Cap token length at 128 bytes; longer tokens are indexed truncated *and* flagged so
   search can fall back to a regex scan for exactness.

### 4.2 `terms.dict` layout

```
+0   u32  magic 'TDIC' (0x43494454)
+4   u16  version = 1
+6   u16  flags
+8   u64  term_count
+16  u64  block_count
+24  block_index_offset      (u64, from file start)
      -- term block region, sorted by term bytes --
      -- block index region --
+…   u64  term_offsets[block_count+1]   offsets into term block region
+…   (block_index_offset points here)
```

Term block region is a sequence of blocks of ~64 KiB, each containing:

```
u32 n_terms
repeat n_terms:
  u8  prefix_len            common prefix with previous term in this block
  u8  suffix_len
  bytes[suffix_len] suffix
  u64 postings_offset       absolute offset into terms.post
  u32 postings_len
  u32 doc_freq
```

Front-coding + per-block restart points give ~2.1 bytes/term on real nginx/JSON logs and
O(log n) lookup with a binary search over block ranges.

### 4.3 `terms.post` layout

Postings are **blocked and delta-varint encoded**. Each postings list:

```
+0  u32  n_docs
+4  u32  n_blocks
     repeat n_blocks:
       u32  block_doc_count
       u64  first_doc_id
       bytes delta_varints[block_doc_count-1]   (LEB128, gaps between successive ids)
```

- Blocks are fixed at 128 docs: good skip granularity for `AND`/`OR` with skip lists.
- `phrases`/proximity are not supported at index time; `rex`-extracted phrases are handled
  by scanning `_raw` for the pruned doc set (documented behavior and tested in Phase 3).
- `CIDR` queries are answered from the `ip` column (§5.5) plus postings for exact terms.

### 4.4 Boolean evaluation

The map service performs set operations over **doc-id ranges**, not materialized lists:

1. Resolve each leaf to `PostingsIterator{doc, list, blockCursor}`.
2. Probe bloom (§6) first; if negative, the iterator is empty in O(1).
3. AND: leapfrog intersection using block first-doc keys.
4. OR: k-way merge.
5. NOT: range complement against `[0, doc_count)`, minus tombstone bitmap.
6. Result is a `DocSet` = either a bitmap (dense, > 1/64 selectivity) or a sorted slice
   (sparse). Threshold chosen by measured cardinality from `doc_freq`.

### 4.5 Cardinality guard

`terms.dict` records `doc_freq`; terms appearing in > 30% of docs in a bucket are skipped
by the planner (a full scan with column pruning is cheaper). This threshold is a bucket
property so behavior is reproducible for a saved search.

---

## 5. Columnar field store

Indexed fields (from `props.conf` `INDEXED_EXTRACTIONS` / `INDEXED_FIELDS`) are stored in
columns so `stats`, `where`, and field filters never decompress `_raw`.

### 5.1 `fields.col` layout

```
+0   u32 magic 'FCOL'
+4   u16 version 1
+6   u16 n_fields
+8   u64 segment_count
+16  u64 segment_index_offset
     -- per field: column descriptor table --
     -- segment payloads --
     -- segment index --
```

Column descriptor:

```
u16 name_len, bytes name
u8  type           1=long 2=double 3=bool 4=string_ref 5=ip 6=timestamp 7=bytes
u8  encoding       1=plain 2=delta_varint 3=for_bitpack 4=dict_ref 5=rle
u8  compression    1=none 2=zstd
u32 null_bitmap_len, bytes null_bitmap     (Roaring bitmap of null doc ids)
u64 payload_offset, u64 payload_len
u64 value_count
```

Encodings:

| type | encoding | notes |
|---|---|---|
| long, timestamp | `delta_varint` or `for_bitpack` | frame-of-reference with bit-packed deltas; picked per segment by trying both on first 4 096 values |
| double | `plain` + zstd | Gorilla-style XOR optional in v1.1 |
| bool | `rle` / bitmap | 1 bit/doc when dense |
| ip | `plain` as `u128` (IPv6-mapped IPv4) + zstd | CIDR match on decoded values |
| string | `dict_ref` | dict in `fields.str`, refs are `u32` delta-varint |
| bytes | `plain` + zstd | for hashes/base64 |

### 5.2 Segments

Columns are split into segments of **65 536 docs**, aligned with `manifest.segments`.
Each segment starts with a `u32 num_docs` and ends with `u32 crc32c`. Segment sizes are
reported in `fields.col`'s index so the reader can `pread` exactly one segment.

### 5.3 `fields.str` layout

```
+0   u32 magic 'FSTR'
+4   u16 version 1
+6   u16 flags
+8   u64 num_dicts
     repeat num_dicts:
       u64 dict_offset, u64 dict_len, u32 count
       -- dict payload: front-coded sorted strings, same scheme as terms.dict --
```

Dictionary ids are part of the field descriptor (`dict_id`), so two string fields can share
a dictionary when the sourcetype declares them as co-occurring (e.g. `method` and `status`).

### 5.4 Missing vs null vs empty

Three distinct states, because SIEM users care:

- missing: bit set in null bitmap.
- empty string: `dict_ref = 0`, and entry 0 of every string dict is the empty string (by
  construction, so it is never confused with a real value).
- literal `"null"`: a normal dictionary entry.

### 5.5 IP handling

IPv4 is stored as IPv4-mapped IPv6 (`::ffff:a.b.c.d`) so a single column handles both and
CIDR arithmetic is uniform. `stats` on an `ip` field reports `cardinality_est` from the
column's HLL, which is exact-in-practice up to 2^14 registers.

---

## 6. `bloom.bin` — split-block bloom filters

Avoids reading postings for terms that are absent, which dominates point lookups at scale.

```
+0   u32 magic 'BLOM'
+4   u16 version 1
+6   u16 flags
+8   u64 num_blocks
+16  u64 bits_per_block
+24  u32 k                    (number of hash probes, default 10)
+28  u32 block_docs           (docs per bloom block, default 8192)
+32  u32 hash_seed
+36  u64 filter_offset
     -- header (above, 40 bytes) then filters, block i at filter_offset + i*bits_per_block/8 --
```

- 128-bit xxh3 produces two 64-bit values; probe positions are
  `(h1 + i*h2) mod m` (Kirsch–Mitzenmacher double hashing).
- With `p=0.01`, 9.6 bits/key → `k=7`; Sable uses `k=10` at 13.8 bits/key for p≈0.001
  because the false-positive cost (a wasted postings read) is much higher than 4 extra bits.
- A doc belongs to bloom block `doc_id / block_docs`. A negative bloom means: *none of the
  terms in this block* — so a multi-term AND can skip the whole block if **any** term is
  absent.
- The bloom is written from the in-memory term set at seal time (streaming, no full
  re-read).

---

## 7. `time.idx` — time ↔ doc-range mapping

Because doc ids follow arrival order, not time order, this index makes time pruning exact.

```
+0   u32 magic 'TIDX'
+4   u16 version 1
+6   u16 bucket_minutes
+8   u64 entry_count
+16  u64 min_ms, max_ms
+24  entry_count * { i64 min_ms, i64 max_ms, u32 first_doc, u32 last_doc, u32 count }
```

- Built by sorting a `(ts_ms, doc_id)` array at seal (external merge sort, 4-byte pairs).
- Granularity 1 minute by default; a bucket > 24 h uses 15 minutes to bound the table.
- Query: given `[earliest, latest)`, produce the union of doc ranges intersecting any
  entry. Combined with the term `DocSet` via intersection.
- Late/out-of-order events widen an entry's range rather than creating a new one, so the
  table stays monotonic in `first_doc` only approximately — readers must treat entries as
  candidate ranges and always re-check `_time` per doc. (This is cheap: `_time` is decoded
  with the journal block header.)

---

## 8. `summary` — optional search-time aggregates

An empty file means "none". When present, it holds a tsidx-like aggregate store enabling
`stats` over huge time ranges without touching `_raw`:

```
+0  u32 magic 'SUMM'
+4  u16 version 1
+6  u16 n_fields
     per field: name, type, list of (interval_sec, segment list)
     each segment: { start_ms, end_ms, encoding, payload }
```

Payload kinds: `count`, `sum`, `minmax`, `tdigest`, `hll`, `topk(1024)`. The scheduler and
dashboards use `summary` when the query planner decides its interval is a divisor of the
requested `timechart` span. `summary` is rebuilt during compaction; it is never required
for correctness.

---

## 9. Lifecycle on disk

| State | Location | Mutations allowed |
|---|---|---|
| `hot` | `<root>/<index>/hot/<yyyymmdd>/<bucket>/` | append journal, flush index in memory, periodic `manifest.epoch++` with `state=hot` and only `journal.jrnl` hashed |
| `warm` | `<root>/<index>/warm/…` | none; renamed atomically after seal |
| `cold` | object store only + `cache/` | cache fill/evict only |
| `frozen` | object store `archive/` prefix | none |
| `corrupt` | `<root>/<index>/quarantine/` | operator only |

**Hot → warm seal sequence** (crash-safe, every step idempotent):

```
1. stop accepting appends for this bucket; drain in-flight (barrier)
2. flush journal tail; write journal.jrnl.crc fully
3. build terms.dict/post, fields.col/str, bloom.bin, time.idx, stats.json
4. write all files with .tmp suffix, fsync each, fsync parent dir
5. write manifest.json.tmp with content_hash + sha256 per file, fsync
6. rename .tmp → final (atomic), fsync dir
7. CAS in PostgreSQL: buckets SET state='warm', manifest_epoch=epoch+1
8. upload to S3 (multipart, 4 parallel streams, 64 MiB parts)
9. CAS: buckets SET s3_verified_at, sha256_verified=true
10. optional: unlink local files per tiering policy
```

On crash before step 6, `gc` removes the partial directory. Between 6 and 7, the next
startup finds a sealed-but-unregistered directory, verifies it, and re-registers. Between
7 and 9, the upload job is retried from `buckets.s3_upload_state`.

**Merge (compaction).** Triggered when an index has > 32 warm buckets or > 200 small
(< 100 MiB) buckets in a 24 h window. Merges N inputs into one output bucket with
`lineage.op="merge"`, `parents=[ids]`, new `content_hash`. The catalog CAS swaps
`active_bucket_set`; readers holding old bucket ids finish their query, then the parents
are marked `parent_of` and eligible for deletion. No query ever sees a half-merged state
because the bucket set is a snapshot id on the search request.

**Split.** For a bucket whose time range spans more than 24 h (common after a long ingest
outage), the cluster manager splits by day into new buckets, preserving doc order within
each.

---

## 10. Object store layout

```
s3://sable-buckets/
  <tenant_id>/<index>/<state>/<yyyy>/<mm>/<dd>/<bucket_id>/
      manifest.json
      journal.jrnl
      journal.jrnl.crc
      terms.dict
      terms.post
      fields.col
      fields.str
      bloom.bin
      time.idx
      stats.json
      summary
      .verified              (zero-byte marker written after SHA-256 verification of upload)
  <tenant_id>/_results/<search_id>/part-00000.ndjson
  <tenant_id>/_archive/…
```

- Bucket objects are uploaded with `Content-MD5` and verified by re-reading the manifest's
  `sha256` (HeadObject + ranged GET of first/last 1 MiB, then full verify in the weekly
  scrub). `.verified` is written only after full verification by the `verify-uploads` job.
- Server-side encryption: SSE-KMS with a per-tenant key. Bucket policy denies unencrypted
  PUT and non-TLS access.
- Object lock (compliance mode, optional per index) protects FROZEN buckets from deletion
  for `retention_days`.

---

## 11. Reader contract (used by Phase 3 & 4)

```go
type Bucket interface {
    Manifest() Manifest
    // TermPostings returns an iterator over doc ids for a normalized term key.
    TermPostings(ctx context.Context, term []byte) (PostingsIterator, error)
    // BloomMayContain answers per bloom block; false is definitive.
    BloomMayContain(term []byte, docID uint32) (bool, error)
    // Interval returns doc id ranges matching a time predicate.
    Interval(earliest, latest int64) (DocSet, error)
    // Events decodes N raw events by doc id (may span blocks). Ascending or not.
    Events(ctx context.Context, ids []uint32) ([]Event, error)
    Column(field string) (ColumnReader, error)   // decode one segment at a time
    Stats(field string) (FieldStats, error)
    Tombstones() (RoaringBitmap, error)
    Close() error
}
```

Guarantees the reader must uphold: `Events` returns events in ascending doc-id order
regardless of input order; a corrupt block returns `ErrBlockCorrupt` with the doc-id range
so the search head can degrade gracefully (partial results with a warning) rather than fail
the whole query.

---

## 12. Versioning and compatibility

| Change | Action |
|---|---|
| add a manifest field | bump `format.minor`; readers ignore unknown keys |
| add a column encoding id | bump `format.minor`; readers that don't know it must fall back to `_raw` scan |
| change postings encoding | bump `format.major`; requires reindex or dual-reader |
| change term normalization | **requires a new index** — recorded as `textnorm_version` in the manifest and compared at query time; mismatch forces a `_raw`-scan plan with a user-visible warning |

`textnorm_version` mismatch is the subtle one and is why it is in the manifest: a query
planned with normalization v2 must not trust a v1 index's postings.
