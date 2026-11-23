// Package reader implements the Bucket interface from §11: postings, bloom,
// time pruning, event decode and column access, with corrupt-block degradation.
//
// Degradation is the contract that makes a SIEM trustworthy at scale: a damaged
// block returns ErrBlockCorrupt carrying the doc-id range it covered, so the
// search head can return partial results with a warning instead of failing the
// whole query or, far worse, silently returning wrong results.
package reader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/sable-oss/sable/internal/bucket/format/bloom"
	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/format/postings"
	"github.com/sable-oss/sable/internal/bucket/format/timeidx"
)

// ErrBlockCorrupt marks a journal block that failed its checksum or could not be
// decoded. It always carries the doc-id range of the block.
var ErrBlockCorrupt = errors.New("reader: block corrupt")

// BlockCorruptError is returned when one block cannot be trusted. Callers should
// treat the affected doc range as missing and continue.
type BlockCorruptError struct {
	// BlockIndex is the ordinal of the block in the journal.
	BlockIndex int
	// FirstDoc and LastDoc bound the docs the block held. When the block is too
	// damaged to read its directory, both are the block's lower bound and the
	// caller must widen its uncertainty.
	FirstDoc uint32
	LastDoc  uint32
	// Known reports whether the doc range was recovered. A false value means
	// the caller cannot bound the damage precisely.
	Known bool
	Err   error
}

func (e *BlockCorruptError) Error() string {
	if e.Known {
		return fmt.Sprintf("reader: block %d corrupt (docs %d..%d): %v", e.BlockIndex, e.FirstDoc, e.LastDoc, e.Err)
	}
	return fmt.Sprintf("reader: block %d corrupt (doc range unknown): %v", e.BlockIndex, e.Err)
}

func (e *BlockCorruptError) Unwrap() error { return ErrBlockCorrupt }

// Event is one decoded event, with metadata resolved from the block dictionary.
type Event struct {
	DocID       uint32
	TsMs        int64
	IndexTimeMs int64
	Flags       uint8
	Host        string
	Source      string
	Sourcetype  string
	Raw         []byte
}

// Bucket is an opened, sealed bucket directory.
type Bucket struct {
	dir string
	m   *manifest.Manifest

	dict     *postings.Dictionary
	post     *postings.Postings
	bloom    *bloom.Reader
	timeIdx  *timeidx.Index
	crcTable journal.CRCTable

	// blocks is the parsed journal directory, built once on open.
	blocks []blockRef

	mu  sync.Mutex
	jf  *os.File
	dec *zstd.Decoder
	// decMu serializes DecodeAll: klauspost's Decoder is not safe for
	// concurrent use, and a query server decodes from several goroutines. A
	// pool of decoders would scale better, but this is the correctness floor
	// and the block cache already removes most of the contention.
	decMu  sync.Mutex
	closed bool
	// cache keeps the most recently decoded block; a query that scans a doc
	// range touches blocks in order, so one slot catches nearly every repeat.
	cache *blockCache
}

// blockRef is one journal block's location and doc range.
type blockRef struct {
	index   int
	offset  int64 // offset of the 8-byte prefix
	compLen uint32
	// first and last are the doc ids in the block. A corrupt block whose
	// payload could not be read has last patched from the following block, so
	// the range is a bound rather than an exact list.
	first   uint32
	last    uint32
	corrupt bool
}

// Open opens a sealed bucket. It verifies the manifest content hash and the
// CRC-table relation but does not re-hash every file: a full verify is the
// catalog's job at startup, not the reader's per query.
func Open(dir string) (*Bucket, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("reader: open manifest: %w", err)
	}
	m, err := manifest.Unmarshal(raw)
	if err != nil {
		return nil, err
	}
	if err := m.Verify(); err != nil {
		return nil, err
	}

	read := func(name string) ([]byte, error) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("reader: read %s: %w", name, err)
		}
		return b, nil
	}

	dictRaw, err := read("terms.dict")
	if err != nil {
		return nil, err
	}
	dict, err := postings.OpenDictionary(dictRaw)
	if err != nil {
		return nil, err
	}
	postRaw, err := read("terms.post")
	if err != nil {
		return nil, err
	}
	post, err := postings.OpenPostings(postRaw)
	if err != nil {
		return nil, err
	}
	bloomRaw, err := read("bloom.bin")
	if err != nil {
		return nil, err
	}
	bl, err := bloom.Parse(bloomRaw)
	if err != nil {
		return nil, err
	}
	timeRaw, err := read("time.idx")
	if err != nil {
		return nil, err
	}
	ti, err := timeidx.Parse(timeRaw)
	if err != nil {
		return nil, err
	}
	crcRaw, err := read("journal.jrnl.crc")
	if err != nil {
		return nil, err
	}
	crcs, err := journal.ParseCRCTable(crcRaw)
	if err != nil {
		return nil, err
	}

	jf, err := os.Open(filepath.Join(dir, "journal.jrnl"))
	if err != nil {
		return nil, fmt.Errorf("reader: open journal: %w", err)
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		jf.Close()
		return nil, err
	}

	b := &Bucket{
		dir:      dir,
		m:        m,
		dict:     dict,
		post:     post,
		bloom:    bl,
		timeIdx:  ti,
		crcTable: crcs,
		jf:       jf,
		dec:      dec,
		cache:    newBlockCache(2),
	}
	if err := b.buildDirectory(); err != nil {
		b.Close()
		return nil, err
	}
	return b, nil
}

// Manifest returns the bucket's manifest.
func (b *Bucket) Manifest() manifest.Manifest { return *b.m }

// ManifestPtr returns the live manifest for callers that need the file list.
func (b *Bucket) ManifestPtr() *manifest.Manifest { return b.m }

// buildDirectory walks the block prefixes and records each block's doc range.
//
// The doc range comes from the decoded payload directory, so a corrupt block
// still has a trustworthy range as long as its payload decodes. When it does
// not, the range is inferred from the neighbouring blocks and marked unknown:
// claiming a narrow range for a block that might hold anything would let a
// query silently omit documents.
func (b *Bucket) buildDirectory() error {
	off := int64(journal.HeaderSize)
	// nextDoc is the lowest doc id that no recorded block has yet claimed.
	// Tracking it as a cursor rather than deriving ranges from neighbours keeps
	// the first block starting at doc 0 and every subsequent block starting
	// exactly where the previous one ended, which is the invariant blockFor's
	// binary search depends on.
	nextDoc := uint32(0)
	idx := 0
	for off < b.journalSize() {
		var pfx [journal.BlockPrefixSize]byte
		if _, err := b.jf.ReadAt(pfx[:], off); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return err
		}
		p, err := journal.ParseBlockPrefix(pfx[:])
		if err != nil {
			// A bad prefix means the file no longer matches its manifest,
			// which Open's hash check will have caught. Stop rather than guess
			// where the next block begins; the trailing-bytes rule below turns
			// the rest of the file into a corrupt range.
			break
		}
		if p.CompressedLen == 0 {
			break
		}
		ref := blockRef{index: idx, offset: off, compLen: p.CompressedLen}

		first, last, ok := b.blockDocRange(off, p, idx)
		if ok && last >= nextDoc && first <= last {
			ref.first, ref.last = first, last
			nextDoc = last + 1
		} else {
			// The payload could not be decoded, so its doc ids are unknown.
			// This block is assigned the bottom of the remaining id space and
			// the following block takes over from there; that keeps the block
			// list ordered and covering while being honest that the exact ids
			// inside this block are unavailable.
			ref.corrupt = true
			ref.first = nextDoc
			ref.last = nextDoc
			nextDoc++
		}
		b.blocks = append(b.blocks, ref)
		off += journal.PaddedLen(p.CompressedLen)
		idx++
	}

	// Trailing bytes that could not be framed — a damaged prefix, most often.
	// The docs they hold still exist according to the manifest, so they are
	// recorded as one corrupt block covering the rest of the id space.
	// Reporting them as "not covered by any block" would look like a query bug
	// rather than the corruption it actually is.
	if off < b.journalSize() && b.m.DocCount > 0 && nextDoc <= b.m.EventIDRange.Last {
		b.blocks = append(b.blocks, blockRef{
			index:   idx,
			offset:  off,
			first:   nextDoc,
			last:    b.m.EventIDRange.Last,
			corrupt: true,
		})
		nextDoc = b.m.EventIDRange.Last + 1
	}

	// Widen a corrupt block's range up to the next block's first doc. Its own
	// payload is unreadable, so any doc id between the two could be inside it;
	// claiming a single-doc range would let a query skip documents silently.
	for i := 0; i+1 < len(b.blocks); i++ {
		if !b.blocks[i].corrupt {
			continue
		}
		if next := b.blocks[i+1].first; next > b.blocks[i].first {
			b.blocks[i].last = next - 1
		}
	}

	// A sealed bucket's manifest is authoritative about how many docs exist. If
	// the last block stops short, the missing tail is one corrupt range rather
	// than absent from the index.
	if b.m.DocCount > 0 && len(b.blocks) > 0 {
		lastEnd := b.blocks[len(b.blocks)-1].last
		if lastEnd < b.m.EventIDRange.Last {
			b.blocks = append(b.blocks, blockRef{
				index:   len(b.blocks),
				offset:  b.journalSize(),
				first:   lastEnd + 1,
				last:    b.m.EventIDRange.Last,
				corrupt: true,
			})
		}
	}
	return nil
}

func (b *Bucket) journalSize() int64 {
	for _, f := range b.m.Files {
		if f.Name == "journal.jrnl" {
			return f.Bytes
		}
	}
	return 0
}

// blockDocRange reads one block far enough to learn its doc range.
func (b *Bucket) blockDocRange(off int64, p journal.BlockPrefix, idx int) (uint32, uint32, bool) {
	if idx >= len(b.crcTable) {
		return 0, 0, false
	}
	compressed := make([]byte, p.CompressedLen)
	if _, err := b.jf.ReadAt(compressed, off+journal.BlockPrefixSize); err != nil {
		return 0, 0, false
	}
	if err := journal.ValidateBlock(b.crcTable[idx], compressed); err != nil {
		return 0, 0, false
	}
	b.decMu.Lock()
	payload, err := b.dec.DecodeAll(compressed, nil)
	b.decMu.Unlock()
	if err != nil {
		return 0, 0, false
	}
	entries, _, err := journal.DecodeBlock(payload)
	if err != nil || len(entries) == 0 {
		// A zero-event block should never exist; treat it as corrupt rather
		// than as a block with no docs, because the latter would be skipped
		// silently.
		return 0, 0, false
	}
	return entries[0].DocID, entries[len(entries)-1].DocID, true
}

// Close releases the journal handle. It is idempotent.
func (b *Bucket) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	if b.dec != nil {
		b.dec.Close()
	}
	if b.jf != nil {
		return b.jf.Close()
	}
	return nil
}

// TermPostings returns the doc ids for a normalized term key, ascending.
func (b *Bucket) TermPostings(ctx context.Context, term []byte) ([]uint32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t, ok, err := b.dict.Lookup(term)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return b.post.List(t)
}

// BloomMayContain answers whether term may appear in the block owning docID.
// False is definitive.
func (b *Bucket) BloomMayContain(term []byte, docID uint32) bool {
	return b.bloom.MayContain(term, docID)
}

// Interval returns the doc ranges that may contain events in [earliest, latest].
func (b *Bucket) Interval(earliest, latest int64) []timeidx.Range {
	return b.timeIdx.Candidates(earliest, latest)
}

// Events decodes the given doc ids, ascending, and reports any corrupt block
// it had to skip.
//
// A corrupt block does not abort the call: the events from the other blocks are
// returned with the error, so a caller can produce partial results. That is the
// documented degradation (§11) and the reason ErrBlockCorrupt carries a range.
func (b *Bucket) Events(ctx context.Context, ids []uint32) ([]Event, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	sorted := make([]uint32, len(ids))
	copy(sorted, ids)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	out := make([]Event, 0, len(sorted))
	var corrupt []error

	for i := 0; i < len(sorted); i++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		id := sorted[i]
		if n := len(out); n > 0 && out[n-1].DocID == id {
			continue // duplicate request for the same doc
		}

		blk, err := b.blockFor(id)
		if err != nil {
			var ce *BlockCorruptError
			if errors.As(err, &ce) {
				corrupt = append(corrupt, ce)
				// Skip every requested id inside the damaged block in one
				// step; retrying them would decode the same bad bytes once per
				// doc and, worse, report the same block repeatedly.
				for i+1 < len(sorted) && sorted[i+1] <= ce.LastDoc {
					i++
				}
				continue
			}
			return out, err
		}

		events, err := b.decodeBlock(blk)
		if err != nil {
			var ce *BlockCorruptError
			if errors.As(err, &ce) {
				corrupt = append(corrupt, ce)
				for i+1 < len(sorted) && sorted[i+1] <= ce.LastDoc {
					i++
				}
				continue
			}
			return out, err
		}

		for _, e := range events {
			if e.DocID == id {
				out = append(out, e)
				break
			}
		}
	}
	if len(corrupt) > 0 {
		return out, errors.Join(corrupt...)
	}
	return out, nil
}

// blockFor finds the block whose doc range contains id.
//
// The search is over `last` only and ignores the corrupt flag, because
// corruption is not monotonic in doc order: excluding corrupt blocks from the
// predicate would break the binary search and could return a neighbouring
// block. The corrupt case is handled after the candidate is found.
func (b *Bucket) blockFor(id uint32) (blockRef, error) {
	i := sort.Search(len(b.blocks), func(i int) bool { return b.blocks[i].last >= id })
	if i < len(b.blocks) && b.blocks[i].first <= id {
		if b.blocks[i].corrupt {
			return b.blocks[i], &BlockCorruptError{
				BlockIndex: b.blocks[i].index,
				FirstDoc:   b.blocks[i].first,
				LastDoc:    b.blocks[i].last,
				Known:      b.blocks[i].last >= b.blocks[i].first,
				Err:        errors.New("block failed validation at open"),
			}
		}
		return b.blocks[i], nil
	}
	return blockRef{}, fmt.Errorf("reader: doc %d is not covered by any block", id)
}

func (b *Bucket) decodeBlock(ref blockRef) ([]Event, error) {
	if ref.index < 0 || ref.index >= len(b.crcTable) {
		return nil, &BlockCorruptError{
			BlockIndex: ref.index,
			FirstDoc:   ref.first,
			LastDoc:    ref.last,
			Known:      ref.last >= ref.first,
			Err:        errors.New("no checksum recorded for block"),
		}
	}
	if ev, ok := b.cache.get(ref.index); ok {
		return ev, nil
	}

	compressed := make([]byte, ref.compLen)
	if _, err := b.jf.ReadAt(compressed, ref.offset+journal.BlockPrefixSize); err != nil {
		return nil, &BlockCorruptError{
			BlockIndex: ref.index, FirstDoc: ref.first, LastDoc: ref.last,
			Known: true, Err: err,
		}
	}
	if err := journal.ValidateBlock(b.crcTable[ref.index], compressed); err != nil {
		return nil, &BlockCorruptError{
			BlockIndex: ref.index, FirstDoc: ref.first, LastDoc: ref.last,
			Known: true, Err: errors.New("crc mismatch"),
		}
	}
	b.decMu.Lock()
	payload, err := b.dec.DecodeAll(compressed, nil)
	b.decMu.Unlock()
	if err != nil {
		return nil, &BlockCorruptError{
			BlockIndex: ref.index, FirstDoc: ref.first, LastDoc: ref.last,
			Known: true, Err: err,
		}
	}
	entries, dict, err := journal.DecodeBlock(payload)
	if err != nil {
		return nil, &BlockCorruptError{
			BlockIndex: ref.index, FirstDoc: ref.first, LastDoc: ref.last,
			Known: true, Err: err,
		}
	}

	// Resolve string refs once per block, not per lookup: the dictionary is
	// per-block, so it is not available to a caller iterating raw entries.
	events := make([]Event, len(entries))
	for i, e := range entries {
		events[i] = Event{
			DocID:       e.DocID,
			TsMs:        e.TsMs,
			IndexTimeMs: e.IndexTimeMs,
			Flags:       e.Flags,
			Host:        dict.Lookup(e.Host),
			Source:      dict.Lookup(e.Source),
			Sourcetype:  dict.Lookup(e.Sourcetype),
			Raw:         e.Raw,
		}
	}
	b.cache.put(ref.index, events)
	return events, nil
}

// — block cache -----------------------------------------------------------

// blockCache is a tiny two-slot FIFO. A doc-range scan touches blocks in order,
// so keeping the current and previous block covers sequential reads and the
// occasional re-read when two predicates interleave.
type blockCache struct {
	mu    sync.Mutex
	keys  []int
	vals  [][]Event
	limit int
}

func newBlockCache(limit int) *blockCache {
	return &blockCache{limit: limit}
}

func (c *blockCache) get(k int) ([]Event, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, key := range c.keys {
		if key == k {
			return c.vals[i], true
		}
	}
	return nil, false
}

func (c *blockCache) put(k int, v []Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.keys = append(c.keys, k)
	c.vals = append(c.vals, v)
	if len(c.keys) > c.limit {
		c.keys = c.keys[1:]
		c.vals = c.vals[1:]
	}
}

// — stats -----------------------------------------------------------------

// Stats returns the parsed stats.json, or an empty map when the file is absent.
// stats.json is not required for correctness, so a missing or unparsable file
// must not fail the open.
func (b *Bucket) Stats() (map[string]any, error) {
	raw, err := os.ReadFile(filepath.Join(b.dir, "stats.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]any{}, nil
		}
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{}, nil
	}
	return out, nil
}

// TimeIndex returns the parsed time index for callers that need entry-level
// detail.
func (b *Bucket) TimeIndex() *timeidx.Index { return b.timeIdx }
