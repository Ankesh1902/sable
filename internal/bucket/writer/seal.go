package writer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/sable-oss/sable/internal/bucket/format/bloom"
	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/format/postings"
	"github.com/sable-oss/sable/internal/bucket/format/timeidx"
	"github.com/sable-oss/sable/internal/textnorm"
)

// SealOptions carries the metadata that only the caller can supply.
type SealOptions struct {
	// Now is the seal timestamp. Zero means time.Now.
	Now time.Time
	// TextnormVersion is recorded in the manifest so a planner can tell
	// whether this bucket's postings may be trusted.
	TextnormVersion int
	// Tokenizer used to index _raw. Defaults to textnorm.Standard.
	Tokenizer *textnorm.Tokenizer
	// BloomParams overrides the default filter geometry; zero means default.
	BloomParams bloom.Params
	// Sync controls fsync of every file and directory. Must be true in
	// production.
	Sync bool
}

// SealResult reports what the seal produced.
type SealResult struct {
	Manifest     *manifest.Manifest
	ManifestPath string
	// Blocks is the number of journal blocks, which is also the length of the
	// CRC table.
	Blocks int64
	// HighCardinalityTerms counts indexed keys whose doc_freq exceeds the
	// §4.5 planner cutoff. They stay searchable; the planner prefers a scan.
	HighCardinalityTerms uint64
}

// Seal turns a closed HOT bucket into a sealed, self-describing bucket.
//
// The sequence is the one in §9, restricted to what this writer owns:
//
//  1. refuse if any appends are still pending (the caller must drain first)
//  2. reopen the journal read-only and rebuild every derived file
//  3. write each file as name.tmp, fsync, then rename
//  4. write manifest.json last, atomically
//
// A crash before step 4 leaves .tmp files and no manifest, which the gc job
// removes; a crash after step 4 leaves a complete bucket. There is no window in
// which a manifest references a file that is not fully written.
func (h *Hot) Seal(opts SealOptions) (*SealResult, error) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, ErrClosed
	}
	if len(h.pending) > 0 {
		h.mu.Unlock()
		return nil, errors.New("writer: Seal called with pending appends; drain first")
	}
	h.sealing = true
	h.cond.Broadcast()
	pendingErr := h.err
	h.mu.Unlock()

	// Stop the flusher before touching files. Closing here also releases the
	// file handles; Seal reads the journal back through a fresh descriptor so
	// the bytes it derives from are exactly the bytes on disk.
	if err := h.Close(); err != nil && pendingErr == nil {
		return nil, err
	}
	if pendingErr != nil {
		return nil, fmt.Errorf("writer: seal after write failure: %w", pendingErr)
	}

	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	if opts.TextnormVersion == 0 {
		opts.TextnormVersion = textnorm.Version
	}
	tok := textnorm.Standard
	if opts.Tokenizer != nil {
		tok = *opts.Tokenizer
	}

	dir := h.opts.Dir
	built, err := buildIndexes(filepath.Join(dir, "journal.jrnl"), filepath.Join(dir, "journal.jrnl.crc"), tok)
	if err != nil {
		return nil, err
	}

	// Derived files, written in dependency order. stats.json and time.idx
	// derive from the journal, not from each other, so their order is free.
	writes := []struct {
		name string
		data []byte
	}{
		{"terms.dict", built.dictRaw},
		{"terms.post", built.postRaw},
		{"bloom.bin", built.bloomRaw},
		{"time.idx", built.timeRaw},
		{"stats.json", built.statsRaw},
	}
	for _, w := range writes {
		if err := writeFileAtomic(dir, w.name, w.data, opts.Sync); err != nil {
			return nil, err
		}
	}

	m := &manifest.Manifest{
		BucketID:      h.opts.BucketID,
		TenantID:      h.opts.Tenant,
		Index:         h.opts.Index,
		State:         manifest.StateWarm,
		CreatedAt:     built.createdAt.UTC().Format("2006-01-02T15:04:05.000Z"),
		SealedAt:      opts.Now.UTC().Format("2006-01-02T15:04:05.000Z"),
		TimeRange:     manifest.TimeRange{MinMs: built.minMs, MaxMs: built.maxMs},
		DocCount:      built.docCount,
		RawBytes:      built.rawBytes,
		Codec:         manifest.Codec{Name: "zstd", Level: h.opts.Level},
		Sourcetypes:   built.sourcetypes,
		Hosts:         built.hosts,
		Sources:       built.sources,
		IndexedFields: []string{"host", "source", "sourcetype"},
		EventIDRange:  manifest.DocIDRange{First: 0, Last: built.docCount - 1},
		DocIDEncoding: "blocked_u32",
		Bloom: manifest.BloomParams{
			K:          built.bloomParams.K,
			BlockDocs:  built.bloomParams.BlockDocs,
			NumBlocks:  built.bloomBlocks,
			Hash:       bloom.HashName,
			BitsPerKey: built.bloomParams.BitsPerKey,
		},
		Lineage:     &manifest.Lineage{Op: manifest.OpIngest},
		TextnormVer: opts.TextnormVersion,
	}
	if built.docCount == 0 {
		m.EventIDRange = manifest.DocIDRange{}
		m.TimeRange = manifest.TimeRange{}
	}

	// File list with per-file SHA-256. journal.jrnl and its CRC table are
	// measured from disk because the writer streamed them; the derived files
	// were just written from known buffers, but they are hashed the same way so
	// there is one code path and no chance of a stale hash.
	for _, name := range []string{
		"journal.jrnl", "journal.jrnl.crc", "terms.dict", "terms.post",
		"bloom.bin", "time.idx", "stats.json",
	} {
		f, err := hashFile(dir, name)
		if err != nil {
			return nil, err
		}
		if name == "journal.jrnl" {
			f.Blocks = built.blocks
		}
		m.Files = append(m.Files, f)
	}
	m.StoredBytes = totalBytes(m.Files)

	if err := m.Seal(); err != nil {
		return nil, err
	}
	raw, err := m.Marshal()
	if err != nil {
		return nil, err
	}

	// The manifest is the commit point: written last, atomically.
	if err := writeFileAtomic(dir, "manifest.json", raw, opts.Sync); err != nil {
		return nil, err
	}
	if opts.Sync {
		if err := syncDir(dir); err != nil {
			return nil, err
		}
	}

	return &SealResult{
		Manifest:             m,
		ManifestPath:         filepath.Join(dir, "manifest.json"),
		Blocks:               built.blocks,
		HighCardinalityTerms: built.highCardTerms,
	}, nil
}

type builtFiles struct {
	dictRaw       []byte
	postRaw       []byte
	bloomRaw      []byte
	timeRaw       []byte
	statsRaw      []byte
	blocks        int64
	docCount      uint32
	rawBytes      int64
	minMs         int64
	maxMs         int64
	createdAt     time.Time
	hosts         []string
	sources       []string
	sourcetypes   []string
	highCardTerms uint64

	bloomParams bloom.Params
	bloomBlocks uint64
}

// buildIndexes streams the journal once and constructs every derived file.
//
// One pass matters: a second read of a multi-gigabyte journal doubles seal time,
// and seal time is the window in which the bucket accepts no appends.
func buildIndexes(journalPath, crcPath string, tok textnorm.Tokenizer) (*builtFiles, error) {
	jf, err := os.Open(journalPath)
	if err != nil {
		return nil, fmt.Errorf("writer: open journal for seal: %w", err)
	}
	defer jf.Close()

	crcRaw, err := os.ReadFile(crcPath)
	if err != nil {
		return nil, fmt.Errorf("writer: read crc table: %w", err)
	}
	table, err := journal.ParseCRCTable(crcRaw)
	if err != nil {
		return nil, err
	}

	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer dec.Close()

	tb := postings.NewBuilder()
	var (
		docs     []timeidx.Document
		hosts    = map[string]struct{}{}
		sources  = map[string]struct{}{}
		types    = map[string]struct{}{}
		bloomF   = bloom.New(bloom.DefaultParams())
		rawBytes int64
		minMs    int64
		maxMs    int64
		docCount uint32
		blocks   int64
	)

	// Seek past the header and walk blocks exactly as recovery does.
	if _, err := jf.Seek(journal.HeaderSize, io.SeekStart); err != nil {
		return nil, err
	}
	blockIdx := 0
	for {
		var pfx [journal.BlockPrefixSize]byte
		if _, err := io.ReadFull(jf, pfx[:]); err != nil {
			break
		}
		p, err := journal.ParseBlockPrefix(pfx[:])
		if err != nil {
			return nil, err
		}
		if p.CompressedLen == 0 {
			break
		}
		if blockIdx >= len(table) {
			return nil, fmt.Errorf("writer: journal has more blocks than the crc table records")
		}
		compressed := make([]byte, p.CompressedLen)
		if _, err := io.ReadFull(jf, compressed); err != nil {
			return nil, fmt.Errorf("writer: short block during seal: %w", err)
		}
		if err := journal.ValidateBlock(table[blockIdx], compressed); err != nil {
			return nil, fmt.Errorf("writer: seal found corrupt block %d: %w", blockIdx, err)
		}
		payload, err := dec.DecodeAll(compressed, nil)
		if err != nil {
			return nil, fmt.Errorf("writer: decompress block %d: %w", blockIdx, err)
		}
		entries, dict, err := journal.DecodeBlock(payload)
		if err != nil {
			return nil, fmt.Errorf("writer: decode block %d: %w", blockIdx, err)
		}

		for _, e := range entries {
			docCount++
			rawBytes += int64(len(e.Raw))

			if e.TsMs != 0 {
				docs = append(docs, timeidx.Document{TsMs: e.TsMs, DocID: e.DocID})
				if minMs == 0 && maxMs == 0 {
					minMs, maxMs = e.TsMs, e.TsMs
				}
				if e.TsMs < minMs {
					minMs = e.TsMs
				}
				if e.TsMs > maxMs {
					maxMs = e.TsMs
				}
			}

			host := dict.Lookup(e.Host)
			source := dict.Lookup(e.Source)
			sourcetype := dict.Lookup(e.Sourcetype)
			if host != "" {
				hosts[host] = struct{}{}
				tb.Set([]byte(textnorm.TermKey("host", host)), e.DocID)
			}
			if source != "" {
				sources[source] = struct{}{}
				tb.Set([]byte(textnorm.TermKey("source", source)), e.DocID)
			}
			if sourcetype != "" {
				types[sourcetype] = struct{}{}
				tb.Set([]byte(textnorm.TermKey("sourcetype", sourcetype)), e.DocID)
			}

			tokens, _ := tok.Tokenize(string(e.Raw))
			seen := make(map[string]struct{}, len(tokens))
			for _, t := range tokens {
				key := textnorm.RawTermKey(t)
				if _, dup := seen[key]; dup {
					// One doc contributes at most one posting per term, which
					// keeps doc_freq a document frequency rather than a term
					// count.
					continue
				}
				seen[key] = struct{}{}
				tb.Set([]byte(key), e.DocID)
				bloomF.Add([]byte(key), e.DocID)
			}
			for _, key := range []string{
				textnorm.TermKey("host", host),
				textnorm.TermKey("source", source),
				textnorm.TermKey("sourcetype", sourcetype),
			} {
				bloomF.Add([]byte(key), e.DocID)
			}
		}

		skip := journal.PaddedLen(p.CompressedLen) - journal.BlockPrefixSize - int64(len(compressed))
		if skip > 0 {
			var pad [8]byte
			if _, err := io.ReadFull(jf, pad[:skip]); err != nil {
				break
			}
		}
		blocks++
		blockIdx++
	}

	if int64(len(table)) != blocks {
		// A mismatch means the CRC table describes blocks that are not there,
		// or vice versa. Either way the bucket cannot be trusted to describe
		// itself, and the manifest's integrity rule 4 would encode the lie.
		return nil, fmt.Errorf("writer: crc table has %d entries for %d blocks", len(table), blocks)
	}

	dict, postRaw, err := tb.Seal(docCount)
	if err != nil {
		return nil, err
	}
	dictRaw, err := dict.Bytes()
	if err != nil {
		return nil, err
	}

	// Time index granularity: one minute for a normal bucket, fifteen for a
	// bucket spanning more than a day (§7).
	granularity := uint16(1)
	if maxMs-minMs > 24*3600*1000 {
		granularity = 15
	}
	ti, err := timeidx.Build(docs, granularity)
	if err != nil {
		return nil, err
	}
	timeRaw, err := ti.Marshal()
	if err != nil {
		return nil, err
	}

	bloomRaw, err := bloomF.Marshal()
	if err != nil {
		return nil, err
	}

	stats := buildStats(docCount, rawBytes, minMs, maxMs, blocks, dict)
	statsRaw, err := json.MarshalIndent(stats, "", "  ")
	if err != nil {
		return nil, err
	}
	statsRaw = append(statsRaw, '\n')

	st, err := os.Stat(journalPath)
	if err != nil {
		return nil, err
	}
	created := st.ModTime()

	return &builtFiles{
		dictRaw:       dictRaw,
		postRaw:       postRaw,
		bloomRaw:      bloomRaw,
		timeRaw:       timeRaw,
		statsRaw:      statsRaw,
		blocks:        blocks,
		docCount:      docCount,
		rawBytes:      rawBytes,
		minMs:         minMs,
		maxMs:         maxMs,
		createdAt:     created,
		hosts:         sortedKeys(hosts),
		sources:       sortedKeys(sources),
		sourcetypes:   sortedKeys(types),
		highCardTerms: dict.HighCardinalityKeys(),
		bloomParams:   bloom.DefaultParams(),
		bloomBlocks:   uint64(bloomF.NumBlocks()),
	}, nil
}

// statsDoc is the subset of stats.json this phase writes. The full schema also
// carries per-field HLL sketches and t-digests; those are added when the column
// store lands, and the reader must tolerate their absence.
type statsDoc struct {
	Fields map[string]any `json:"fields"`
	Time   map[string]any `json:"time"`
	Index  map[string]any `json:"index"`
}

func buildStats(docCount uint32, rawBytes, minMs, maxMs, blocks int64, dict *postings.Dictionary) statsDoc {
	return statsDoc{
		Fields: map[string]any{
			"_raw": map[string]any{"type": "string", "count": docCount},
		},
		Time: map[string]any{
			"min_ms": minMs,
			"max_ms": maxMs,
		},
		Index: map[string]any{
			"terms":                  dict.TermCount(),
			"high_cardinality_terms": dict.HighCardinalityKeys(),
			"journal_blocks":         blocks,
			"raw_bytes":              rawBytes,
		},
	}
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// writeFileAtomic writes data to name.tmp, fsyncs, then renames over name.
//
// The rename is what makes the write atomic: a reader either sees the old file
// or the complete new one, never a half-written prefix. Writing directly to the
// final name would leave a truncated file visible after a crash at exactly the
// moment the manifest was also written.
func writeFileAtomic(dir, name string, data []byte, sync bool) error {
	tmp := filepath.Join(dir, name+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("writer: create %s: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("writer: write %s: %w", tmp, err)
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			os.Remove(tmp)
			return fmt.Errorf("writer: sync %s: %w", tmp, err)
		}
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("writer: rename %s: %w", name, err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	// A directory fsync failure means the rename is not durable. Returning it
	// is the only honest option; a caller that ignored it would report a
	// sealed bucket that is not.
	return d.Sync()
}

// hashFile returns the manifest entry for a file: its size and SHA-256.
func hashFile(dir, name string) (manifest.File, error) {
	p := filepath.Join(dir, name)
	f, err := os.Open(p)
	if err != nil {
		return manifest.File{}, fmt.Errorf("writer: hash %s: %w", name, err)
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return manifest.File{}, err
	}
	return manifest.File{
		Name:   name,
		Bytes:  n,
		SHA256: hex.EncodeToString(h.Sum(nil)),
	}, nil
}

func totalBytes(files []manifest.File) int64 {
	var n int64
	for _, f := range files {
		n += f.Bytes
	}
	return n
}

// VerifySealed re-checks a sealed bucket: the manifest hash, every file hash,
// and the CRC-table relation. The catalog calls it before registering a bucket
// found on disk at startup.
func VerifySealed(dir string) (*manifest.Manifest, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, err
	}
	m, err := manifest.Unmarshal(raw)
	if err != nil {
		return nil, err
	}
	if err := m.Verify(); err != nil {
		return nil, err
	}
	for _, f := range m.Files {
		got, err := hashFile(dir, f.Name)
		if err != nil {
			return nil, err
		}
		if got.Bytes != f.Bytes {
			return nil, fmt.Errorf("writer: %s is %d bytes, manifest says %d", f.Name, got.Bytes, f.Bytes)
		}
		if !strings.EqualFold(got.SHA256, f.SHA256) {
			return nil, fmt.Errorf("writer: %s sha256 mismatch", f.Name)
		}
	}
	return m, nil
}
