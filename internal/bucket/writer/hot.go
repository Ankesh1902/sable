// Package writer implements the HOT bucket writer: append-only journal writes
// with group commit, torn-write recovery, and the seal sequence.
//
// The durability contract is the important part. An Append returns only after
// the events it queued are fsynced, and many concurrent callers share one fsync
// (group commit), which is what keeps acknowledgements fast without weakening
// the promise that an ack means "on disk".
package writer

import (
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/sable-oss/sable/internal/bucket/format/crc32c"
	"github.com/sable-oss/sable/internal/bucket/format/journal"
)

// ErrClosed means the bucket is sealed or closed and no longer accepts appends.
var ErrClosed = errors.New("writer: bucket closed")

// ErrTornWrite means recovery found a block that did not validate. Recover
// returns it alongside the valid prefix length; it is informational, not fatal.
var ErrTornWrite = errors.New("writer: torn write")

// Options configures a HOT writer.
type Options struct {
	// Dir is the bucket directory. It must exist and contain no journal, or
	// contain a journal this writer may append to.
	Dir string
	// BucketID is the full bucket id; its hash guards against appending to the
	// wrong bucket's file.
	BucketID string
	// Index and Tenant are recorded in the manifest at seal.
	Index  string
	Tenant string

	// BlockEvents caps events per journal block. Default 1000: small enough
	// that a corrupt block loses little, large enough to amortise the frame
	// header and dictionary.
	BlockEvents int
	// BlockBytes caps the uncompressed payload per block. Default 128 KiB per
	// the format spec.
	BlockBytes int
	// Level is the zstd compression level. Default 3.
	Level int
	// SyncEnabled controls fsync. It must be true in production; tests set it
	// false only to measure encode throughput.
	SyncEnabled bool
}

func (o *Options) setDefaults() {
	if o.BlockEvents <= 0 {
		o.BlockEvents = 1000
	}
	if o.BlockBytes <= 0 {
		o.BlockBytes = 128 << 10
	}
	if o.Level == 0 {
		o.Level = 3
	}
}

// Hot is an open, appendable bucket.
//
// It is safe for concurrent use. Append blocks until its events are durable;
// the flusher goroutine batches whatever is pending into one write and one
// fsync, so throughput scales with concurrency rather than with fsync latency.
type Hot struct {
	opts Options

	jf  *os.File // journal.jrnl
	cf  *os.File // journal.jrnl.crc
	enc *zstd.Encoder

	mu   sync.Mutex
	cond *sync.Cond

	pending    []journal.RawEvent // encoded but not yet written
	nextDoc    uint32
	durableDoc uint32 // docs [0, durableDoc) are on disk

	crcs        journal.CRCTable
	numBlocks   int64
	journalSize int64
	numEvents   int64
	minMs       int64
	maxMs       int64
	rawBytes    int64

	closed  bool
	sealing bool
	err     error
	done    chan struct{}
}

// Open creates or reopens a HOT bucket writer.
func Open(opts Options) (*Hot, error) {
	opts.setDefaults()
	if opts.Dir == "" {
		return nil, errors.New("writer: Dir is required")
	}
	if opts.BucketID == "" {
		return nil, errors.New("writer: BucketID is required")
	}

	// A sealed bucket is immutable (§1: "No file inside a sealed bucket is ever
	// modified in place"). Opening one for append would let a second Seal
	// rewrite files that a catalog has already registered and whose hashes are
	// recorded, so it is refused here rather than caught later.
	if _, err := os.Stat(filepath.Join(opts.Dir, "manifest.json")); err == nil {
		return nil, fmt.Errorf("%w: %s already contains a sealed manifest", ErrClosed, opts.Dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("writer: stat manifest: %w", err)
	}

	jpath := filepath.Join(opts.Dir, "journal.jrnl")
	cpath := filepath.Join(opts.Dir, "journal.jrnl.crc")

	jf, existing, err := openJournal(jpath, opts)
	if err != nil {
		return nil, err
	}
	cf, err := os.OpenFile(cpath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		jf.Close()
		return nil, fmt.Errorf("writer: open crc: %w", err)
	}

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(opts.Level)))
	if err != nil {
		jf.Close()
		cf.Close()
		return nil, fmt.Errorf("writer: zstd: %w", err)
	}

	h := &Hot{
		opts: opts,
		jf:   jf,
		cf:   cf,
		enc:  enc,
		done: make(chan struct{}),
	}
	h.cond = sync.NewCond(&h.mu)

	if existing {
		if err := h.recoverLocked(); err != nil {
			h.Close()
			return nil, err
		}
	}
	go h.flushLoop()
	return h, nil
}

// openJournal creates a new journal with a header, or reopens an existing one
// and validates that it belongs to this bucket.
func openJournal(path string, opts Options) (*os.File, bool, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, false, fmt.Errorf("writer: open journal: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, false, err
	}
	if st.Size() == 0 {
		hdr := journal.Header{
			Magic:           journal.Magic,
			Version:         journal.Version,
			BucketIDHash:    bucketIDHash(opts.BucketID),
			BlockSizeTarget: uint32(opts.BlockBytes),
			Codec:           journal.CodecZstd,
		}.Marshal()
		if _, err := f.Write(hdr[:]); err != nil {
			f.Close()
			return nil, false, fmt.Errorf("writer: write header: %w", err)
		}
		if opts.SyncEnabled {
			if err := f.Sync(); err != nil {
				f.Close()
				return nil, false, err
			}
		}
		return f, false, nil
	}

	var hdr [journal.HeaderSize]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		f.Close()
		return nil, false, fmt.Errorf("writer: read journal header: %w", err)
	}
	parsed, err := journal.ParseHeader(hdr[:])
	if err != nil {
		f.Close()
		return nil, false, err
	}
	if parsed.BucketIDHash != bucketIDHash(opts.BucketID) {
		f.Close()
		// A mismatched hash means the file belongs to another bucket. Writing
		// into it would merge two buckets' doc ids into one address space.
		return nil, false, fmt.Errorf("writer: journal belongs to a different bucket (hash %#x)", parsed.BucketIDHash)
	}
	return f, true, nil
}

func bucketIDHash(id string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(id))
	return h.Sum64()
}

// Append assigns doc ids and blocks until the events are durable.
//
// The caller's slice is consumed; events are copied into the writer's pending
// buffer, so the caller may reuse it afterwards.
func (h *Hot) Append(events []journal.RawEvent) error {
	if len(events) == 0 {
		return nil
	}

	h.mu.Lock()
	if h.err != nil {
		err := h.err
		h.mu.Unlock()
		return err
	}
	if h.closed || h.sealing {
		h.mu.Unlock()
		return ErrClosed
	}
	for i := range events {
		events[i].DocID = h.nextDoc
		h.nextDoc++
	}
	h.pending = append(h.pending, events...)
	target := h.nextDoc
	h.cond.Broadcast()

	for h.durableDoc < target && h.err == nil && !h.sealing {
		h.cond.Wait()
	}
	err := h.err
	if err == nil && h.durableDoc < target {
		err = ErrClosed
	}
	h.mu.Unlock()
	return err
}

// flushLoop is the group-commit goroutine: one writer, one fsync per batch.
func (h *Hot) flushLoop() {
	defer close(h.done)
	for {
		h.mu.Lock()
		for len(h.pending) == 0 && !h.closed && h.err == nil {
			h.cond.Wait()
		}
		if len(h.pending) == 0 {
			// Closed or failed with nothing to write.
			h.mu.Unlock()
			return
		}
		batch := h.pending
		h.pending = nil
		h.mu.Unlock()

		err := h.writeBatch(batch)

		h.mu.Lock()
		if err != nil {
			h.err = err
		} else {
			h.durableDoc = batch[len(batch)-1].DocID + 1
		}
		h.cond.Broadcast()
		h.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// writeBatch encodes and writes events in blocks, fsyncing once at the end.
func (h *Hot) writeBatch(events []journal.RawEvent) error {
	// Split into blocks by event count and uncompressed size.
	var crcs journal.CRCTable
	var journalSize int64
	var blocks int64
	var rawBytes int64

	for start := 0; start < len(events); {
		end := start
		size := 0
		for end < len(events) && end-start < h.opts.BlockEvents {
			sz := 31 + len(events[end].Raw)
			if end > start && size+sz > h.opts.BlockBytes {
				break
			}
			size += sz
			end++
		}
		block := events[start:end]

		payload, _, err := journal.EncodeBlock(block)
		if err != nil {
			return fmt.Errorf("writer: encode block: %w", err)
		}
		if len(payload) > journal.MaxBlockUncompressed {
			return fmt.Errorf("writer: block payload %d exceeds limit; lower BlockBytes", len(payload))
		}
		compressed := h.enc.EncodeAll(payload, nil)
		if len(compressed) > journal.MaxBlockCompressed {
			return fmt.Errorf("writer: compressed block %d exceeds limit", len(compressed))
		}

		pfx := journal.BlockPrefix{
			CompressedLen:   uint32(len(compressed)),
			UncompressedLen: uint32(len(payload)),
		}.Marshal()

		if _, err := h.jf.Write(pfx[:]); err != nil {
			return fmt.Errorf("writer: write prefix: %w", err)
		}
		if _, err := h.jf.Write(compressed); err != nil {
			return fmt.Errorf("writer: write block: %w", err)
		}
		// 8-byte alignment padding (§3.2), not counted in compressed_len.
		if pad := journal.PaddedLen(uint32(len(compressed))) - (journal.BlockPrefixSize + int64(len(compressed))); pad > 0 {
			var zeros [8]byte
			if _, err := h.jf.Write(zeros[:pad]); err != nil {
				return fmt.Errorf("writer: write padding: %w", err)
			}
		}

		crcs = append(crcs, crc32c.Checksum(compressed))
		journalSize += journal.PaddedLen(uint32(len(compressed)))
		blocks++
		for _, e := range block {
			rawBytes += int64(len(e.Raw))
		}
		start = end
	}

	if _, err := h.cf.Write(crcs.Marshal()); err != nil {
		return fmt.Errorf("writer: write crc table: %w", err)
	}

	if h.opts.SyncEnabled {
		// Order matters: the journal must be durable before the CRC table
		// that vouches for it, otherwise a crash leaves checksums for blocks
		// that do not exist and recovery would truncate valid data.
		if err := h.jf.Sync(); err != nil {
			return fmt.Errorf("writer: sync journal: %w", err)
		}
		if err := h.cf.Sync(); err != nil {
			return fmt.Errorf("writer: sync crc: %w", err)
		}
	}

	h.mu.Lock()
	h.crcs = append(h.crcs, crcs...)
	h.numBlocks += blocks
	h.journalSize += journalSize
	h.numEvents += int64(len(events))
	h.rawBytes += rawBytes
	for _, e := range events {
		if e.TsMs == 0 {
			continue
		}
		if h.minMs == 0 && h.maxMs == 0 {
			h.minMs, h.maxMs = e.TsMs, e.TsMs
			continue
		}
		if e.TsMs < h.minMs {
			h.minMs = e.TsMs
		}
		if e.TsMs > h.maxMs {
			h.maxMs = e.TsMs
		}
	}
	h.mu.Unlock()
	return nil
}

// Close stops the flusher and closes the files. It seals nothing: a caller that
// wants a sealed bucket calls Seal.
func (h *Hot) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.cond.Broadcast()
	h.mu.Unlock()

	<-h.done

	var errs []error
	if h.enc != nil {
		h.enc.Close()
	}
	if h.jf != nil {
		if err := h.jf.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if h.cf != nil {
		if err := h.cf.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// recoverLocked scans an existing journal and truncates it to the last block
// that validates (§3.6).
//
// Truncation is safe because unreplicated frames are re-sent by the forwarder.
// Keeping a torn block would be worse than losing it: the block is
// undecodable, and the doc ids it claims would leave a hole nothing can fill.
func (h *Hot) recoverLocked() error {
	good, crcs, scan, err := scanJournal(h.jf, h.cf)
	if err != nil {
		return err
	}
	st, err := h.jf.Stat()
	if err != nil {
		return err
	}
	if good != st.Size() {
		// Extending is the padding-only case: the last block's payload
		// validated, and only its alignment zeros were lost. Truncate covers a
		// torn payload, a torn prefix, or a torn final CRC entry.
		if err := h.jf.Truncate(good); err != nil {
			return fmt.Errorf("writer: truncate torn write: %w", err)
		}
		if err := h.cf.Truncate(int64(len(crcs)) * 4); err != nil {
			return fmt.Errorf("writer: truncate crc table: %w", err)
		}
		if scan.padEnd > st.Size() {
			// The bytes between the old size and padEnd must be zeros, which is
			// what a truncated padding region would have held.
			if err := h.jf.Truncate(scan.padEnd); err != nil {
				return fmt.Errorf("writer: restore block padding: %w", err)
			}
		}
	}

	h.crcs = crcs
	h.numBlocks = int64(len(crcs))
	h.journalSize = good - journal.HeaderSize
	h.numEvents = scan.events
	h.minMs, h.maxMs = scan.minMs, scan.maxMs
	h.rawBytes = scan.rawBytes
	// Doc ids are dense from zero, so the next id is one past the highest id
	// recovery actually saw. Counting events instead would silently reuse an
	// id if a block held a gap.
	h.nextDoc = scan.nextDoc
	h.durableDoc = scan.nextDoc

	if _, err := h.jf.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	if _, err := h.cf.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	return nil
}

// scanResult is what recovery learned from a journal.
type scanResult struct {
	events   int64
	nextDoc  uint32
	minMs    int64
	maxMs    int64
	rawBytes int64
	// padEnd is nonzero when the final kept block's alignment padding was
	// truncated. recovery must re-extend the file to this offset so the block
	// boundaries the CRC table describes line up with the file again.
	padEnd int64
}

// scanJournal returns the length of the valid prefix, the CRC table of the
// blocks it read, and the stats it observed.
func scanJournal(jf, cf *os.File) (good int64, crcs journal.CRCTable, res scanResult, err error) {
	if _, err = jf.Seek(journal.HeaderSize, io.SeekStart); err != nil {
		return
	}
	crcRaw, _ := io.ReadAll(cf)
	table, _ := journal.ParseCRCTable(crcRaw)

	dec, derr := zstd.NewReader(nil)
	if derr != nil {
		err = derr
		return
	}
	defer dec.Close()

	off := int64(journal.HeaderSize)
	idx := 0
	maxDoc := int64(-1)
	// padEnd is the offset the journal must be extended to when the last kept
	// block's alignment padding was truncated by a crash.
	for {
		var pfx [journal.BlockPrefixSize]byte
		if _, rerr := io.ReadFull(jf, pfx[:]); rerr != nil {
			// EOF at a block boundary is the normal exit; a short read is a
			// torn write and also stops here, leaving the prefix intact.
			break
		}
		p, perr := journal.ParseBlockPrefix(pfx[:])
		if perr != nil {
			break
		}
		if p.CompressedLen == 0 {
			break
		}
		buf := make([]byte, p.CompressedLen)
		if _, rerr := io.ReadFull(jf, buf); rerr != nil {
			break
		}
		// A block with no table entry is unverifiable; stop rather than trust
		// it, because the table is truncated alongside the journal.
		if idx >= len(table) || !crc32c.Verify(table[idx], buf) {
			break
		}
		payload, derr := dec.DecodeAll(buf, nil)
		if derr != nil {
			break
		}
		entries, _, derr := journal.DecodeBlock(payload)
		if derr != nil {
			break
		}
		for _, e := range entries {
			res.events++
			res.rawBytes += int64(len(e.Raw))
			if int64(e.DocID) > maxDoc {
				maxDoc = int64(e.DocID)
			}
			if e.TsMs != 0 {
				if res.minMs == 0 && res.maxMs == 0 {
					res.minMs, res.maxMs = e.TsMs, e.TsMs
				}
				if e.TsMs < res.minMs {
					res.minMs = e.TsMs
				}
				if e.TsMs > res.maxMs {
					res.maxMs = e.TsMs
				}
			}
		}
		// The payload is complete and CRC-valid at this point. Its trailing
		// alignment padding may be short if a crash landed in the middle of
		// it, but padding carries no data: the block is committed below and
		// recoverLocked rewrites the zeros. Discarding the block instead would
		// throw away good events and, worse, leave its CRC entry in the table
		// with no block behind it.
		skip := journal.PaddedLen(p.CompressedLen) - journal.BlockPrefixSize - int64(len(buf))
		shortPad := false
		if skip > 0 {
			var pad [8]byte
			if _, rerr := io.ReadFull(jf, pad[:skip]); rerr != nil {
				shortPad = true
			}
		}

		crcs = append(crcs, crc32c.Checksum(buf))
		off += journal.PaddedLen(p.CompressedLen)
		idx++
		if shortPad {
			res.padEnd = off
			break
		}
	}
	if maxDoc >= 0 {
		res.nextDoc = uint32(maxDoc) + 1
	}
	good = off
	if res.padEnd > good {
		good = res.padEnd
	}
	return
}

// Stats is a snapshot of what the HOT writer has accepted.
type Stats struct {
	Events      int64
	Blocks      int64
	NextDoc     uint32
	DurableDoc  uint32
	MinMs       int64
	MaxMs       int64
	RawBytes    int64
	JournalSize int64
}

// Stats returns a consistent snapshot.
func (h *Hot) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return Stats{
		Events:      h.numEvents,
		Blocks:      h.numBlocks,
		NextDoc:     h.nextDoc,
		DurableDoc:  h.durableDoc,
		MinMs:       h.minMs,
		MaxMs:       h.maxMs,
		RawBytes:    h.rawBytes,
		JournalSize: h.journalSize,
	}
}

// WaitDurable blocks until every doc id below n is on disk. Tests and the
// gateway use it to make assertions about durability without racing the
// flusher.
func (h *Hot) WaitDurable(n uint32) {
	h.mu.Lock()
	for h.durableDoc < n && h.err == nil {
		h.cond.Wait()
	}
	h.mu.Unlock()
}

// timeNow is a seam for tests that need deterministic timestamps.
var timeNow = time.Now
