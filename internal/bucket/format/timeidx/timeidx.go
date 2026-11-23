// Package timeidx implements time.idx (§7): the mapping from time ranges to doc
// ranges.
//
// Doc ids follow arrival order, not time order, so without this index a query
// with a time bound has to decode every event in the bucket. The index is a
// sorted list of minute buckets, each carrying the doc-id span it touches. Late
// events widen a span rather than reordering the table, which is why readers
// must treat results as candidate ranges and re-check _time per doc.
package timeidx

import (
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
)

// Magic is 'TIDX'.
const Magic uint32 = 0x58444954

// Version is the index version.
const Version uint16 = 1

// HeaderSize is the fixed header size: magic/version/bucket_minutes (8),
// entry_count (8), then min_ms and max_ms (16). Entries begin at offset 32.
const HeaderSize = 32

// EntrySize is the on-disk size of one entry.
const EntrySize = 28

// ErrInvalid means the file is malformed.
var ErrInvalid = errors.New("timeidx: invalid")

// Entry is one time bucket and the doc-id span it covers.
type Entry struct {
	MinMs    int64
	MaxMs    int64
	FirstDoc uint32
	LastDoc  uint32
	Count    uint32
}

// Index is a decoded time.idx.
type Index struct {
	BucketMinutes uint16
	MinMs         int64
	MaxMs         int64
	Entries       []Entry
}

// Document is the builder input: one per event.
type Document struct {
	TsMs  int64
	DocID uint32
}

// Build constructs an index at the given granularity (1 or 15 minutes).
//
// It uses an in-memory sort. A bucket tops out in the low millions of documents,
// where (int64, uint32) pairs cost 12 bytes each — 12 MB per million — so an
// external merge sort would add a temporary-file protocol for no memory saving
// that matters. Buckets larger than that are split, not indexed.
func Build(docs []Document, bucketMinutes uint16) (*Index, error) {
	if bucketMinutes == 0 {
		return nil, fmt.Errorf("%w: bucket_minutes must be positive", ErrInvalid)
	}
	if len(docs) == 0 {
		return &Index{BucketMinutes: bucketMinutes}, nil
	}

	sorted := make([]Document, len(docs))
	copy(sorted, docs)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].TsMs != sorted[j].TsMs {
			return sorted[i].TsMs < sorted[j].TsMs
		}
		return sorted[i].DocID < sorted[j].DocID
	})

	width := int64(bucketMinutes) * 60_000
	idx := &Index{
		BucketMinutes: bucketMinutes,
	}
	idx.Entries = make([]Entry, 0, 64)

	cur := Entry{
		MinMs:    bucketFloor(sorted[0].TsMs, width),
		MaxMs:    bucketFloor(sorted[0].TsMs, width) + width - 1,
		FirstDoc: sorted[0].DocID,
		LastDoc:  sorted[0].DocID,
		Count:    1,
	}
	for _, d := range sorted[1:] {
		floor := bucketFloor(d.TsMs, width)
		if floor > cur.MaxMs {
			idx.Entries = append(idx.Entries, cur)
			cur = Entry{
				MinMs:    floor,
				MaxMs:    floor + width - 1,
				FirstDoc: d.DocID,
				LastDoc:  d.DocID,
				Count:    1,
			}
			continue
		}
		if d.DocID < cur.FirstDoc {
			cur.FirstDoc = d.DocID
		}
		if d.DocID > cur.LastDoc {
			cur.LastDoc = d.DocID
		}
		cur.Count++
	}
	idx.Entries = append(idx.Entries, cur)

	// The header bounds describe the covered span, not the min/max event time:
	// entries are bucket-closed, so the last bucket extends to its upper edge.
	// Candidates uses these as a fast pre-filter, and using the last event's
	// time would wrongly reject a query that ends just after it.
	idx.MinMs = idx.Entries[0].MinMs
	idx.MaxMs = idx.Entries[len(idx.Entries)-1].MaxMs
	return idx, nil
}

func bucketFloor(tsMs, width int64) int64 {
	// Floor division that works for negative epochs, which exist for
	// pre-1970 log lines and must not collapse into one giant bucket.
	q := tsMs / width
	if tsMs%width != 0 && tsMs < 0 {
		q--
	}
	return q * width
}

// Marshal encodes the index.
func (i *Index) Marshal() ([]byte, error) {
	if len(i.Entries) > 1<<31 {
		return nil, fmt.Errorf("%w: too many entries", ErrInvalid)
	}
	b := make([]byte, HeaderSize+EntrySize*len(i.Entries))
	binary.LittleEndian.PutUint32(b[0:], Magic)
	binary.LittleEndian.PutUint16(b[4:], Version)
	binary.LittleEndian.PutUint16(b[6:], i.BucketMinutes)
	binary.LittleEndian.PutUint64(b[8:], uint64(len(i.Entries)))
	binary.LittleEndian.PutUint64(b[16:], uint64(i.MinMs))
	binary.LittleEndian.PutUint64(b[24:], uint64(i.MaxMs))
	off := HeaderSize
	for _, e := range i.Entries {
		binary.LittleEndian.PutUint64(b[off:], uint64(e.MinMs))
		binary.LittleEndian.PutUint64(b[off+8:], uint64(e.MaxMs))
		binary.LittleEndian.PutUint32(b[off+16:], e.FirstDoc)
		binary.LittleEndian.PutUint32(b[off+20:], e.LastDoc)
		binary.LittleEndian.PutUint32(b[off+24:], e.Count)
		off += EntrySize
	}
	return b, nil
}

// Parse decodes and structurally validates a time.idx.
func Parse(b []byte) (*Index, error) {
	if len(b) < HeaderSize {
		return nil, fmt.Errorf("%w: %d bytes shorter than header", ErrInvalid, len(b))
	}
	if binary.LittleEndian.Uint32(b[0:]) != Magic {
		return nil, fmt.Errorf("%w: bad magic", ErrInvalid)
	}
	if v := binary.LittleEndian.Uint16(b[4:]); v != Version {
		return nil, fmt.Errorf("%w: version %d", ErrInvalid, v)
	}
	idx := &Index{BucketMinutes: binary.LittleEndian.Uint16(b[6:])}
	n := binary.LittleEndian.Uint64(b[8:])
	idx.MinMs = int64(binary.LittleEndian.Uint64(b[16:]))
	idx.MaxMs = int64(binary.LittleEndian.Uint64(b[24:]))
	if n > uint64((len(b)-HeaderSize)/EntrySize) {
		return nil, fmt.Errorf("%w: entry count %d exceeds payload", ErrInvalid, n)
	}
	if HeaderSize+int(n)*EntrySize > len(b) {
		return nil, fmt.Errorf("%w: truncated entries", ErrInvalid)
	}
	idx.Entries = make([]Entry, n)
	off := HeaderSize
	for k := range idx.Entries {
		e := &idx.Entries[k]
		e.MinMs = int64(binary.LittleEndian.Uint64(b[off:]))
		e.MaxMs = int64(binary.LittleEndian.Uint64(b[off+8:]))
		e.FirstDoc = binary.LittleEndian.Uint32(b[off+16:])
		e.LastDoc = binary.LittleEndian.Uint32(b[off+20:])
		e.Count = binary.LittleEndian.Uint32(b[off+24:])
		if e.MinMs > e.MaxMs {
			return nil, fmt.Errorf("%w: entry %d has inverted range", ErrInvalid, k)
		}
		if e.FirstDoc > e.LastDoc {
			return nil, fmt.Errorf("%w: entry %d has inverted doc range", ErrInvalid, k)
		}
		off += EntrySize
	}
	if len(idx.Entries) > 0 {
		// Entries carry exact per-bucket bounds; the header's min/max are a
		// fast pre-filter and must agree with them when present, but a writer
		// that filled only the header is still valid.
		if idx.MinMs == 0 && idx.MaxMs == 0 {
			idx.MinMs = idx.Entries[0].MinMs
			idx.MaxMs = idx.Entries[len(idx.Entries)-1].MaxMs
		}
	} else {
		idx.MinMs, idx.MaxMs = 0, 0
	}
	return idx, nil
}

// Range is an inclusive doc-id range.
type Range struct {
	First uint32
	Last  uint32
}

// Candidates returns the doc ranges that may contain events in [earliest,
// latest]. The caller must still check _time per doc: a span can be widened by
// late arrivals and therefore contain out-of-range docs.
//
// Ranges are merged and sorted so the caller can scan them in order.
func (i *Index) Candidates(earliest, latest int64) []Range {
	if len(i.Entries) == 0 || earliest > latest {
		return nil
	}
	if latest < i.MinMs || earliest > i.MaxMs {
		return nil
	}

	// Entries are sorted by time, so the intersecting slice is contiguous.
	lo := sort.Search(len(i.Entries), func(k int) bool {
		return i.Entries[k].MaxMs >= earliest
	})
	if lo == len(i.Entries) {
		return nil
	}

	out := make([]Range, 0, 8)
	for k := lo; k < len(i.Entries); k++ {
		e := i.Entries[k]
		if e.MinMs > latest {
			break
		}
		out = append(out, Range{First: e.FirstDoc, Last: e.LastDoc})
	}
	return mergeRanges(out)
}

func mergeRanges(rs []Range) []Range {
	if len(rs) <= 1 {
		return rs
	}
	sort.Slice(rs, func(a, b int) bool {
		if rs[a].First != rs[b].First {
			return rs[a].First < rs[b].First
		}
		return rs[a].Last < rs[b].Last
	})
	out := rs[:1]
	for _, r := range rs[1:] {
		last := &out[len(out)-1]
		// Adjacent (last+1 == first) ranges merge too: scanning them
		// separately would cost an extra block decode for no gain.
		if uint64(r.First) <= uint64(last.Last)+1 {
			if r.Last > last.Last {
				last.Last = r.Last
			}
			continue
		}
		out = append(out, r)
	}
	return out
}

// — heap helper used by the reader to merge per-block ranges; kept here so the
// ordering rule has a single definition.

type rangeHeap []Range

func (h rangeHeap) Len() int           { return len(h) }
func (h rangeHeap) Less(i, j int) bool { return h[i].First < h[j].First }
func (h rangeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *rangeHeap) Push(x any)        { *h = append(*h, x.(Range)) }
func (h *rangeHeap) Pop() any          { old := *h; n := len(old); v := old[n-1]; *h = old[:n-1]; return v }

// MergeSorted merges already-sorted range lists into one sorted, coalesced list.
// The reader uses it when several candidate sources (time.idx, postings) each
// produce ranges.
func MergeSorted(lists [][]Range) []Range {
	h := make(rangeHeap, 0, len(lists))
	for _, l := range lists {
		for _, r := range l {
			h = append(h, r)
		}
	}
	heap.Init(&h)
	out := make([]Range, 0, h.Len())
	for h.Len() > 0 {
		out = append(out, heap.Pop(&h).(Range))
	}
	return mergeRanges(out)
}
