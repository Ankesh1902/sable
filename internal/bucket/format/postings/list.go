package postings

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/sable-oss/sable/internal/bucket/format/uvarint"
)

// Postings is the parsed terms.post. It keeps the raw file and decodes one
// list on demand, because a query touches a small number of lists while a
// bucket may hold hundreds of thousands.
type Postings struct {
	raw       []byte
	termCount uint32
}

// OpenPostings parses terms.post.
func OpenPostings(raw []byte) (*Postings, error) {
	if len(raw) < PostHdrSize {
		return nil, fmt.Errorf("%w: %d bytes shorter than header", ErrInvalid, len(raw))
	}
	if binary.LittleEndian.Uint32(raw[0:]) != PostMagic {
		return nil, fmt.Errorf("%w: bad magic", ErrInvalid)
	}
	if v := binary.LittleEndian.Uint16(raw[4:]); v != PostVersion {
		return nil, fmt.Errorf("%w: version %d", ErrInvalid, v)
	}
	return &Postings{
		raw:       raw,
		termCount: binary.LittleEndian.Uint32(raw[8:]),
	}, nil
}

// TermCount returns the number of lists in the file.
func (p *Postings) TermCount() uint32 { return p.termCount }

// List decodes the postings list described by t.
//
// The returned slice is a fresh copy: callers keep it across other list
// fetches, and an aliased view would pin the whole file.
func (p *Postings) List(t Term) ([]uint32, error) {
	start := uint64(t.PostingsOff)
	end := start + uint64(t.PostingsLen)
	if end > uint64(len(p.raw)) || end < start {
		return nil, fmt.Errorf("%w: postings range %d..%d outside %d-byte file",
			ErrInvalid, start, end, len(p.raw))
	}
	buf := p.raw[start:end]
	if len(buf) < 8 {
		return nil, fmt.Errorf("%w: postings list shorter than its header", ErrInvalid)
	}
	nDocs := binary.LittleEndian.Uint32(buf[0:])
	nBlocks := binary.LittleEndian.Uint32(buf[4:])
	// nDocs comes from the file and is not trusted for allocation: a damaged
	// length field must not turn into an out-of-memory panic. Grow from a small
	// hint instead; the decoded count is checked against nDocs at the end.
	hint := int(nDocs)
	if hint > len(buf) {
		hint = len(buf)
	}
	out := make([]uint32, 0, hint)
	off := 8

	for b := uint32(0); b < nBlocks; b++ {
		if off+12 > len(buf) {
			return nil, fmt.Errorf("%w: truncated block header %d", ErrInvalid, b)
		}
		count := binary.LittleEndian.Uint32(buf[off:])
		// first_doc_id is stored as a little-endian u64; postings are u32 doc
		// ids, so a nonzero high word means the file is malformed rather than
		// something to truncate.
		first64 := binary.LittleEndian.Uint64(buf[off+4:])
		if first64 > 1<<32-1 {
			return nil, fmt.Errorf("%w: block %d first_doc_id exceeds u32", ErrInvalid, b)
		}
		first := uint32(first64)
		if count == 0 || count > BlockDocs {
			return nil, fmt.Errorf("%w: block %d has %d docs", ErrInvalid, b, count)
		}
		off += 12

		doc := first
		out = append(out, doc)
		for k := uint32(1); k < count; k++ {
			delta, n, err := decodeDelta(buf[off:])
			if err != nil {
				return nil, fmt.Errorf("%w: block %d delta %d: %v", ErrInvalid, b, k, err)
			}
			if delta == 0 {
				// A zero delta would repeat a doc id, which breaks the strict
				// ascending invariant every set operation relies on.
				return nil, fmt.Errorf("%w: block %d has a zero delta", ErrInvalid, b)
			}
			doc += uint32(delta)
			out = append(out, doc)
			off += n
		}
	}
	if off != len(buf) {
		return nil, fmt.Errorf("%w: %d unaccounted bytes after last block", ErrInvalid, len(buf)-off)
	}
	if uint32(len(out)) != nDocs {
		return nil, fmt.Errorf("%w: header says %d docs, decoded %d", ErrInvalid, nDocs, len(out))
	}
	return out, nil
}

// Intersect returns the intersection of two sorted, deduplicated doc lists using
// the leapfrog join. Both inputs must be ascending.
func Intersect(a, b []uint32) []uint32 {
	out := make([]uint32, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			// Skip ahead in a to the smallest element >= b[j]. This is the
			// leapfrog step that makes an AND over a sparse and a dense list
			// cost O(|sparse| log |dense|) rather than O(|dense|).
			i = advanceTo(a, i, b[j])
		default:
			j = advanceTo(b, j, a[i])
		}
	}
	return out
}

// Union merges two sorted doc lists.
func Union(a, b []uint32) []uint32 {
	out := make([]uint32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		default:
			out = append(out, b[j])
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

// Complement returns doc ids in [0, n) that are not in set. set must be sorted
// and deduplicated.
func Complement(set []uint32, n uint32) []uint32 {
	out := make([]uint32, 0, max(0, int(n)-len(set)))
	next := uint32(0)
	for _, d := range set {
		for next < d && next < n {
			out = append(out, next)
			next++
		}
		if d >= next {
			next = d + 1
		}
	}
	for next < n {
		out = append(out, next)
		next++
	}
	return out
}

func advanceTo(a []uint32, from int, target uint32) int {
	return from + sort.Search(len(a)-from, func(k int) bool { return a[from+k] >= target })
}

func decodeDelta(b []byte) (uint32, int, error) {
	v, n, err := uvarint.Decode(b)
	if err != nil {
		return 0, 0, err
	}
	if v > 1<<32-1 {
		return 0, 0, errors.New("delta exceeds u32")
	}
	return uint32(v), n, nil
}

// Min and Max are small helpers kept local so capacity hints below read
// clearly; a wrong sign in a capacity argument panics at runtime.
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
