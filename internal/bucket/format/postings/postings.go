// Package postings implements terms.dict and terms.post (§4): the inverted
// index.
//
// The dictionary is front-coded per block with a restart table, so a lookup is a
// binary search over block ranges plus a linear scan of one ~64 KiB block. The
// postings are blocked delta-varints, so an AND can leapfrog at 128-doc
// granularity without materializing a full document list.
package postings

import (
	"encoding/binary"
	"errors"
	"sort"

	"github.com/sable-oss/sable/internal/bucket/format/uvarint"
)

// Dictionary file constants.
const (
	DictMagic   uint32 = 0x43494454 // 'TDIC'
	DictVersion uint16 = 1
	DictHdrSize        = 32
)

// Postings file constants.
const (
	PostMagic   uint32 = 0x54534F50 // 'POST'
	PostVersion uint16 = 1
	PostHdrSize        = 16
)

// BlockDocs is the skip granularity of a postings list.
const BlockDocs = 128

// termBlockSize is the target uncompressed size of one dictionary block. A
// smaller block means more binary-search steps but a cheaper single-block read;
// 64 KiB is the point where the block read stops mattering against a postings
// fetch.
const termBlockSize = 64 << 10

// ErrInvalid means a file is malformed.
var ErrInvalid = errors.New("postings: invalid")

// Term is one dictionary entry.
type Term struct {
	Key         []byte
	PostingsOff uint64
	PostingsLen uint32
	DocFreq     uint32
}

// Builder accumulates terms for a bucket. Entries are added via Set; the builder
// sorts at seal time, so callers need not add terms in order.
type Builder struct {
	terms map[string]*entry
	// maxDoc is the highest doc id seen, used to size capacity hints at seal.
	maxDoc uint32
}

type entry struct {
	docs []uint32 // sorted and deduplicated at seal
}

// NewBuilder returns an empty builder.
func NewBuilder() *Builder {
	return &Builder{terms: make(map[string]*entry, 4096)}
}

// Set records that docID contains key.
//
// It tolerates duplicate docs for a key: the seal-time sort-and-dedupe keeps
// doc_freq honest even when the same event is added twice, which happens when a
// forwarder replays an unacknowledged batch (at-least-once delivery).
func (b *Builder) Set(key []byte, docID uint32) {
	e := b.terms[string(key)]
	if e == nil {
		e = &entry{}
		b.terms[string(key)] = e
	}
	e.docs = append(e.docs, docID)
	if docID > b.maxDoc {
		b.maxDoc = docID
	}
}

// Len returns the number of distinct keys.
func (b *Builder) Len() int { return len(b.terms) }

// highCardinalityPct is the §4.5 cutoff: a term in more than 30% of docs is
// skipped by the planner because a scan with column pruning is cheaper.
//
// The threshold is a *planner* decision, not an indexing one, and is applied
// here only to report how many keys crossed it. §4.5 requires the behaviour to
// be reproducible for a saved search, which it is precisely because the term
// and its doc_freq stay in the index: a planner that reads doc_freq makes the
// same choice every time. Removing the term instead would turn a planning
// preference into silent data loss — any query path that did not know about the
// guard would return wrong results with no error.
const highCardinalityPct = 30

// Seal produces the two files. It sorts and dedupes postings and returns the
// parsed dictionary plus the serialized terms.post.
//
// docCount is the bucket's document count, used to record how many keys the
// planner will skip as high-cardinality (§4.5). Those keys stay in the index.
func (b *Builder) Seal(docCount uint32) (*Dictionary, []byte, error) {
	keys := make([]string, 0, len(b.terms))
	for k := range b.terms {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var (
		dictTerms    []Term
		highCardKeys int
		post         = make([]byte, PostHdrSize)
	)
	binary.LittleEndian.PutUint32(post[0:], PostMagic)
	binary.LittleEndian.PutUint16(post[4:], PostVersion)

	cutoff := uint64(0)
	if docCount > 0 {
		cutoff = uint64(docCount) * highCardinalityPct / 100
	}

	for _, k := range keys {
		e := b.terms[k]
		docs := dedupeSorted(e.docs)

		highCard := cutoff > 0 && uint64(len(docs)) > cutoff

		off := uint64(len(post))
		body := appendPostings(nil, docs)
		post = append(post, body...)
		dictTerms = append(dictTerms, Term{
			Key:         []byte(k),
			PostingsOff: off,
			PostingsLen: uint32(len(body)),
			DocFreq:     uint32(len(docs)),
		})
		if highCard {
			highCardKeys++
		}
	}

	binary.LittleEndian.PutUint32(post[8:], uint32(len(dictTerms)))

	rawDict, dict, err := buildDictionary(dictTerms, highCardKeys)
	if err != nil {
		return nil, nil, err
	}
	// Keep the raw bytes alive with the parsed view so a caller that stores
	// only the Dictionary still holds a coherent file.
	dict.raw = rawDict
	return dict, post, nil
}

func dedupeSorted(docs []uint32) []uint32 {
	if len(docs) == 0 {
		return nil
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i] < docs[j] })
	n := 1
	for i := 1; i < len(docs); i++ {
		if docs[i] != docs[n-1] {
			docs[n] = docs[i]
			n++
		}
	}
	return docs[:n]
}

// appendPostings encodes one postings list (§4.3).
func appendPostings(dst []byte, docs []uint32) []byte {
	nblocks := (len(docs) + BlockDocs - 1) / BlockDocs
	start := len(dst)
	dst = append(dst, make([]byte, 8)...) // n_docs, n_blocks
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(docs)))
	binary.LittleEndian.PutUint32(dst[start+4:], uint32(nblocks))

	for b := 0; b < nblocks; b++ {
		lo := b * BlockDocs
		hi := lo + BlockDocs
		if hi > len(docs) {
			hi = len(docs)
		}
		blk := docs[lo:hi]
		var hdr [12]byte
		binary.LittleEndian.PutUint32(hdr[0:], uint32(len(blk)))
		binary.LittleEndian.PutUint64(hdr[4:], uint64(blk[0]))
		dst = append(dst, hdr[:]...)
		prev := blk[0]
		for _, d := range blk[1:] {
			dst = uvarint.Append(dst, uint64(d-prev))
			prev = d
		}
	}
	return dst
}
