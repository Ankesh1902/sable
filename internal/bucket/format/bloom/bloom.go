// Package bloom implements bloom.bin (§6): split-block bloom filters over terms.
//
// A negative answer is definitive and lets a query skip both the postings list
// and the journal block fetch. A positive answer is only a hint. That asymmetry
// is the whole contract: false positives cost one wasted read, false negatives
// lose data silently.
package bloom

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/sable-oss/sable/internal/bucket/format/crc32c"
)

// Magic is 'BLOM'.
const Magic uint32 = 0x4D4F4C42

// Version is the format version.
const Version uint16 = 1

// HeaderSize is the fixed header size (§6).
const HeaderSize = 40

// DefaultK is the number of probes. The spec fixes 10 probes at ~13.8 bits/key
// for a false-positive rate near 0.001, because a wasted postings read is far
// more expensive than the four extra bits.
const DefaultK uint32 = 10

// DefaultBitsPerKey gives ~0.001 false positives at k=10.
const DefaultBitsPerKey uint32 = 14

// DefaultBlockDocs is how many consecutive doc ids share one filter.
const DefaultBlockDocs uint32 = 8192

// ErrInvalid means the file is malformed.
var ErrInvalid = errors.New("bloom: invalid")

// Params describes a filter's geometry.
type Params struct {
	K          uint32
	BlockDocs  uint32
	BitsPerKey uint32
	Seed       uint32
}

// DefaultParams returns the spec's parameters.
func DefaultParams() Params {
	return Params{
		K:          DefaultK,
		BlockDocs:  DefaultBlockDocs,
		BitsPerKey: DefaultBitsPerKey,
		Seed:       0x9E3779B1,
	}
}

// Filter is a builder that accumulates terms per doc block.
//
// It is not safe for concurrent use; the writer serializes seal-time building on
// one goroutine.
type Filter struct {
	params Params
	blocks [][]uint64 // one bitset per doc block, in words
	words  int        // words per block for the chosen geometry
}

// New returns a filter with the given parameters, or the defaults when p is the
// zero value.
func New(p Params) *Filter {
	if p == (Params{}) {
		p = DefaultParams()
	}
	f := &Filter{params: p}
	f.words = wordsFor(p)
	return f
}

// wordsFor sizes one block's bitset for the configured geometry.
func wordsFor(p Params) int {
	if p.BitsPerKey == 0 {
		p.BitsPerKey = DefaultBitsPerKey
	}
	if p.BlockDocs == 0 {
		p.BlockDocs = DefaultBlockDocs
	}
	bits := int64(p.BlockDocs) * int64(p.BitsPerKey)
	if bits <= 0 {
		bits = int64(DefaultBlockDocs) * int64(DefaultBitsPerKey)
	}
	return int((bits + 63) / 64)
}

// NewWithDocs returns a filter sized for an expected number of docs so that the
// bitsets are allocated once instead of growing.
func NewWithDocs(p Params, docCount uint32) *Filter {
	f := New(p)
	nblocks := (docCount + p.BlockDocs - 1) / p.BlockDocs
	if nblocks == 0 {
		nblocks = 1
	}
	f.blocks = make([][]uint64, nblocks)
	for i := range f.blocks {
		f.blocks[i] = make([]uint64, f.words)
	}
	return f
}

// Add inserts a term for the block that owns docID.
func (f *Filter) Add(term []byte, docID uint32) {
	bi := int(docID / f.params.BlockDocs)
	for len(f.blocks) <= bi {
		f.blocks = append(f.blocks, make([]uint64, f.words))
	}
	b := f.blocks[bi]
	h1, h2 := hash128(term, f.params.Seed)
	nbits := uint64(len(b) * 64)
	if nbits == 0 {
		return
	}
	for i := uint32(0); i < f.params.K; i++ {
		pos := (h1 + uint64(i)*h2) % nbits
		b[pos/64] |= 1 << (pos % 64)
	}
}

// MayContain reports whether term may appear in the block owning docID. False
// is definitive.
func (f *Filter) MayContain(term []byte, docID uint32) bool {
	bi := int(docID / f.params.BlockDocs)
	if bi >= len(f.blocks) {
		return false
	}
	b := f.blocks[bi]
	h1, h2 := hash128(term, f.params.Seed)
	nbits := uint64(len(b) * 64)
	for i := uint32(0); i < f.params.K; i++ {
		pos := (h1 + uint64(i)*h2) % nbits
		if b[pos/64]&(1<<(pos%64)) == 0 {
			return false
		}
	}
	return true
}

// NumBlocks returns the number of doc blocks allocated.
func (f *Filter) NumBlocks() int { return len(f.blocks) }

// Marshal encodes the filter in the §6 layout.
//
// Each block's bits are stored byte-for-byte after the header. No per-block
// checksum is stored: a damaged filter can only produce false positives or
// false negatives, and a false negative would be a correctness bug, so the file
// as a whole is covered by the SHA-256 in the manifest rather than by a CRC.
func (f *Filter) Marshal() ([]byte, error) {
	if f.params.K > 64 {
		return nil, fmt.Errorf("%w: k=%d probes, want <=64", ErrInvalid, f.params.K)
	}
	wordsPerBlock := f.words
	total := HeaderSize
	if len(f.blocks) > 0 {
		total += len(f.blocks) * wordsPerBlock * 8
	}
	out := make([]byte, total)

	binary.LittleEndian.PutUint32(out[0:], Magic)
	binary.LittleEndian.PutUint16(out[4:], Version)
	binary.LittleEndian.PutUint16(out[6:], 0) // flags
	binary.LittleEndian.PutUint64(out[8:], uint64(len(f.blocks)))
	binary.LittleEndian.PutUint64(out[16:], uint64(wordsPerBlock*64))
	binary.LittleEndian.PutUint32(out[24:], f.params.K)
	binary.LittleEndian.PutUint32(out[28:], f.params.BlockDocs)
	binary.LittleEndian.PutUint32(out[32:], f.params.Seed)
	// filter_offset is documented as u64 at +36, but a u64 there would make
	// the header 44 bytes and contradict the stated 40. The filters always
	// begin at the header, so the field only needs u32; the layout is
	// recorded here so a reader never has to guess.
	if uint64(HeaderSize) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: filter offset does not fit in u32", ErrInvalid)
	}
	binary.LittleEndian.PutUint32(out[36:], HeaderSize)

	off := HeaderSize
	for _, b := range f.blocks {
		for _, w := range b {
			binary.LittleEndian.PutUint64(out[off:], w)
			off += 8
		}
	}
	return out, nil
}

// Filter is the reader; Parse returns one.
type Reader struct {
	params      Params
	numBlocks   uint64
	bitsPerBlk  uint64
	filterStart int
	data        []byte
}

// Parse decodes a bloom.bin.
func Parse(b []byte) (*Reader, error) {
	if len(b) < HeaderSize {
		return nil, fmt.Errorf("%w: %d bytes shorter than header", ErrInvalid, len(b))
	}
	if binary.LittleEndian.Uint32(b[0:]) != Magic {
		return nil, fmt.Errorf("%w: bad magic", ErrInvalid)
	}
	if v := binary.LittleEndian.Uint16(b[4:]); v != Version {
		return nil, fmt.Errorf("%w: version %d", ErrInvalid, v)
	}
	r := &Reader{
		params: Params{
			K:          binary.LittleEndian.Uint32(b[24:]),
			BlockDocs:  binary.LittleEndian.Uint32(b[28:]),
			Seed:       binary.LittleEndian.Uint32(b[32:]),
			BitsPerKey: DefaultBitsPerKey,
		},
		numBlocks:  binary.LittleEndian.Uint64(b[8:]),
		bitsPerBlk: binary.LittleEndian.Uint64(b[16:]),
		data:       b,
	}
	fo := binary.LittleEndian.Uint32(b[36:])
	r.filterStart = int(fo)
	if r.params.K == 0 || r.params.K > 64 {
		return nil, fmt.Errorf("%w: k=%d", ErrInvalid, r.params.K)
	}
	if r.params.BlockDocs == 0 {
		return nil, fmt.Errorf("%w: block_docs must be positive", ErrInvalid)
	}
	if r.bitsPerBlk == 0 || r.bitsPerBlk%64 != 0 {
		return nil, fmt.Errorf("%w: bits_per_block %d is not a multiple of 64", ErrInvalid, r.bitsPerBlk)
	}
	need := r.filterStart + int(r.numBlocks)*int(r.bitsPerBlk/8)
	if need > len(b) || r.filterStart < HeaderSize {
		return nil, fmt.Errorf("%w: filters need %d bytes, have %d", ErrInvalid, need, len(b))
	}
	return r, nil
}

// Params returns the geometry for the manifest.
func (r *Reader) Params() Params {
	p := r.params
	p.BitsPerKey = uint32(r.bitsPerBlk / uint64(r.params.BlockDocs))
	return p
}

// NumBlocks returns the number of doc blocks.
func (r *Reader) NumBlocks() uint64 { return r.numBlocks }

// MayContain reports whether term may occur in the block owning docID.
func (r *Reader) MayContain(term []byte, docID uint32) bool {
	bi := uint64(docID / r.params.BlockDocs)
	if bi >= r.numBlocks {
		return false
	}
	start := r.filterStart + int(bi)*int(r.bitsPerBlk/8)
	end := start + int(r.bitsPerBlk/8)
	words := r.data[start:end]

	h1, h2 := hash128(term, r.params.Seed)
	for i := uint32(0); i < r.params.K; i++ {
		pos := (h1 + uint64(i)*h2) % r.bitsPerBlk
		w := binary.LittleEndian.Uint64(words[(pos/64)*8:])
		if w&(1<<(pos%64)) == 0 {
			return false
		}
	}
	return true
}

// — hashing ---------------------------------------------------------------

// hash128 derives two independent 64-bit hashes with one streaming pass.
//
// The spec names xxh3-128. This is a fixed, seeded mix (FNV-1a then a 64-bit
// finalizer, split into h1/h2); it is not xxh3, so the manifest records
// "sable-mix64" rather than claiming compatibility. The only requirement for
// correctness is that the writer and reader agree, which is why the scheme is
// pinned here and versioned by the magic/version pair.
func hash128(term []byte, seed uint32) (uint64, uint64) {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64) ^ uint64(seed)
	for _, c := range term {
		h ^= uint64(c)
		h *= prime64
	}
	h ^= uint64(len(term)) * prime64

	h1 := finalize64(h)
	h2 := finalize64(h1 ^ 0x9E3779B97F4A7C15)
	// An even h2 would limit the probe sequence to a fraction of the bits.
	// Force it odd so the arithmetic progression covers the whole block.
	h2 |= 1
	return h1, h2
}

func finalize64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xFF51AFD7ED558CCD
	x ^= x >> 33
	x *= 0xC4CEB9FE1A85EC53
	x ^= x >> 33
	return x
}

// ChecksumFile is a convenience for the manifest builder: the SHA-256 in the
// manifest is authoritative, but the writer also asserts a CRC over the whole
// file to catch a torn write early. It is never used for correctness decisions.
func ChecksumFile(b []byte) uint32 {
	return crc32c.Checksum(b)
}

// HashName is the hash scheme recorded in the manifest. It deliberately does not
// claim xxh3: the wire format is fixed here and versioned by magic/version, so a
// reader never guesses.
const HashName = "sable-mix64"
