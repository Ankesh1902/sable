package postings

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
)

// terms.dict layout (§4.2), as implemented:
//
//	+0   u32 magic 'TDIC'
//	+4   u16 version
//	+6   u16 flags
//	+8   u64 term_count
//	+16  u64 block_count
//	+24  u32 block_index_offset
//	+28  u32 reserved (zero)
//	     term block region
//	     block index region
//
// Term block region: a sequence of blocks. Each block is
//
//	u32 n_terms
//	repeat n_terms: u8 prefix_len, u8 suffix_len, suffix bytes,
//	                u64 postings_offset, u32 postings_len, u32 doc_freq
//
// where prefix_len is the byte length shared with the *previous term in the same
// block* (zero for the first term of a block).
//
// Block index region, one entry per block:
//
//	u64 block_offset (from file start), u32 block_length,
//	u16 first_key_len, first_key bytes
//
// The first key lets a lookup binary search block ranges without decoding any
// block. That is the difference between O(log n) and O(n) on a bucket with a
// million distinct terms: decoding every block to find the right one costs more
// than the postings read the lookup was trying to avoid.

// Dictionary is an opened terms.dict.
type Dictionary struct {
	raw          []byte
	blocks       []dictBlock
	termCount    uint64
	highCardKeys uint64
}

// Bytes returns the serialized terms.dict. The caller must not modify it; the
// parsed view aliases it.
func (d *Dictionary) Bytes() ([]byte, error) {
	if d.raw == nil {
		return nil, fmt.Errorf("%w: dictionary has no backing bytes", ErrInvalid)
	}
	return d.raw, nil
}

type dictBlock struct {
	firstKey []byte
	off      int // start of the block in raw (points at n_terms)
	nTerms   uint32
}

// TermCount returns the number of indexed terms.
func (d *Dictionary) TermCount() uint64 { return d.termCount }

// HighCardinalityKeys returns how many indexed terms exceed the §4.5 cutoff.
// They are present in the dictionary; the planner skips them by doc_freq.
func (d *Dictionary) HighCardinalityKeys() uint64 { return d.highCardKeys }

// buildDictionary encodes sealed terms.
//
// highCardKeys is the number of terms the planner will skip because they exceed
// the §4.5 cardinality cutoff. It is recorded in stats.json so a slow query can
// be explained; the terms themselves remain indexed.
func buildDictionary(terms []Term, highCardKeys int) ([]byte, *Dictionary, error) {
	var blockRegion bytes.Buffer
	var blocks []dictBlock

	i := 0
	for i < len(terms) {
		blockStart := blockRegion.Len()
		firstKey := terms[i].Key
		var hdr [4]byte
		blockRegion.Write(hdr[:])
		var prev []byte
		nTerms := uint32(0)
		for i < len(terms) {
			t := terms[i]
			prefix := commonPrefixLen(prev, t.Key)
			if prefix > 255 || len(t.Key)-prefix > 255 {
				// A >255-byte insert between two terms would break the u8
				// fields. Terms are capped at 128 bytes by textnorm, so this
				// can only come from a hand-built dictionary.
				return nil, nil, fmt.Errorf("%w: term %q has prefix/suffix beyond u8", ErrInvalid, t.Key)
			}
			recLen := 2 + (len(t.Key) - prefix) + 16
			if nTerms > 0 && blockRegion.Len()-blockStart+recLen > termBlockSize {
				break
			}
			blockRegion.WriteByte(byte(prefix))
			blockRegion.WriteByte(byte(len(t.Key) - prefix))
			blockRegion.Write(t.Key[prefix:])
			var tail [16]byte
			binary.LittleEndian.PutUint64(tail[0:], t.PostingsOff)
			binary.LittleEndian.PutUint32(tail[8:], t.PostingsLen)
			binary.LittleEndian.PutUint32(tail[12:], t.DocFreq)
			blockRegion.Write(tail[:])
			prev = t.Key
			nTerms++
			i++
		}
		binary.LittleEndian.PutUint32(blockRegion.Bytes()[blockStart:], nTerms)
		blocks = append(blocks, dictBlock{
			firstKey: firstKey,
			off:      DictHdrSize + blockStart,
			nTerms:   nTerms,
		})
	}

	var index bytes.Buffer
	for _, b := range blocks {
		var hdr [14]byte
		binary.LittleEndian.PutUint64(hdr[0:], uint64(b.off))
		binary.LittleEndian.PutUint32(hdr[8:], uint32(blockRegion.Len()))
		binary.LittleEndian.PutUint16(hdr[12:], uint16(len(b.firstKey)))
		index.Write(hdr[:])
		index.Write(b.firstKey)
	}

	blockIndexOff := DictHdrSize + blockRegion.Len()
	var out bytes.Buffer
	var hdr [DictHdrSize]byte
	binary.LittleEndian.PutUint32(hdr[0:], DictMagic)
	binary.LittleEndian.PutUint16(hdr[4:], DictVersion)
	binary.LittleEndian.PutUint64(hdr[8:], uint64(len(terms)))
	binary.LittleEndian.PutUint64(hdr[16:], uint64(len(blocks)))
	binary.LittleEndian.PutUint32(hdr[24:], uint32(blockIndexOff))
	out.Write(hdr[:])
	out.Write(blockRegion.Bytes())
	out.Write(index.Bytes())

	raw := out.Bytes()
	d := &Dictionary{
		raw:          raw,
		termCount:    uint64(len(terms)),
		highCardKeys: uint64(highCardKeys),
	}
	if err := d.parse(); err != nil {
		return nil, nil, err
	}
	return raw, d, nil
}

// OpenDictionary parses terms.dict.
func OpenDictionary(raw []byte) (*Dictionary, error) {
	d := &Dictionary{raw: raw}
	if err := d.parse(); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *Dictionary) parse() error {
	b := d.raw
	if len(b) < DictHdrSize {
		return fmt.Errorf("%w: %d bytes shorter than header", ErrInvalid, len(b))
	}
	if binary.LittleEndian.Uint32(b[0:]) != DictMagic {
		return fmt.Errorf("%w: bad magic", ErrInvalid)
	}
	if v := binary.LittleEndian.Uint16(b[4:]); v != DictVersion {
		return fmt.Errorf("%w: version %d", ErrInvalid, v)
	}
	d.termCount = binary.LittleEndian.Uint64(b[8:])
	nblocks := binary.LittleEndian.Uint64(b[16:])
	idxOff := int(binary.LittleEndian.Uint32(b[24:]))
	if idxOff < DictHdrSize || idxOff > len(b) {
		return fmt.Errorf("%w: block index offset %d out of range", ErrInvalid, idxOff)
	}
	// Every index entry is at least 14 bytes (a u64 offset, u32 length, u16 key
	// length and an empty key). A declared block count beyond what the index
	// region can hold is corruption, and allocating from it would let a damaged
	// header turn into an out-of-memory panic.
	if maxBlocks := uint64((len(b) - idxOff) / 14); nblocks > maxBlocks {
		return fmt.Errorf("%w: %d blocks declared, index region holds at most %d",
			ErrInvalid, nblocks, maxBlocks)
	}

	// Walk the index to recover block boundaries. The index is authoritative;
	// the block region itself is only validated as it is read.
	d.blocks = make([]dictBlock, 0, int(nblocks))
	off := idxOff
	for k := uint64(0); k < nblocks; k++ {
		if off+14 > len(b) {
			return fmt.Errorf("%w: truncated block index entry %d", ErrInvalid, k)
		}
		blkOff := int(binary.LittleEndian.Uint64(b[off:]))
		keyLen := int(binary.LittleEndian.Uint16(b[off+12:]))
		off += 14
		if off+keyLen > len(b) {
			return fmt.Errorf("%w: truncated first key in index entry %d", ErrInvalid, k)
		}
		key := b[off : off+keyLen]
		off += keyLen
		if blkOff < DictHdrSize || blkOff+4 > idxOff {
			return fmt.Errorf("%w: block %d offset %d out of range", ErrInvalid, k, blkOff)
		}
		d.blocks = append(d.blocks, dictBlock{
			firstKey: key,
			off:      blkOff,
			nTerms:   binary.LittleEndian.Uint32(b[blkOff:]),
		})
	}
	// The index must account for exactly the declared number of terms.
	var counted uint64
	for _, blk := range d.blocks {
		counted += uint64(blk.nTerms)
	}
	if counted != d.termCount {
		return fmt.Errorf("%w: blocks hold %d terms but header declares %d", ErrInvalid, counted, d.termCount)
	}
	return nil
}

// Lookup returns the term entry for key, decoding only the one block that could
// contain it.
func (d *Dictionary) Lookup(key []byte) (Term, bool, error) {
	bi := d.blockFor(key)
	if bi < 0 {
		return Term{}, false, nil
	}
	terms, err := d.decodeBlock(bi)
	if err != nil {
		return Term{}, false, err
	}
	for _, t := range terms {
		if bytes.Equal(t.Key, key) {
			return t, true, nil
		}
	}
	return Term{}, false, nil
}

// Iterate calls fn for every term in key order. It stops at the first error.
func (d *Dictionary) Iterate(fn func(Term) error) error {
	for bi := range d.blocks {
		terms, err := d.decodeBlock(bi)
		if err != nil {
			return err
		}
		for _, t := range terms {
			if err := fn(t); err != nil {
				return err
			}
		}
	}
	return nil
}

// blockFor binary searches the block index for the last block whose first key
// is <= key. Returns -1 when key sorts before every block.
func (d *Dictionary) blockFor(key []byte) int {
	// sort.Search over the predicate "firstKey > key" gives the insertion
	// point; the candidate block is the one before it.
	i := sort.Search(len(d.blocks), func(i int) bool {
		return bytes.Compare(d.blocks[i].firstKey, key) > 0
	})
	return i - 1
}

// decodeBlock walks one block's front-coded records.
func (d *Dictionary) decodeBlock(bi int) ([]Term, error) {
	if bi < 0 || bi >= len(d.blocks) {
		return nil, fmt.Errorf("%w: block %d out of range", ErrInvalid, bi)
	}
	blk := d.blocks[bi]
	pos := blk.off + 4
	end := len(d.raw)
	if bi+1 < len(d.blocks) {
		end = d.blocks[bi+1].off
	} else {
		end = int(binary.LittleEndian.Uint32(d.raw[24:]))
	}
	if pos > end {
		return nil, fmt.Errorf("%w: block %d starts past its end", ErrInvalid, bi)
	}

	out := make([]Term, 0, min(int(blk.nTerms), (end-pos)/2))
	var prev []byte
	for k := uint32(0); k < blk.nTerms; k++ {
		if pos+2 > end {
			return nil, fmt.Errorf("%w: truncated term header in block %d", ErrInvalid, bi)
		}
		prefix := int(d.raw[pos])
		suffix := int(d.raw[pos+1])
		pos += 2
		if prefix > len(prev) {
			return nil, fmt.Errorf("%w: prefix %d exceeds previous key %d in block %d",
				ErrInvalid, prefix, len(prev), bi)
		}
		if pos+suffix+16 > end {
			return nil, fmt.Errorf("%w: truncated term body in block %d", ErrInvalid, bi)
		}
		key := make([]byte, prefix+suffix)
		copy(key, prev[:prefix])
		copy(key[prefix:], d.raw[pos:pos+suffix])
		pos += suffix

		t := Term{
			Key:         key,
			PostingsOff: binary.LittleEndian.Uint64(d.raw[pos:]),
			PostingsLen: binary.LittleEndian.Uint32(d.raw[pos+8:]),
			DocFreq:     binary.LittleEndian.Uint32(d.raw[pos+12:]),
		}
		pos += 16
		out = append(out, t)
		prev = key
	}
	return out, nil
}

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}
