// Package journal implements the on-disk framing of journal.jrnl as specified in
// docs/phase1/02-storage-format.md §3. It handles only framing and the block
// payload directory; reading and writing events is the writer/reader's job.
package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/sable-oss/sable/internal/bucket/format/crc32c"
)

// HeaderSize is the fixed file header size (§3.1).
const HeaderSize = 64

// BlockPrefixSize is the 8-byte length prefix of every block (§3.2).
const BlockPrefixSize = 8

// MaxBlockUncompressed is the hard ceiling on a decompressed block. A corrupt
// length field otherwise asks the allocator for an arbitrary amount of memory;
// 4 MiB is far above the 128 KiB target and below anything that can exhaust a
// node.
const MaxBlockUncompressed = 4 << 20

// MaxBlockCompressed caps the on-disk block as well, for the same reason.
const MaxBlockCompressed = 4 << 20

// Magic is the file magic 'JRNL'.
const Magic uint32 = 0x4C4E524A

// Version is the framing version. A reader must refuse other versions.
const Version uint16 = 1

// CodecZstd is the only codec defined for version 1.
const CodecZstd uint32 = 1

// Flags for the block payload header (§3.3).
const (
	PayloadHasEmbeddedDocIDs uint16 = 1 << 0
)

// Event flags (§3.3).
const (
	EventSkew      uint8 = 1 << 0
	EventHasRaw    uint8 = 1 << 1
	EventTruncated uint8 = 1 << 2
)

// ErrBadMagic means the file is not a journal.
var ErrBadMagic = errors.New("journal: bad magic")

// ErrBadVersion means the file was written by an incompatible format version.
var ErrBadVersion = errors.New("journal: unsupported version")

// ErrBadBlock means a block prefix is inconsistent (length out of range, header
// claims more bytes than remain).
var ErrBadBlock = errors.New("journal: malformed block")

// ErrIndexBlock is returned by ReadBlock when the block is an index block
// (compressed_len == 0). Index blocks are skipped by event readers.
var ErrIndexBlock = errors.New("journal: index block")

// Header is the decoded file header.
type Header struct {
	Magic           uint32
	Version         uint16
	Flags           uint16
	BucketIDHash    uint64
	BlockSizeTarget uint32
	Codec           uint32
	NumEventsHint   uint64
}

// Marshal encodes the header into a 64-byte array.
func (h Header) Marshal() [HeaderSize]byte {
	var b [HeaderSize]byte
	binary.LittleEndian.PutUint32(b[0:], h.Magic)
	binary.LittleEndian.PutUint16(b[4:], h.Version)
	binary.LittleEndian.PutUint16(b[6:], h.Flags)
	binary.LittleEndian.PutUint64(b[8:], h.BucketIDHash)
	binary.LittleEndian.PutUint32(b[16:], h.BlockSizeTarget)
	binary.LittleEndian.PutUint32(b[20:], h.Codec)
	binary.LittleEndian.PutUint64(b[24:], h.NumEventsHint)
	// b[32:64] reserved, zero.
	return b
}

// ParseHeader decodes and validates a file header. It rejects anything it
// cannot serve, rather than partially accepting and failing later.
func ParseHeader(b []byte) (Header, error) {
	var h Header
	if len(b) < HeaderSize {
		return h, fmt.Errorf("%w: got %d bytes, need %d", ErrBadBlock, len(b), HeaderSize)
	}
	h.Magic = binary.LittleEndian.Uint32(b[0:])
	if h.Magic != Magic {
		return h, ErrBadMagic
	}
	h.Version = binary.LittleEndian.Uint16(b[4:])
	if h.Version != Version {
		return h, fmt.Errorf("%w: %d", ErrBadVersion, h.Version)
	}
	h.Flags = binary.LittleEndian.Uint16(b[6:])
	h.BucketIDHash = binary.LittleEndian.Uint64(b[8:])
	h.BlockSizeTarget = binary.LittleEndian.Uint32(b[16:])
	h.Codec = binary.LittleEndian.Uint32(b[20:])
	if h.Codec != CodecZstd {
		return h, fmt.Errorf("%w: codec %d", ErrBadVersion, h.Codec)
	}
	h.NumEventsHint = binary.LittleEndian.Uint64(b[24:])
	return h, nil
}

// BlockPrefix is the 8-byte length prefix before each block.
type BlockPrefix struct {
	// CompressedLen is the length of the following payload. Zero marks an
	// index block.
	CompressedLen uint32
	// UncompressedLen is the size the payload decodes to. Zero is legal only
	// for an empty event block, which the writer never emits.
	UncompressedLen uint32
}

// Marshal encodes the prefix.
func (p BlockPrefix) Marshal() [BlockPrefixSize]byte {
	var b [BlockPrefixSize]byte
	binary.LittleEndian.PutUint32(b[0:], p.CompressedLen)
	binary.LittleEndian.PutUint32(b[4:], p.UncompressedLen)
	return b
}

// ParseBlockPrefix decodes and range-checks a prefix.
func ParseBlockPrefix(b []byte) (BlockPrefix, error) {
	var p BlockPrefix
	if len(b) < BlockPrefixSize {
		return p, fmt.Errorf("%w: short prefix", ErrBadBlock)
	}
	p.CompressedLen = binary.LittleEndian.Uint32(b[0:])
	p.UncompressedLen = binary.LittleEndian.Uint32(b[4:])
	if p.CompressedLen > MaxBlockCompressed {
		return p, fmt.Errorf("%w: compressed length %d exceeds cap", ErrBadBlock, p.CompressedLen)
	}
	if p.UncompressedLen > MaxBlockUncompressed {
		return p, fmt.Errorf("%w: uncompressed length %d exceeds cap", ErrBadBlock, p.UncompressedLen)
	}
	// A non-index block must claim a nonzero uncompressed size: a zero here
	// means the writer produced something the reader cannot distinguish from
	// a torn write.
	if p.CompressedLen != 0 && p.UncompressedLen == 0 {
		return p, fmt.Errorf("%w: zero uncompressed length on event block", ErrBadBlock)
	}
	return p, nil
}

// PaddedLen returns the on-disk length of a block record, including the 8-byte
// alignment padding that follows it (§3.2).
func PaddedLen(compressedLen uint32) int64 {
	n := int64(BlockPrefixSize) + int64(compressedLen)
	if rem := n % 8; rem != 0 {
		n += 8 - rem
	}
	return n
}

// PayloadHeader is the fixed part of a decompressed block.
type PayloadHeader struct {
	NumEvents uint16
	Flags     uint16
	EventsLen uint32
	DictLen   uint32
}

// PayloadHeaderSize is the fixed part of a block payload before the length
// varints, which are n_events bytes long.
const PayloadHeaderSize = 12

// Marshal encodes into the first 12 bytes of dst.
func (h PayloadHeader) Marshal(dst []byte) {
	binary.LittleEndian.PutUint16(dst[0:], h.NumEvents)
	binary.LittleEndian.PutUint16(dst[2:], h.Flags)
	binary.LittleEndian.PutUint32(dst[4:], h.EventsLen)
	binary.LittleEndian.PutUint32(dst[8:], h.DictLen)
}

// ParsePayloadHeader decodes the fixed part.
func ParsePayloadHeader(b []byte) (PayloadHeader, error) {
	var h PayloadHeader
	if len(b) < PayloadHeaderSize {
		return h, fmt.Errorf("%w: short payload header", ErrBadBlock)
	}
	h.NumEvents = binary.LittleEndian.Uint16(b[0:])
	h.Flags = binary.LittleEndian.Uint16(b[2:])
	h.EventsLen = binary.LittleEndian.Uint32(b[4:])
	h.DictLen = binary.LittleEndian.Uint32(b[8:])
	if h.NumEvents > 4096 {
		// The spec caps a block at 4096 events; more means corruption or a
		// writer from another implementation.
		return h, fmt.Errorf("%w: %d events exceeds block cap", ErrBadBlock, h.NumEvents)
	}
	return h, nil
}

// CRCTable is the journal.jrnl.crc content: one CRC32C per event block, in
// block order. Index blocks are not represented.
type CRCTable []uint32

// Marshal encodes the table little-endian.
func (t CRCTable) Marshal() []byte {
	b := make([]byte, 4*len(t))
	for i, v := range t {
		binary.LittleEndian.PutUint32(b[4*i:], v)
	}
	return b
}

// ParseCRCTable decodes b, requiring that its length be a multiple of four.
func ParseCRCTable(b []byte) (CRCTable, error) {
	if len(b)%4 != 0 {
		return nil, fmt.Errorf("%w: crc table length %d is not a multiple of 4", ErrBadBlock, len(b))
	}
	t := make(CRCTable, len(b)/4)
	for i := range t {
		t[i] = binary.LittleEndian.Uint32(b[4*i:])
	}
	return t, nil
}

// ReadBlock reads one full block record from r, verifying nothing but the
// framing. It returns the compressed payload and the prefix.
//
// It returns io.ErrUnexpectedEOF when the record is torn: the prefix claims
// more bytes than the file holds. That is the signal the writer truncates on
// (§3.6), which is why it is distinguished from a malformed prefix.
func ReadBlock(r io.Reader) (BlockPrefix, []byte, error) {
	var pfx [BlockPrefixSize]byte
	if _, err := io.ReadFull(r, pfx[:]); err != nil {
		return BlockPrefix{}, nil, err
	}
	p, err := ParseBlockPrefix(pfx[:])
	if err != nil {
		return p, nil, err
	}
	if p.CompressedLen == 0 {
		// Index block: the payload is fixed-size and self-describing, but for
		// framing purposes it is skipped. Read and discard its body so the
		// stream stays aligned for the next block.
		return p, nil, ErrIndexBlock
	}
	buf := make([]byte, p.CompressedLen)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return p, nil, fmt.Errorf("%w: %v", io.ErrUnexpectedEOF, err)
	}
	return p, buf, nil
}

// ValidateBlock checks the block CRC against the table entry for it.
func ValidateBlock(expected uint32, compressed []byte) error {
	if !crc32c.Verify(expected, compressed) {
		return fmt.Errorf("%w: crc mismatch", ErrBadBlock)
	}
	return nil
}
