package journal

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/sable-oss/sable/internal/bucket/format/crc32c"
)

func TestHeaderRoundTrip(t *testing.T) {
	h := Header{
		Magic:           Magic,
		Version:         Version,
		Flags:           1,
		BucketIDHash:    0xDEADBEEFCAFEBABE,
		BlockSizeTarget: 131072,
		Codec:           CodecZstd,
		NumEventsHint:   148213,
	}
	b := h.Marshal()
	if len(b) != HeaderSize {
		t.Fatalf("header is %d bytes, want %d", len(b), HeaderSize)
	}
	got, err := ParseHeader(b[:])
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	if got != h {
		t.Fatalf("round trip mismatch: %+v != %+v", got, h)
	}
}

func TestHeaderRejectsForeignFile(t *testing.T) {
	b := make([]byte, HeaderSize)
	copy(b, "NOTJ")
	if _, err := ParseHeader(b); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("want ErrBadMagic, got %v", err)
	}

	h := Header{Magic: Magic, Version: 2, Codec: CodecZstd}
	raw := h.Marshal()
	if _, err := ParseHeader(raw[:]); !errors.Is(err, ErrBadVersion) {
		t.Fatalf("want ErrBadVersion, got %v", err)
	}

	h = Header{Magic: Magic, Version: Version, Codec: 99}
	raw = h.Marshal()
	if _, err := ParseHeader(raw[:]); !errors.Is(err, ErrBadVersion) {
		t.Fatalf("want ErrBadVersion for codec, got %v", err)
	}

	if _, err := ParseHeader(make([]byte, 10)); !errors.Is(err, ErrBadBlock) {
		t.Fatalf("want ErrBadBlock for short header, got %v", err)
	}
}

func TestBlockPrefixRangeChecks(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    BlockPrefix
	}{
		{"compressed too large", BlockPrefix{CompressedLen: MaxBlockCompressed + 1, UncompressedLen: 1}},
		{"uncompressed too large", BlockPrefix{CompressedLen: 1, UncompressedLen: MaxBlockUncompressed + 1}},
		{"zero uncompressed on event block", BlockPrefix{CompressedLen: 4, UncompressedLen: 0}},
	} {
		b := tc.p.Marshal()
		if _, err := ParseBlockPrefix(b[:]); !errors.Is(err, ErrBadBlock) {
			t.Errorf("%s: want ErrBadBlock, got %v", tc.name, err)
		}
	}
	// Index blocks legitimately have zero uncompressed length.
	p := BlockPrefix{CompressedLen: 0, UncompressedLen: 0}
	praw := p.Marshal()
	if _, err := ParseBlockPrefix(praw[:]); err != nil {
		t.Fatalf("index block rejected: %v", err)
	}
}

func TestPaddedLen(t *testing.T) {
	cases := map[uint32]int64{
		0:  8,  // just the prefix
		1:  16, // 8 + 1 -> pad to 16
		8:  16, // exactly aligned
		9:  24, // 17 -> 24
		64: 72, // 72 is already a multiple of 8
	}
	for in, want := range cases {
		if got := PaddedLen(in); got != want {
			t.Errorf("PaddedLen(%d) = %d, want %d", in, got, want)
		}
	}
}

func TestReadBlockTornWrite(t *testing.T) {
	// Prefix claims 100 bytes, only 40 present: a crash mid-write.
	pfx := BlockPrefix{CompressedLen: 100, UncompressedLen: 200}.Marshal()
	buf := bytes.NewReader(append(pfx[:], make([]byte, 40)...))
	_, _, err := ReadBlock(buf)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want ErrUnexpectedEOF, got %v", err)
	}
}

func TestReadBlockReportsIndexBlock(t *testing.T) {
	pfx := BlockPrefix{}.Marshal()
	_, _, err := ReadBlock(bytes.NewReader(pfx[:]))
	if !errors.Is(err, ErrIndexBlock) {
		t.Fatalf("want ErrIndexBlock, got %v", err)
	}
}

func TestCRCTableRoundTrip(t *testing.T) {
	table := CRCTable{1, 2, 0xFFFFFFFF, 0}
	b := table.Marshal()
	if len(b) != 16 {
		t.Fatalf("table encoded to %d bytes, want 16", len(b))
	}
	got, err := ParseCRCTable(b)
	if err != nil {
		t.Fatalf("ParseCRCTable: %v", err)
	}
	if len(got) != len(table) {
		t.Fatalf("%d entries, want %d", len(got), len(table))
	}
	for i := range table {
		if got[i] != table[i] {
			t.Fatalf("entry %d = %#x, want %#x", i, got[i], table[i])
		}
	}
	if _, err := ParseCRCTable(b[:15]); !errors.Is(err, ErrBadBlock) {
		t.Fatalf("want ErrBadBlock for ragged table, got %v", err)
	}
}

func TestValidateBlock(t *testing.T) {
	payload := []byte("compressed bytes")
	sum := crc32c.Checksum(payload)
	if err := ValidateBlock(sum, payload); err != nil {
		t.Fatalf("valid block rejected: %v", err)
	}
	if err := ValidateBlock(sum+1, payload); !errors.Is(err, ErrBadBlock) {
		t.Fatalf("want ErrBadBlock for wrong crc, got %v", err)
	}
}
