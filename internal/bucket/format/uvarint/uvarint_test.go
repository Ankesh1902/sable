package uvarint

import (
	"bytes"
	"math"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	values := []uint64{
		0, 1, 2, 127, 128, 129, 255, 256, 1<<14 - 1, 1 << 14, 1<<21 - 1, 1 << 21,
		1<<28 - 1, 1 << 28, 1<<35 - 1, 1 << 35, math.MaxUint32 - 1, math.MaxUint32,
		math.MaxUint32 + 1, 1 << 56, math.MaxUint64 - 1, math.MaxUint64,
	}
	for _, v := range values {
		b := Append(nil, v)
		if len(b) != Size(v) {
			t.Fatalf("Size(%d)=%d but Append produced %d bytes", v, Size(v), len(b))
		}
		got, n, err := Decode(b)
		if err != nil {
			t.Fatalf("Decode(%d): %v", v, err)
		}
		if got != v || n != len(b) {
			t.Fatalf("Decode(%d) = %d, %d bytes; want %d, %d", v, got, n, v, len(b))
		}
	}
}

func TestDecodeStopsAtFirstValue(t *testing.T) {
	b := Append(Append(nil, 300), 7)
	v1, n1, err := Decode(b)
	if err != nil || v1 != 300 {
		t.Fatalf("first: %d %v", v1, err)
	}
	v2, _, err := Decode(b[n1:])
	if err != nil || v2 != 7 {
		t.Fatalf("second: %d %v", v2, err)
	}
}

func TestTruncated(t *testing.T) {
	b := Append(nil, 1<<40)
	if _, _, err := Decode(b[:len(b)-1]); err != ErrTruncated {
		t.Fatalf("want ErrTruncated, got %v", err)
	}
	if _, _, err := Decode(nil); err != ErrTruncated {
		t.Fatalf("empty: want ErrTruncated, got %v", err)
	}
}

func TestOverflow(t *testing.T) {
	// Eleven continuation bytes: no u64 needs that many.
	b := bytes.Repeat([]byte{0x80}, 11)
	if _, _, err := Decode(b); err != ErrOverflow {
		t.Fatalf("want ErrOverflow, got %v", err)
	}
	// A tenth byte carrying more than bit 63.
	b = bytes.Repeat([]byte{0xFF}, 9)
	b = append(b, 2)
	if _, _, err := Decode(b); err != ErrOverflow {
		t.Fatalf("want ErrOverflow, got %v", err)
	}
}

func TestNonCanonicalRejected(t *testing.T) {
	// 0x80 0x00 encodes zero in two bytes.
	if _, _, err := Decode([]byte{0x80, 0x00}); err != ErrNonCanonical {
		t.Fatalf("want ErrNonCanonical, got %v", err)
	}
	// 0xFF 0x00 encodes 127 in two bytes.
	if _, _, err := Decode([]byte{0xFF, 0x00}); err != ErrNonCanonical {
		t.Fatalf("want ErrNonCanonical, got %v", err)
	}
}

func TestAppendDoesNotClobberPrefix(t *testing.T) {
	prefix := []byte{1, 2, 3}
	b := Append(prefix, 42)
	if !bytes.Equal(b[:3], prefix) {
		t.Fatalf("prefix mutated: %v", b[:3])
	}
}
