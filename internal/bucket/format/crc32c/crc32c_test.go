package crc32c

import (
	"testing"
)

func TestKnownVector(t *testing.T) {
	// The iSCSI test vector: CRC32C of "123456789" is 0xE3069283.
	if got := Checksum([]byte("123456789")); got != 0xE3069283 {
		t.Fatalf("Checksum(123456789) = %#x, want 0xE3069283", got)
	}
}

func TestZeroBlockDoesNotPass(t *testing.T) {
	// The reason for RFC 3720 masking: an unmasked CRC of zeros is zero, so a
	// block that corrupts to zeros would verify. Masking makes it non-zero.
	sum := Checksum(make([]byte, 4096))
	if sum == 0 {
		t.Fatal("masked CRC of an all-zero block is 0; corruption would pass")
	}
	if Verify(0, make([]byte, 4096)) {
		t.Fatal("a zero checksum accepted an all-zero block")
	}
}

func TestUpdateMatchesChecksum(t *testing.T) {
	a := []byte("the quick brown fox ")
	b := []byte("jumps over the lazy dog")
	if got, want := Update(Checksum(a), b), Checksum(append(append([]byte{}, a...), b...)); got != want {
		t.Fatalf("Update = %#x, want %#x", got, want)
	}
}

func TestUpdateIsChainable(t *testing.T) {
	parts := [][]byte{[]byte("one"), []byte("two"), []byte("three")}
	var sum uint32
	var all []byte
	for _, p := range parts {
		sum = Update(sum, p)
		all = append(all, p...)
	}
	if sum != Checksum(all) {
		t.Fatalf("chained %#x != one-shot %#x", sum, Checksum(all))
	}
}

func TestVerifyRejectsFlip(t *testing.T) {
	data := []byte("block payload")
	sum := Checksum(data)
	if !Verify(sum, data) {
		t.Fatal("valid data failed verification")
	}
	data[3] ^= 0x01
	if Verify(sum, data) {
		t.Fatal("single-bit flip passed verification")
	}
}
