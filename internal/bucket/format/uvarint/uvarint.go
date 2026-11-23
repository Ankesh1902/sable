// Package uvarint is LEB128 encoding for the bucket files.
//
// The bucket format uses LEB128 because postings deltas and event lengths are
// dominated by small values; a fixed 4-byte field would roughly quadruple
// terms.post. encoding/binary implements the same wire format, and this package
// exists only to add the invariants the format needs: bounded growth on
// malformed input and strict canonical decoding.
package uvarint

import "errors"

// ErrOverflow means the encoding is longer than a u64 can hold (11 bytes) or
// the value exceeded 64 bits. A decoder that keeps reading on this input walks
// off the end of the buffer, which is how a corrupt file turns into a panic.
var ErrOverflow = errors.New("uvarint: overflow")

// ErrTruncated means the buffer ended mid-value.
var ErrTruncated = errors.New("uvarint: truncated")

// ErrNonCanonical means the value had more bytes than necessary. Rejecting it
// keeps one value to one encoding, which is what lets the merge verifier
// compare files byte-for-byte.
var ErrNonCanonical = errors.New("uvarint: non-canonical encoding")

// MaxLen is the longest legal u64 LEB128 encoding.
const MaxLen = 10

// Append writes v to dst and returns the extended slice.
func Append(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

// Size returns the encoded length of v.
func Size(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// Decode reads one value from b and returns it with the number of bytes
// consumed. It rejects over-long encodings so that a value has exactly one
// representation: two encodings for one number would make byte-for-byte file
// comparison unreliable during merge verification.
func Decode(b []byte) (uint64, int, error) {
	var v uint64
	var s uint
	for i := 0; i < len(b); i++ {
		c := b[i]
		if i == MaxLen-1 && c > 1 {
			// A tenth byte may contribute at most one bit; anything larger
			// would shift out of the u64.
			return 0, 0, ErrOverflow
		}
		if c < 0x80 {
			if i > 0 && c == 0 {
				// Non-canonical: a zero terminating byte after a
				// continuation means the value could be shorter.
				return 0, 0, ErrNonCanonical
			}
			v |= uint64(c) << s
			return v, i + 1, nil
		}
		v |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0, ErrTruncated
}
