// Package crc32c provides the CRC32C (Castagnoli) checksum used throughout the
// bucket format.
//
// The format document calls the checksum "masked per RFC 3720". RFC 3720 §12.1
// defines the algorithm as the Castagnoli polynomial with all-ones initial
// register and a final one's complement — that is, the standard CRC32C, whose
// check value over "123456789" is 0xE3069283. Go's hash/crc32 performs exactly
// those complements internally, and its Update is defined so that
//
//	crc32.Update(0, tab, p) == crc32.Checksum(p, tab)
//
// which is what makes a chained checksum equal to a one-shot one.
//
// Deviation from the spec, recorded here as the spec requires: the earlier
// implementation applied an additional unconditional ^sum, which contradicted
// RFC 3720's check value and broke chaining from a zero register. The property
// RFC 3720's masking is there to give — that a block of zeros does not have a
// zero checksum — already holds for standard CRC32C, because the initial
// register is all ones; TestZeroBlockDoesNotPass pins that.
package crc32c

import "hash/crc32"

// Castagnoli is the polynomial of CRC32C (iSCSI, ext4, many checksumming
// filesystems). It is chosen over IEEE CRC32 for its better error detection on
// short blocks, which is exactly the block size this format uses.
var Castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Size is the width of a checksum in bytes, matching the u32 CRC table.
const Size = 4

// Checksum returns the CRC32C of p.
func Checksum(p []byte) uint32 {
	return crc32.Checksum(p, Castagnoli)
}

// Update continues a checksum over more data. Passing 0 starts a fresh
// checksum, so Update(Update(0, a), b) == Checksum(a||b).
func Update(sum uint32, p []byte) uint32 {
	return crc32.Update(sum, Castagnoli, p)
}

// Verify reports whether p matches the expected checksum.
func Verify(expected uint32, p []byte) bool {
	return Checksum(p) == expected
}
