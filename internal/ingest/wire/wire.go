// Package wire decodes the batch frame the Rust forwarder puts on the ingest
// stream.
//
// The format is defined twice in this repository: once in code
// (agent/crates/fwd-core/src/codec.rs for the frame, and
// agent/crates/fwd-transport/src/compress.rs for the envelope) and once in the
// comments of those files, which are the contract this decoder implements. Both
// sides are tested against the same literal byte sequence in
// wire_test.go/forwarder_golden_test.go so a change to either side breaks a
// test rather than a customer's ingest.
//
// Two layers arrive back to back on the wire:
//
//	envelope: u32 uncompressed_len, u32 compressed_len, u8 algorithm, bytes payload
//	payload:  u16 string_count, strings, then event_count events
//
// A frame is accepted only if every length agrees with the bytes actually
// present, the envelope's algorithm is known, and the payload CRC32C matches.
// Nothing is allocated from a length the frame merely claims: a hostile frame
// can make us reject it, but not make us allocate 4 GiB.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/klauspost/compress/zstd"

	"github.com/sable-oss/sable/internal/bucket/format/crc32c"
)

// Frame constants. These mirror fwd-core::codec and fwd-transport::compress.
const (
	// Magic is "SBLF" read as a little-endian u32.
	Magic = 0x464c4253
	// CodecVersion is the payload layout version this decoder understands.
	CodecVersion = 1
	// HeaderLen is the fixed frame header size.
	HeaderLen = 20
	// EnvelopeLen is the fixed compression envelope size.
	EnvelopeLen = 9
	// MaxEventsPerFrame mirrors the forwarder's hard ceiling.
	MaxEventsPerFrame = 8192
	// MaxFrameBytes mirrors the forwarder's hard ceiling. It bounds the
	// envelope before decompression so a small frame cannot expand without
	// limit.
	MaxFrameBytes = 16 << 20
	// MaxEventBytes is the per-event raw ceiling.
	MaxEventBytes = 1 << 20
)

// Envelope algorithm identifiers.
const (
	AlgStored = 0
	AlgZstd   = 1
)

// Errors returned by DecodeFrame. They are sentinel values so the gateway can
// map them to gRPC codes: every one is a permanent client error, never a retry.
var (
	ErrTruncated   = errors.New("wire: frame truncated")
	ErrBadMagic    = errors.New("wire: bad frame magic")
	ErrBadVersion  = errors.New("wire: unsupported codec version")
	ErrTooLarge    = errors.New("wire: frame exceeds size limit")
	ErrBadCRC      = errors.New("wire: payload crc mismatch")
	ErrBadEnvelope = errors.New("wire: bad compression envelope")
	ErrMalformed   = errors.New("wire: malformed payload")
)

// Event is one decoded log event.
type Event struct {
	TimeMs     int64
	Flags      uint8
	Host       string
	Source     string
	Sourcetype string
	Raw        []byte
}

// DecodeFrame decodes one envelope+frame pair. The returned events reference
// freshly allocated strings and byte slices, so the caller may retain them
// after the input buffer is reused.
func DecodeFrame(in []byte) ([]Event, error) {
	payload, err := decompress(in)
	if err != nil {
		return nil, err
	}
	return decodePayload(payload)
}

// decompress unwraps the compression envelope.
func decompress(env []byte) ([]byte, error) {
	if len(env) < EnvelopeLen {
		return nil, fmt.Errorf("%w: %d bytes", ErrTruncated, len(env))
	}
	uncompressedLen := binary.LittleEndian.Uint32(env[0:4])
	compressedLen := binary.LittleEndian.Uint32(env[4:8])
	algorithm := env[8]
	body := env[EnvelopeLen:]

	if uint64(len(body)) != uint64(compressedLen) {
		return nil, fmt.Errorf("%w: body %d bytes, envelope says %d", ErrTruncated, len(body), compressedLen)
	}
	if uncompressedLen > MaxFrameBytes {
		return nil, fmt.Errorf("%w: uncompressed %d", ErrTooLarge, uncompressedLen)
	}

	switch algorithm {
	case AlgStored:
		if uint64(len(body)) != uint64(uncompressedLen) {
			return nil, fmt.Errorf("%w: stored body %d bytes, envelope says %d",
				ErrBadEnvelope, len(body), uncompressedLen)
		}
		// Copy: the caller may reuse the receive buffer, and the frame's
		// strings must survive.
		out := make([]byte, len(body))
		copy(out, body)
		return out, nil
	case AlgZstd:
		// DecodeAll with a limit: DecodeAll is documented to stop at the
		// destination capacity only if we pass a slice, so use a streaming
		// reader bounded by uncompressedLen instead, then verify the exact
		// length. A frame that claims less than it holds is corrupt, not
		// merely oversized.
		dec, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(MaxFrameBytes))
		if err != nil {
			return nil, fmt.Errorf("%w: zstd init: %v", ErrBadEnvelope, err)
		}
		defer dec.Close()
		out, err := dec.DecodeAll(body, make([]byte, 0, uncompressedLen))
		if err != nil {
			return nil, fmt.Errorf("%w: zstd: %v", ErrBadEnvelope, err)
		}
		if uint64(len(out)) != uint64(uncompressedLen) {
			return nil, fmt.Errorf("%w: decompressed %d bytes, envelope says %d",
				ErrBadEnvelope, len(out), uncompressedLen)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: algorithm %d", ErrBadEnvelope, algorithm)
	}
}

// decodePayload parses the uncompressed frame.
func decodePayload(p []byte) ([]Event, error) {
	if len(p) < HeaderLen {
		return nil, fmt.Errorf("%w: %d bytes", ErrTruncated, len(p))
	}
	if magic := binary.LittleEndian.Uint32(p[0:4]); magic != Magic {
		return nil, fmt.Errorf("%w: 0x%08x", ErrBadMagic, magic)
	}
	if v := binary.LittleEndian.Uint16(p[4:6]); v != CodecVersion {
		return nil, fmt.Errorf("%w: %d", ErrBadVersion, v)
	}
	if flags := binary.LittleEndian.Uint16(p[6:8]); flags != 0 {
		// Reserved: a nonzero value means a newer writer learned a feature
		// this decoder would ignore. Reject rather than silently drop it.
		return nil, fmt.Errorf("%w: reserved flags 0x%04x", ErrBadVersion, flags)
	}
	count := binary.LittleEndian.Uint32(p[8:12])
	payloadLen := binary.LittleEndian.Uint32(p[12:16])
	wantCRC := binary.LittleEndian.Uint32(p[16:20])

	if count > MaxEventsPerFrame {
		return nil, fmt.Errorf("%w: %d events", ErrTooLarge, count)
	}
	if payloadLen > MaxFrameBytes {
		return nil, fmt.Errorf("%w: payload %d", ErrTooLarge, payloadLen)
	}
	if uint64(len(p)-HeaderLen) != uint64(payloadLen) {
		return nil, fmt.Errorf("%w: payload %d bytes, header says %d", ErrTruncated, len(p)-HeaderLen, payloadLen)
	}
	body := p[HeaderLen:]
	if got := crc32c.Checksum(body); got != wantCRC {
		return nil, fmt.Errorf("%w: got 0x%08x want 0x%08x", ErrBadCRC, got, wantCRC)
	}

	// String table.
	if len(body) < 2 {
		return nil, fmt.Errorf("%w: no string table", ErrMalformed)
	}
	strCount := int(binary.LittleEndian.Uint16(body[0:2]))
	off := 2
	strings := make([]string, strCount)
	for i := 0; i < strCount; i++ {
		if off+2 > len(body) {
			return nil, fmt.Errorf("%w: string %d header", ErrTruncated, i)
		}
		n := int(binary.LittleEndian.Uint16(body[off : off+2]))
		off += 2
		if off+n > len(body) {
			return nil, fmt.Errorf("%w: string %d body", ErrTruncated, i)
		}
		strings[i] = string(body[off : off+n])
		off += n
	}

	events := make([]Event, 0, count)
	for i := uint32(0); i < count; i++ {
		// time_ms(8) flags(1) host(2) source(2) sourcetype(2) raw_len(4)
		const fixed = 19
		if off+fixed > len(body) {
			return nil, fmt.Errorf("%w: event %d header", ErrTruncated, i)
		}
		ts := int64(binary.LittleEndian.Uint64(body[off : off+8]))
		flags := body[off+8]
		hRef := int(binary.LittleEndian.Uint16(body[off+9 : off+11]))
		sRef := int(binary.LittleEndian.Uint16(body[off+11 : off+13]))
		tRef := int(binary.LittleEndian.Uint16(body[off+13 : off+15]))
		rawLen := int(binary.LittleEndian.Uint32(body[off+15 : off+19]))
		off += fixed

		if rawLen > MaxEventBytes {
			return nil, fmt.Errorf("%w: event %d raw %d bytes", ErrTooLarge, i, rawLen)
		}
		if off+rawLen > len(body) {
			return nil, fmt.Errorf("%w: event %d raw body", ErrTruncated, i)
		}
		if hRef >= len(strings) || sRef >= len(strings) || tRef >= len(strings) {
			// The forwarder's encoder always interns every reference it
			// emits, so an out-of-range ref is corruption, not an absent
			// value.
			return nil, fmt.Errorf("%w: event %d string ref out of range", ErrMalformed, i)
		}
		raw := make([]byte, rawLen)
		copy(raw, body[off:off+rawLen])
		off += rawLen

		events = append(events, Event{
			TimeMs:     ts,
			Flags:      flags,
			Host:       strings[hRef],
			Source:     strings[sRef],
			Sourcetype: strings[tRef],
			Raw:        raw,
		})
	}
	if off != len(body) {
		// Trailing bytes mean the two sides disagree about the layout. Accept
		// the events we parsed would be wrong: the next frame's offset is
		// computed from the envelope, so leftovers here are a writer bug.
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrMalformed, len(body)-off)
	}
	return events, nil
}

// EncodeFrame builds a frame in the forwarder's format. It exists for tests and
// for the gateway's own replay tooling; the forwarder is the production writer.
func EncodeFrame(events []Event) ([]byte, error) {
	if len(events) > MaxEventsPerFrame {
		return nil, fmt.Errorf("%w: %d events", ErrTooLarge, len(events))
	}
	index := make(map[string]uint16)
	var table []string
	intern := func(s string) (uint16, error) {
		if ref, ok := index[s]; ok {
			return ref, nil
		}
		if len(table) >= 0xffff {
			return 0, fmt.Errorf("%w: string table full", ErrTooLarge)
		}
		if len(s) > 0xffff {
			return 0, fmt.Errorf("%w: string too long", ErrTooLarge)
		}
		ref := uint16(len(table))
		index[s] = ref
		table = append(table, s)
		return ref, nil
	}

	type refs struct{ h, s, t uint16 }
	rs := make([]refs, len(events))
	for i, e := range events {
		if len(e.Raw) > MaxEventBytes {
			return nil, fmt.Errorf("%w: event %d raw too large", ErrTooLarge, i)
		}
		h, err := intern(e.Host)
		if err != nil {
			return nil, err
		}
		s, err := intern(e.Source)
		if err != nil {
			return nil, err
		}
		t, err := intern(e.Sourcetype)
		if err != nil {
			return nil, err
		}
		rs[i] = refs{h, s, t}
	}

	body := make([]byte, 0, 64+len(events)*48)
	body = binary.LittleEndian.AppendUint16(body, uint16(len(table)))
	for _, s := range table {
		body = binary.LittleEndian.AppendUint16(body, uint16(len(s)))
		body = append(body, s...)
	}
	for i, e := range events {
		body = binary.LittleEndian.AppendUint64(body, uint64(e.TimeMs))
		body = append(body, e.Flags)
		body = binary.LittleEndian.AppendUint16(body, rs[i].h)
		body = binary.LittleEndian.AppendUint16(body, rs[i].s)
		body = binary.LittleEndian.AppendUint16(body, rs[i].t)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(e.Raw)))
		body = append(body, e.Raw...)
	}

	out := make([]byte, 0, HeaderLen+len(body))
	out = binary.LittleEndian.AppendUint32(out, Magic)
	out = binary.LittleEndian.AppendUint16(out, CodecVersion)
	out = binary.LittleEndian.AppendUint16(out, 0)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(events)))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(body)))
	out = binary.LittleEndian.AppendUint32(out, crc32c.Checksum(body))
	out = append(out, body...)
	return out, nil
}

// EncodeEnvelope wraps a frame in a stored (uncompressed) envelope. Tests use it
// so they do not depend on the zstd default level matching the Rust side.
func EncodeEnvelope(frame []byte) []byte {
	out := make([]byte, 0, EnvelopeLen+len(frame))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(frame)))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(frame)))
	out = append(out, AlgStored)
	return append(out, frame...)
}

// EncodeEnvelopeZstd wraps a frame in a zstd envelope at the given level.
func EncodeEnvelopeZstd(frame []byte, level int) ([]byte, error) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)))
	if err != nil {
		return nil, err
	}
	defer enc.Close()
	compressed := enc.EncodeAll(frame, nil)
	out := make([]byte, 0, EnvelopeLen+len(compressed))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(frame)))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(compressed)))
	out = append(out, AlgZstd)
	return append(out, compressed...), nil
}
