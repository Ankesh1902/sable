package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/sable-oss/sable/internal/bucket/format/crc32c"
)

func sampleEvents(n int) []Event {
	out := make([]Event, n)
	for i := range out {
		out[i] = Event{
			TimeMs:     int64(1740787200000 + i*1000),
			Host:       "web-01",
			Source:     "/var/log/nginx/access.log",
			Sourcetype: "access_combined",
			Raw:        []byte("10.0.0.1 - - [01/Mar/2025:00:00:00 +0000] \"GET / HTTP/1.1\" 200 1"),
		}
	}
	return out
}

func TestRoundTripStored(t *testing.T) {
	events := sampleEvents(5)
	events[1].Host = "web-02"
	events[2].Flags = 0x02
	events[4].Raw = []byte("a different event")

	frame, err := EncodeFrame(events)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	got, err := DecodeFrame(EncodeEnvelope(frame))
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if len(got) != len(events) {
		t.Fatalf("decoded %d events, want %d", len(got), len(events))
	}
	for i := range events {
		if got[i].TimeMs != events[i].TimeMs ||
			got[i].Host != events[i].Host ||
			got[i].Source != events[i].Source ||
			got[i].Sourcetype != events[i].Sourcetype ||
			got[i].Flags != events[i].Flags ||
			!bytes.Equal(got[i].Raw, events[i].Raw) {
			t.Fatalf("event %d: got %+v want %+v", i, got[i], events[i])
		}
	}
}

func TestRoundTripZstd(t *testing.T) {
	events := sampleEvents(200)
	frame, err := EncodeFrame(events)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	env, err := EncodeEnvelopeZstd(frame, 3)
	if err != nil {
		t.Fatalf("EncodeEnvelopeZstd: %v", err)
	}
	if len(env) >= len(EncodeEnvelope(frame)) {
		t.Fatalf("zstd envelope (%d) is not smaller than stored (%d) for repetitive input",
			len(env), len(EncodeEnvelope(frame)))
	}
	got, err := DecodeFrame(env)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if len(got) != len(events) {
		t.Fatalf("decoded %d events, want %d", len(got), len(events))
	}
	if !bytes.Equal(got[199].Raw, events[199].Raw) {
		t.Fatal("last event raw differs after zstd round trip")
	}
}

// TestGoldenFrame pins the exact byte layout to a hand-built vector. The values
// here were written out by hand from the layout documented in
// agent/crates/fwd-core/src/codec.rs, not produced by EncodeFrame: that is what
// makes this a cross-language check rather than a self-consistency check. If the
// Rust encoder changes, this test must be updated deliberately.
func TestGoldenFrame(t *testing.T) {
	// One string table entry set: host "h", source "s", sourcetype "t".
	// One event: time 1, flags 0, raw "xy".
	body := []byte{}
	body = binary.LittleEndian.AppendUint16(body, 3) // string_count = 3
	for _, s := range []string{"h", "s", "t"} {
		body = binary.LittleEndian.AppendUint16(body, uint16(len(s)))
		body = append(body, s...)
	}
	body = binary.LittleEndian.AppendUint64(body, 1) // time_ms
	body = append(body, 0)                           // flags
	body = binary.LittleEndian.AppendUint16(body, 0) // host ref
	body = binary.LittleEndian.AppendUint16(body, 1) // source ref
	body = binary.LittleEndian.AppendUint16(body, 2) // sourcetype ref
	body = binary.LittleEndian.AppendUint32(body, 2) // raw_len
	body = append(body, 'x', 'y')

	frame := []byte{}
	frame = binary.LittleEndian.AppendUint32(frame, Magic)
	frame = binary.LittleEndian.AppendUint16(frame, CodecVersion)
	frame = binary.LittleEndian.AppendUint16(frame, 0)
	frame = binary.LittleEndian.AppendUint32(frame, 1)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(body)))
	frame = binary.LittleEndian.AppendUint32(frame, crc32c.Checksum(body))
	frame = append(frame, body...)

	// Stored envelope.
	env := []byte{}
	env = binary.LittleEndian.AppendUint32(env, uint32(len(frame)))
	env = binary.LittleEndian.AppendUint32(env, uint32(len(frame)))
	env = append(env, AlgStored)
	env = append(env, frame...)

	// The magic must read as 'S' 'B' 'L' 'F' in wire order.
	if !bytes.Equal(env[EnvelopeLen:EnvelopeLen+4], []byte("SBLF")) {
		t.Fatalf("frame magic on the wire is %q, want \"SBLF\"", env[EnvelopeLen:EnvelopeLen+4])
	}

	got, err := DecodeFrame(env)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("decoded %d events, want 1", len(got))
	}
	e := got[0]
	if e.TimeMs != 1 || e.Host != "h" || e.Source != "s" || e.Sourcetype != "t" || string(e.Raw) != "xy" {
		t.Fatalf("golden frame decoded as %+v", e)
	}
}

func TestRejectsCorruptPayloadCRC(t *testing.T) {
	frame, err := EncodeFrame(sampleEvents(3))
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	env := EncodeEnvelope(frame)
	// Flip a byte inside the payload, which leaves the CRC stale.
	env[EnvelopeLen+HeaderLen+3] ^= 0x40
	if _, err := DecodeFrame(env); !errors.Is(err, ErrBadCRC) {
		t.Fatalf("got %v, want ErrBadCRC", err)
	}
}

func TestRejectsTruncatedBody(t *testing.T) {
	frame, err := EncodeFrame(sampleEvents(3))
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	env := EncodeEnvelope(frame)
	// Drop the last byte of the payload; the envelope still claims the full
	// compressed length.
	if _, err := DecodeFrame(env[:len(env)-1]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want ErrTruncated", err)
	}
}

func TestRejectsBadMagic(t *testing.T) {
	frame, _ := EncodeFrame(sampleEvents(1))
	env := EncodeEnvelope(frame)
	env[EnvelopeLen] = 'X'
	if _, err := DecodeFrame(env); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("got %v, want ErrBadMagic", err)
	}
}

func TestRejectsBadVersion(t *testing.T) {
	frame, _ := EncodeFrame(sampleEvents(1))
	env := EncodeEnvelope(frame)
	binary.LittleEndian.PutUint16(env[EnvelopeLen+4:], CodecVersion+1)
	// The CRC covers the payload, not the header, so bumping the version alone
	// is still a well-formed frame whose version we refuse.
	if _, err := DecodeFrame(env); !errors.Is(err, ErrBadVersion) {
		t.Fatalf("got %v, want ErrBadVersion", err)
	}
}

func TestRejectsUnknownAlgorithm(t *testing.T) {
	frame, _ := EncodeFrame(sampleEvents(1))
	env := EncodeEnvelope(frame)
	env[8] = 9
	if _, err := DecodeFrame(env); !errors.Is(err, ErrBadEnvelope) {
		t.Fatalf("got %v, want ErrBadEnvelope", err)
	}
}

func TestRejectsOversizedClaim(t *testing.T) {
	frame, _ := EncodeFrame(sampleEvents(1))
	env := EncodeEnvelope(frame)
	// Claim 1 GiB uncompressed. The decoder must refuse before allocating.
	binary.LittleEndian.PutUint32(env[0:], 1<<30)
	if _, err := DecodeFrame(env); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v, want ErrTooLarge", err)
	}
}

func TestRejectsOutOfRangeStringRef(t *testing.T) {
	body := []byte{}
	body = binary.LittleEndian.AppendUint16(body, 1)
	body = binary.LittleEndian.AppendUint16(body, 1)
	body = append(body, 'h')
	body = binary.LittleEndian.AppendUint64(body, 0)
	body = append(body, 0)
	body = binary.LittleEndian.AppendUint16(body, 7) // out of range: only 1 string
	body = binary.LittleEndian.AppendUint16(body, 0)
	body = binary.LittleEndian.AppendUint16(body, 0)
	body = binary.LittleEndian.AppendUint32(body, 0)

	frame := []byte{}
	frame = binary.LittleEndian.AppendUint32(frame, Magic)
	frame = binary.LittleEndian.AppendUint16(frame, CodecVersion)
	frame = binary.LittleEndian.AppendUint16(frame, 0)
	frame = binary.LittleEndian.AppendUint32(frame, 1)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(body)))
	frame = binary.LittleEndian.AppendUint32(frame, crc32c.Checksum(body))
	frame = append(frame, body...)

	if _, err := DecodeFrame(EncodeEnvelope(frame)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("got %v, want ErrMalformed", err)
	}
}

func TestRejectsTrailingBytes(t *testing.T) {
	frame, _ := EncodeFrame(sampleEvents(2))
	bodyLen := binary.LittleEndian.Uint32(frame[12:16])
	// Append a byte and extend payload_len so the CRC covers it too: this is
	// the shape of a two-writer disagreement, where both length fields agree
	// but the events do not consume the payload.
	extended := append(append([]byte{}, frame...), 0x00)
	binary.LittleEndian.PutUint32(extended[12:], bodyLen+1)
	body := extended[HeaderLen:]
	binary.LittleEndian.PutUint32(extended[16:], crc32c.Checksum(body))
	if _, err := DecodeFrame(EncodeEnvelope(extended)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("got %v, want ErrMalformed", err)
	}
}

// FuzzDecodeFrame asserts the decoder never panics and never allocates from a
// claimed length. A crash here is a remote denial of service on the gateway.
func FuzzDecodeFrame(f *testing.F) {
	seed, _ := EncodeFrame(sampleEvents(2))
	f.Add(EncodeEnvelope(seed))
	f.Add([]byte{})
	f.Add(make([]byte, EnvelopeLen))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeFrame(data)
	})
}
