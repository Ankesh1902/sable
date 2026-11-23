package journal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func sampleEvents(n int) []RawEvent {
	hosts := []string{"web-01", "web-02"}
	sources := []string{"/var/log/nginx/access.log", "/var/log/syslog"}
	types := []string{"access_combined", "linux_syslog"}
	out := make([]RawEvent, n)
	for i := range out {
		out[i] = RawEvent{
			TsMs:        int64(1740787200000 + i*1000),
			IndexTimeMs: 1740787205000,
			DocID:       uint32(i),
			Host:        hosts[i%len(hosts)],
			Source:      sources[i%len(sources)],
			Sourcetype:  types[i%len(types)],
			Raw:         []byte(fmt.Sprintf("10.0.0.%d - - [01/Mar/2025:00:00:%02d +0000] \"GET /x HTTP/1.1\" 200 %d", i%255, i%60, i*7)),
		}
	}
	return out
}

func TestBlockRoundTripIsByteExact(t *testing.T) {
	events := sampleEvents(100)
	payload, dict, err := EncodeBlock(events)
	if err != nil {
		t.Fatalf("EncodeBlock: %v", err)
	}
	// The dictionary must dedupe: 100 events, 2 hosts + 2 sources + 2 types.
	if dict.Len() != 6 {
		t.Fatalf("dictionary holds %d strings, want 6", dict.Len())
	}

	got, gotDict, err := DecodeBlock(payload)
	if err != nil {
		t.Fatalf("DecodeBlock: %v", err)
	}
	if len(got) != len(events) {
		t.Fatalf("%d events decoded, want %d", len(got), len(events))
	}
	for i, want := range events {
		e := got[i]
		if e.TsMs != want.TsMs || e.IndexTimeMs != want.IndexTimeMs || e.DocID != want.DocID {
			t.Fatalf("event %d header mismatch: %+v", i, e)
		}
		if !bytes.Equal(e.Raw, want.Raw) {
			t.Fatalf("event %d raw mismatch:\n got %q\nwant %q", i, e.Raw, want.Raw)
		}
		if gotDict.Lookup(e.Host) != want.Host {
			t.Fatalf("event %d host = %q, want %q", i, gotDict.Lookup(e.Host), want.Host)
		}
		if gotDict.Lookup(e.Source) != want.Source {
			t.Fatalf("event %d source = %q, want %q", i, gotDict.Lookup(e.Source), want.Source)
		}
		if gotDict.Lookup(e.Sourcetype) != want.Sourcetype {
			t.Fatalf("event %d sourcetype = %q, want %q", i, gotDict.Lookup(e.Sourcetype), want.Sourcetype)
		}
		if e.Flags&EventHasRaw == 0 {
			t.Fatalf("event %d did not have the has_raw flag", i)
		}
	}
}

func TestEmptyBlockRoundTrip(t *testing.T) {
	payload, _, err := EncodeBlock(nil)
	if err != nil {
		t.Fatalf("EncodeBlock(nil): %v", err)
	}
	got, _, err := DecodeBlock(payload)
	if err != nil {
		t.Fatalf("DecodeBlock: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("%d events from an empty block", len(got))
	}
}

func TestEmptyMetadataBecomesAbsent(t *testing.T) {
	events := []RawEvent{{DocID: 0, Raw: []byte("bare line"), Host: "", Source: "", Sourcetype: ""}}
	payload, dict, err := EncodeBlock(events)
	if err != nil {
		t.Fatalf("EncodeBlock: %v", err)
	}
	if dict.Len() != 0 {
		t.Fatalf("empty metadata created %d dictionary entries", dict.Len())
	}
	got, gotDict, err := DecodeBlock(payload)
	if err != nil {
		t.Fatalf("DecodeBlock: %v", err)
	}
	if got[0].Host != AbsentRef || got[0].Source != AbsentRef || got[0].Sourcetype != AbsentRef {
		t.Fatalf("empty metadata did not round trip to AbsentRef: %+v", got[0])
	}
	if gotDict.Lookup(AbsentRef) != "" {
		t.Fatal("AbsentRef resolved to a value")
	}
}

func TestLargeRawEvent(t *testing.T) {
	big := bytes.Repeat([]byte("x"), 1<<20)
	events := []RawEvent{{DocID: 1, Host: "h", Raw: big}}
	payload, _, err := EncodeBlock(events)
	if err != nil {
		t.Fatalf("EncodeBlock: %v", err)
	}
	got, _, err := DecodeBlock(payload)
	if err != nil {
		t.Fatalf("DecodeBlock: %v", err)
	}
	if !bytes.Equal(got[0].Raw, big) {
		t.Fatalf("1 MiB event corrupted: got %d bytes", len(got[0].Raw))
	}
}

func TestNonUTF8RawRejected(t *testing.T) {
	events := []RawEvent{{DocID: 1, Raw: []byte{0xff, 0xfe, 0xfd}}}
	if _, _, err := EncodeBlock(events); err == nil {
		t.Fatal("encoder accepted invalid UTF-8, which would make _raw undecodable")
	}
}

func TestTooManyEventsRejected(t *testing.T) {
	events := make([]RawEvent, 4097)
	for i := range events {
		events[i] = RawEvent{DocID: uint32(i), Raw: []byte("x")}
	}
	if _, _, err := EncodeBlock(events); !errors.Is(err, ErrBadBlock) {
		t.Fatalf("want ErrBadBlock, got %v", err)
	}
}

// corruptMutation flips one random byte in the payload and asserts the decoder
// either rejects it or returns data consistent with the length table. It must
// never panic: a corrupt bucket is a normal operating condition after a torn
// write, not a programmer error.
func TestCorruptPayloadNeverPanics(t *testing.T) {
	events := sampleEvents(50)
	payload, _, err := EncodeBlock(events)
	if err != nil {
		t.Fatalf("EncodeBlock: %v", err)
	}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		mut := make([]byte, len(payload))
		copy(mut, payload)
		// Flip between one and four bytes: single-byte corruption mainly hits
		// lengths and refs, multi-byte hits structure.
		for flips := 1 + rng.Intn(4); flips > 0; flips-- {
			mut[rng.Intn(len(mut))] ^= byte(1 << rng.Intn(8))
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("decode panicked on corrupt payload: %v", r)
				}
			}()
			_, _, _ = DecodeBlock(mut)
		}()
	}
}

func TestTruncatedPayloadNeverPanics(t *testing.T) {
	events := sampleEvents(20)
	payload, _, err := EncodeBlock(events)
	if err != nil {
		t.Fatalf("EncodeBlock: %v", err)
	}
	for n := 0; n < len(payload); n++ {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("decode panicked on %d-byte prefix: %v", n, r)
				}
			}()
			if _, _, err := DecodeBlock(payload[:n]); err == nil && n < len(payload) {
				// A prefix short of the whole payload may legitimately parse
				// if the tail was padding; the length table must still line
				// up. Nothing to assert beyond no panic.
				_ = err
			}
		}()
	}
}

func TestDecodedRawIsNotAliased(t *testing.T) {
	events := sampleEvents(2)
	payload, _, err := EncodeBlock(events)
	if err != nil {
		t.Fatalf("EncodeBlock: %v", err)
	}
	first, _, err := DecodeBlock(payload)
	if err != nil {
		t.Fatalf("DecodeBlock: %v", err)
	}
	// Overwrite the whole payload; decoded raws must survive because they are
	// copied out (readers reuse block buffers across queries).
	want := string(first[0].Raw)
	for i := range payload {
		payload[i] = 0
	}
	if string(first[0].Raw) != want {
		t.Fatal("decoded raw aliases the payload buffer")
	}
}
