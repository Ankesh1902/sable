package journal

import (
	"encoding/binary"
	"fmt"
	"unicode/utf8"

	"github.com/sable-oss/sable/internal/bucket/format/uvarint"
)

// EventEntry is one event as stored in a block payload (§3.3).
//
// DocID is absolute within the bucket and is assigned by the writer; the codec
// only serializes it. Host, Source and Sourcetype are indices into the block's
// local string dictionary; AbsentRef means the value is not set.
type EventEntry struct {
	TsMs        int64
	IndexTimeMs int64
	DocID       uint32
	Flags       uint8
	Host        uint16
	Source      uint16
	Sourcetype  uint16
	Raw         []byte
}

// RawEvent is the encoder's input: the same event but with metadata as strings,
// which the block dictionary interns. Keeping this distinct from EventEntry is
// deliberate — sharing one type would let a caller pass refs to the encoder and
// get silently garbage output, since a uint16 ref is also a plausible string
// index.
type RawEvent struct {
	TsMs        int64
	IndexTimeMs int64
	DocID       uint32
	Flags       uint8
	Host        string
	Source      string
	Sourcetype  string
	Raw         []byte
}

// AbsentRef is the dictionary-reference sentinel for "no value".
const AbsentRef uint16 = 0xFFFF

// eventFixedSize is the size of an event entry excluding the raw bytes.
const eventFixedSize = 31

// StringDict is the per-block deduplicating string dictionary. Refs are indices
// in insertion order. It is not the same thing as the bucket-wide fields.str
// dictionary: this one exists only so 1,000 lines from two hosts store the host
// name twice instead of 1,000 times.
type StringDict struct {
	values []string
	index  map[string]uint16
}

// NewStringDict returns an empty dictionary.
func NewStringDict() *StringDict {
	return &StringDict{index: make(map[string]uint16)}
}

// Intern adds s and returns its reference, reusing an existing entry when
// present. It returns AbsentRef for the empty string so "unset" has one
// representation. Once 65,534 distinct strings exist the dictionary is full and
// further values are refused — the writer starts a new block well before this.
func (d *StringDict) Intern(s string) uint16 {
	if s == "" {
		return AbsentRef
	}
	if ref, ok := d.index[s]; ok {
		return ref
	}
	if len(d.values) >= int(AbsentRef) {
		return AbsentRef
	}
	ref := uint16(len(d.values))
	d.values = append(d.values, s)
	d.index[s] = ref
	return ref
}

// Len returns the number of stored strings.
func (d *StringDict) Len() int { return len(d.values) }

// Lookup returns the string for ref, or "" for AbsentRef or an out-of-range
// ref. Out-of-range refs are treated as absent rather than as an error: a
// truncated dictionary must not make the whole block unreadable.
func (d *StringDict) Lookup(ref uint16) string {
	if ref == AbsentRef || int(ref) >= len(d.values) {
		return ""
	}
	return d.values[ref]
}

// EncodedLen is the size of the dictionary when serialized.
func (d *StringDict) EncodedLen() int {
	n := 0
	for _, v := range d.values {
		n += 2 + len(v)
	}
	return n
}

// Append encodes the dictionary to dst.
func (d *StringDict) Append(dst []byte) []byte {
	for _, v := range d.values {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(v)))
		dst = append(dst, v...)
	}
	return dst
}

// ParseStringDict decodes a dictionary region of exactly n bytes.
func ParseStringDict(b []byte) (*StringDict, error) {
	d := NewStringDict()
	off := 0
	for off < len(b) {
		if off+2 > len(b) {
			return nil, fmt.Errorf("%w: truncated dict length", ErrBadBlock)
		}
		l := int(binary.LittleEndian.Uint16(b[off:]))
		off += 2
		if off+l > len(b) {
			return nil, fmt.Errorf("%w: truncated dict entry", ErrBadBlock)
		}
		s := string(b[off : off+l])
		off += l
		d.values = append(d.values, s)
		d.index[s] = uint16(len(d.values) - 1)
	}
	return d, nil
}

// EncodeBlock serializes events into a block payload and returns it with the
// local dictionary that was built, so the caller can resolve the refs it just
// created.
func EncodeBlock(events []RawEvent) ([]byte, *StringDict, error) {
	if len(events) > 4096 {
		return nil, nil, fmt.Errorf("%w: %d events exceeds block cap", ErrBadBlock, len(events))
	}

	// Build the dictionary first: refs are fixed before sizing.
	d := NewStringDict()
	hosts := make([]uint16, len(events))
	sources := make([]uint16, len(events))
	sourcetypes := make([]uint16, len(events))
	for i, e := range events {
		hosts[i] = d.Intern(e.Host)
		sources[i] = d.Intern(e.Source)
		sourcetypes[i] = d.Intern(e.Sourcetype)
	}

	var eventsLen int
	for _, e := range events {
		if !utf8.Valid(e.Raw) {
			return nil, nil, fmt.Errorf("journal: event %d raw is not valid UTF-8", e.DocID)
		}
		eventsLen += eventFixedSize + len(e.Raw)
	}

	dictLen := d.EncodedLen()
	// Length varints for n_events entries.
	var varints []byte
	for _, e := range events {
		varints = uvarint.Append(varints, uint64(eventFixedSize+len(e.Raw)))
	}

	total := PayloadHeaderSize + len(varints) + eventsLen + dictLen
	buf := make([]byte, 0, total)

	var hdr [PayloadHeaderSize]byte
	h := PayloadHeader{
		NumEvents: uint16(len(events)),
		Flags:     PayloadHasEmbeddedDocIDs,
		EventsLen: uint32(eventsLen),
		DictLen:   uint32(dictLen),
	}
	h.Marshal(hdr[:])
	buf = append(buf, hdr[:]...)
	buf = append(buf, varints...)

	for i, e := range events {
		var fixed [eventFixedSize]byte
		binary.LittleEndian.PutUint64(fixed[0:], uint64(e.TsMs))
		binary.LittleEndian.PutUint64(fixed[8:], uint64(e.IndexTimeMs))
		binary.LittleEndian.PutUint32(fixed[16:], e.DocID)
		fixed[20] = e.Flags
		binary.LittleEndian.PutUint16(fixed[21:], hosts[i])
		binary.LittleEndian.PutUint16(fixed[23:], sources[i])
		binary.LittleEndian.PutUint16(fixed[25:], sourcetypes[i])
		binary.LittleEndian.PutUint32(fixed[27:], uint32(len(e.Raw)))
		// flags bit1 (has_raw) is derived, not stored, so a writer cannot
		// disagree with the length field.
		buf = append(buf, fixed[:]...)
		buf = append(buf, e.Raw...)
	}
	buf = d.Append(buf)
	if len(buf) != total {
		return nil, nil, fmt.Errorf("journal: internal size mismatch %d != %d", len(buf), total)
	}
	return buf, d, nil
}

// DecodeBlock parses a decompressed block payload. The returned dictionary must
// be used to resolve entry Host/Source/Sourcetype refs.
//
// It validates every offset it uses and never trusts a length from the file, so
// a corrupted payload produces an error rather than a panic or a huge
// allocation.
func DecodeBlock(payload []byte) ([]EventEntry, *StringDict, error) {
	h, err := ParsePayloadHeader(payload)
	if err != nil {
		return nil, nil, err
	}
	off := PayloadHeaderSize

	// Length varints: n_events of them.
	lens := make([]uint32, h.NumEvents)
	for i := range lens {
		v, n, err := uvarint.Decode(payload[off:])
		if err != nil {
			return nil, nil, fmt.Errorf("%w: event length %d: %v", ErrBadBlock, i, err)
		}
		if v > MaxBlockUncompressed {
			return nil, nil, fmt.Errorf("%w: event length %d exceeds cap", ErrBadBlock, v)
		}
		lens[i] = uint32(v)
		off += n
	}

	bodyEnd := off + int(h.EventsLen)
	if bodyEnd > len(payload) {
		return nil, nil, fmt.Errorf("%w: events region exceeds payload", ErrBadBlock)
	}
	dictStart := bodyEnd
	dictEnd := dictStart + int(h.DictLen)
	if dictEnd > len(payload) {
		return nil, nil, fmt.Errorf("%w: dictionary region exceeds payload", ErrBadBlock)
	}

	entries := make([]EventEntry, h.NumEvents)
	for i := range entries {
		if off+eventFixedSize > bodyEnd {
			return nil, nil, fmt.Errorf("%w: truncated event header %d", ErrBadBlock, i)
		}
		e := &entries[i]
		e.TsMs = int64(binary.LittleEndian.Uint64(payload[off:]))
		e.IndexTimeMs = int64(binary.LittleEndian.Uint64(payload[off+8:]))
		e.DocID = binary.LittleEndian.Uint32(payload[off+16:])
		e.Flags = payload[off+20]
		e.Host = binary.LittleEndian.Uint16(payload[off+21:])
		e.Source = binary.LittleEndian.Uint16(payload[off+23:])
		e.Sourcetype = binary.LittleEndian.Uint16(payload[off+25:])
		rawLen := binary.LittleEndian.Uint32(payload[off+27:])
		off += eventFixedSize

		// The length table stores the total entry length (fixed header plus
		// raw bytes), which is what a scanning reader needs to walk the
		// region without parsing each entry. The per-entry raw length is
		// derived from it here and cross-checked against the in-entry field,
		// so a block whose two length sources disagree is rejected instead of
		// silently mis-sliced.
		if lens[i] < eventFixedSize {
			return nil, nil, fmt.Errorf("%w: event %d length %d is shorter than its fixed header",
				ErrBadBlock, i, lens[i])
		}
		if want := lens[i] - eventFixedSize; rawLen != want {
			return nil, nil, fmt.Errorf("%w: event %d raw length %d disagrees with length table %d",
				ErrBadBlock, i, rawLen, want)
		}
		if off+int(rawLen) > bodyEnd {
			return nil, nil, fmt.Errorf("%w: truncated event body %d", ErrBadBlock, i)
		}
		// Copy the raw text: the caller decodes out of a cached block buffer
		// for many queries, and an aliased slice would pin the whole block or
		// be corrupted by buffer reuse.
		e.Raw = make([]byte, rawLen)
		copy(e.Raw, payload[off:off+int(rawLen)])
		if rawLen > 0 {
			e.Flags |= EventHasRaw
		} else {
			e.Flags &^= EventHasRaw
		}
		off += int(rawLen)
	}
	if off != bodyEnd {
		return nil, nil, fmt.Errorf("%w: %d unaccounted bytes in events region", ErrBadBlock, bodyEnd-off)
	}

	d, err := ParseStringDict(payload[dictStart:dictEnd])
	if err != nil {
		return nil, nil, err
	}
	return entries, d, nil
}
