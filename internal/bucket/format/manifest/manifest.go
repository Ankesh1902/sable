// Package manifest defines the bucket manifest — the commit point of the whole
// storage format (docs/phase1/02-storage-format.md §2).
//
// The manifest is written last and atomically. A directory with a manifest is a
// sealed bucket; a directory without one is garbage. Everything the catalog and
// the reader need to trust a bucket lives here: the file list with per-file
// SHA-256, the canonical content hash used for the path and the CAS, and the
// textnorm version that decides whether postings may be trusted.
package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Magic is the format magic in every manifest.
const Magic = "SBLB"

// Major is the compatible-format version. A reader must refuse any other major.
const Major = 1

// Minor is the additive-feature version. Readers ignore unknown fields, so a
// higher minor is readable.
const Minor = 0

// State values for Manifest.State.
const (
	StateHot     = "hot"
	StateWarm    = "warm"
	StateCold    = "cold"
	StateFrozen  = "frozen"
	StateCorrupt = "corrupt"
)

// Lineage operation values.
const (
	OpIngest  = "ingest"
	OpMerge   = "merge"
	OpSplit   = "split"
	OpRestore = "restore"
)

// ErrUnsupportedFormat means the manifest came from an incompatible version.
var ErrUnsupportedFormat = errors.New("manifest: unsupported format version")

// ErrInvalid means the manifest is internally inconsistent. It is deliberately
// distinct from a hash mismatch: an inconsistent manifest is a writer bug,
// while a hash mismatch is corruption or tampering.
var ErrInvalid = errors.New("manifest: invalid")

// Format identifies the on-disk format version.
type Format struct {
	Magic string `json:"magic"`
	Major int    `json:"major"`
	Minor int    `json:"minor"`
}

// TimeRange is the inclusive span of event times in the bucket.
type TimeRange struct {
	MinMs int64 `json:"min_ms"`
	MaxMs int64 `json:"max_ms"`
}

// Codec describes the compression used for journal blocks.
type Codec struct {
	Name   string `json:"name"`
	Level  int    `json:"level"`
	DictID uint64 `json:"dict_id"`
}

// File is one entry in the bucket's file list.
//
// Blocks is optional: it is only meaningful for journal.jrnl, and 0 elsewhere.
type File struct {
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
	Blocks int64  `json:"blocks,omitempty"`
	SHA256 string `json:"sha256"`
}

// Segment is a column segment directory entry.
type Segment struct {
	Field    string `json:"field"`
	StartDoc uint32 `json:"start_doc"`
	NumDocs  uint32 `json:"num_docs"`
	Enc      string `json:"enc"`
}

// BloomParams records the bloom geometry so a reader can address blocks without
// re-deriving them.
type BloomParams struct {
	K          uint32 `json:"kp"`
	BlockDocs  uint32 `json:"block_docs"`
	NumBlocks  uint64 `json:"num_blocks"`
	Hash       string `json:"hash"`
	BitsPerKey uint32 `json:"bits_per_key,omitempty"`
}

// Replication records where copies live.
type Replication struct {
	RF     int      `json:"rf"`
	SF     int      `json:"sf"`
	Copies []string `json:"copies"`
}

// Lineage records how the bucket was produced.
type Lineage struct {
	Parents []string `json:"parents"`
	Op      string   `json:"op"`
}

// Signature is optional tamper evidence over ContentHash.
type Signature struct {
	Alg   string `json:"alg"`
	KeyID string `json:"key_id"`
	Sig   string `json:"sig"`
}

// DocIDRange is the span of absolute doc ids in the bucket.
type DocIDRange struct {
	First uint32 `json:"first"`
	Last  uint32 `json:"last"`
}

// Manifest is the authoritative bucket metadata.
//
// Field order here does not affect the hash: ContentHash marshals a canonical
// copy with sorted keys.
type Manifest struct {
	Format        Format      `json:"format"`
	BucketID      string      `json:"bucket_id"`
	TenantID      string      `json:"tenant_id"`
	Index         string      `json:"index"`
	State         string      `json:"state"`
	CreatedAt     string      `json:"created_at"`
	SealedAt      string      `json:"sealed_at,omitempty"`
	TimeRange     TimeRange   `json:"time_range"`
	DocCount      uint32      `json:"doc_count"`
	DeletedCount  uint32      `json:"deleted_count"`
	RawBytes      int64       `json:"raw_bytes"`
	StoredBytes   int64       `json:"stored_bytes"`
	Codec         Codec       `json:"codec"`
	Files         []File      `json:"files"`
	Sourcetypes   []string    `json:"sourcetypes"`
	Hosts         []string    `json:"hosts"`
	Sources       []string    `json:"sources"`
	IndexedFields []string    `json:"indexed_fields"`
	EventIDRange  DocIDRange  `json:"event_id_range"`
	DocIDEncoding string      `json:"doc_id_encoding"`
	Segments      []Segment   `json:"segments,omitempty"`
	Bloom         BloomParams `json:"bloom"`
	Replication   Replication `json:"replication"`
	Lineage       *Lineage    `json:"lineage,omitempty"`
	ContentHash   string      `json:"content_hash"`
	ManifestEpoch uint64      `json:"manifest_epoch"`
	Signature     *Signature  `json:"signature,omitempty"`
	TextnormVer   int         `json:"textnorm_version"`
}

// ComputeHash returns the canonical content hash, as "sha256:<hex>".
//
// The spec requires sorted keys and 2-space indent. encoding/json sorts map keys
// but emits struct fields in declaration order, so hashing the struct directly
// would make the value depend on this file's field order — a refactor would
// silently invalidate every stored hash. Marshalling through map[string]any
// gives true key sorting.
func (m *Manifest) ComputeHash() (string, error) {
	raw, err := m.canonicalBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func (m *Manifest) canonicalBytes() ([]byte, error) {
	// The signature covers ContentHash, so including it in the hash input
	// would be circular. Dropping it also means signing a bucket does not
	// change its content hash, which keeps the bucket path stable.
	clone := *m
	clone.ContentHash = ""
	clone.Signature = nil
	// Round-trip through a generic map so keys are sorted lexicographically at
	// every level, independent of struct declaration order.
	plain, err := json.Marshal(&clone)
	if err != nil {
		return nil, fmt.Errorf("manifest: canonical marshal: %w", err)
	}
	var tree any
	dec := json.NewDecoder(bytes.NewReader(plain))
	dec.UseNumber()
	if err := dec.Decode(&tree); err != nil {
		return nil, fmt.Errorf("manifest: canonical decode: %w", err)
	}
	// Drop the cleared fields from the tree entirely rather than emitting them
	// as "". The spec's canonical form has no content_hash key at all, so that
	// a verifier rebuilding the hash cannot confuse an empty value with an
	// absent one.
	if obj, ok := tree.(map[string]any); ok {
		delete(obj, "content_hash")
		delete(obj, "signature")
	}
	return marshalSorted(tree)
}

// marshalSorted emits JSON with object keys sorted at every depth and two-space
// indentation, matching the spec's canonical form.
func marshalSorted(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeSorted(&buf, v, 0); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeSorted(buf *bytes.Buffer, v any, depth int) error {
	switch t := v.(type) {
	case map[string]any:
		if len(t) == 0 {
			buf.WriteString("{}")
			return nil
		}
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteString("{\n")
		for i, k := range keys {
			writeIndent(buf, depth+1)
			kb, err := json.Marshal(k)
			if err != nil {
				return err
			}
			buf.Write(kb)
			buf.WriteString(": ")
			if err := writeSorted(buf, t[k], depth+1); err != nil {
				return err
			}
			if i < len(keys)-1 {
				buf.WriteByte(',')
			}
			buf.WriteByte('\n')
		}
		writeIndent(buf, depth)
		buf.WriteByte('}')
		return nil
	case []any:
		if len(t) == 0 {
			buf.WriteString("[]")
			return nil
		}
		buf.WriteString("[\n")
		for i, e := range t {
			writeIndent(buf, depth+1)
			if err := writeSorted(buf, e, depth+1); err != nil {
				return err
			}
			if i < len(t)-1 {
				buf.WriteByte(',')
			}
			buf.WriteByte('\n')
		}
		writeIndent(buf, depth)
		buf.WriteByte(']')
		return nil
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return err
		}
		buf.Write(b)
		return nil
	}
}

func writeIndent(buf *bytes.Buffer, depth int) {
	for i := 0; i < depth; i++ {
		buf.WriteString("  ")
	}
}

// Verify recomputes the content hash and compares it with the stored value.
func (m *Manifest) Verify() error {
	if m.ContentHash == "" {
		return fmt.Errorf("%w: content_hash is empty", ErrInvalid)
	}
	got, err := m.ComputeHash()
	if err != nil {
		return err
	}
	if got != m.ContentHash {
		return fmt.Errorf("%w: content_hash %s does not match computed %s", ErrInvalid, m.ContentHash, got)
	}
	return nil
}

// Seal finalizes the manifest: it computes the content hash and validates the
// result. The caller writes Files and all other metadata first.
func (m *Manifest) Seal() error {
	m.Format = Format{Magic: Magic, Major: Major, Minor: Minor}
	h, err := m.ComputeHash()
	if err != nil {
		return err
	}
	m.ContentHash = h
	return m.Validate()
}

// Validate checks internal consistency. It does not re-hash (see Verify) so a
// hot manifest being updated in place can be checked cheaply.
func (m *Manifest) Validate() error {
	if m.Format.Magic != Magic {
		return fmt.Errorf("%w: magic %q", ErrUnsupportedFormat, m.Format.Magic)
	}
	if m.Format.Major != Major {
		return fmt.Errorf("%w: major %d", ErrUnsupportedFormat, m.Format.Major)
	}
	if m.BucketID == "" || m.Index == "" {
		return fmt.Errorf("%w: bucket_id and index are required", ErrInvalid)
	}
	switch m.State {
	case StateHot, StateWarm, StateCold, StateFrozen, StateCorrupt:
	default:
		return fmt.Errorf("%w: unknown state %q", ErrInvalid, m.State)
	}
	if m.DocIDEncoding != "" && m.DocIDEncoding != "blocked_u32" {
		return fmt.Errorf("%w: unknown doc_id_encoding %q", ErrInvalid, m.DocIDEncoding)
	}
	if m.DocCount > 0 {
		if m.EventIDRange.First > m.EventIDRange.Last {
			return fmt.Errorf("%w: event_id_range %d..%d is inverted", ErrInvalid,
				m.EventIDRange.First, m.EventIDRange.Last)
		}
		if span := uint64(m.EventIDRange.Last) - uint64(m.EventIDRange.First) + 1; span != uint64(m.DocCount) {
			return fmt.Errorf("%w: doc_count %d does not match event_id_range span %d",
				ErrInvalid, m.DocCount, span)
		}
		if m.TimeRange.MinMs > m.TimeRange.MaxMs {
			return fmt.Errorf("%w: time_range %d..%d is inverted", ErrInvalid,
				m.TimeRange.MinMs, m.TimeRange.MaxMs)
		}
	}

	// File names must be unique and relative: a manifest that names ../ or an
	// absolute path would let a malicious bucket read outside its directory.
	seen := make(map[string]struct{}, len(m.Files))
	for i, f := range m.Files {
		if f.Name == "" {
			return fmt.Errorf("%w: files[%d] has no name", ErrInvalid, i)
		}
		if strings.ContainsAny(f.Name, `/\\`) || f.Name == "." || f.Name == ".." {
			return fmt.Errorf("%w: files[%d] name %q is not a plain filename", ErrInvalid, i, f.Name)
		}
		if _, dup := seen[f.Name]; dup {
			return fmt.Errorf("%w: duplicate file %q", ErrInvalid, f.Name)
		}
		seen[f.Name] = struct{}{}
		if f.SHA256 != "" && len(f.SHA256) != 64 {
			return fmt.Errorf("%w: files[%d] sha256 is not 64 hex chars", ErrInvalid, i)
		}
	}

	if err := m.validateCRCRelation(); err != nil {
		return err
	}
	if m.Replication.RF > 0 && m.Replication.SF > m.Replication.RF {
		return fmt.Errorf("%w: sf %d exceeds rf %d", ErrInvalid, m.Replication.SF, m.Replication.RF)
	}
	if m.Replication.RF > 0 && len(m.Replication.Copies) > m.Replication.RF {
		return fmt.Errorf("%w: %d copies recorded but rf is %d",
			ErrInvalid, len(m.Replication.Copies), m.Replication.RF)
	}
	if m.Lineage != nil {
		switch m.Lineage.Op {
		case OpIngest, OpMerge, OpSplit, OpRestore:
		default:
			return fmt.Errorf("%w: unknown lineage op %q", ErrInvalid, m.Lineage.Op)
		}
		if (m.Lineage.Op == OpMerge || m.Lineage.Op == OpSplit) && len(m.Lineage.Parents) == 0 {
			return fmt.Errorf("%w: %s lineage has no parents", ErrInvalid, m.Lineage.Op)
		}
	}
	return nil
}

// validateCRCRelation enforces integrity rule 4: the CRC table is exactly four
// bytes per journal block. A mismatch means the reader would mis-attribute a
// checksum to the wrong block, which turns a single corrupt block into a
// cascade of false failures.
func (m *Manifest) validateCRCRelation() error {
	var journalBlocks int64 = -1
	var crcFound bool
	for _, f := range m.Files {
		switch f.Name {
		case "journal.jrnl":
			journalBlocks = f.Blocks
		case "journal.jrnl.crc":
			crcFound = true
			if f.Bytes%4 != 0 {
				return fmt.Errorf("%w: journal.jrnl.crc is %d bytes, not a multiple of 4", ErrInvalid, f.Bytes)
			}
			if journalBlocks >= 0 && f.Bytes/4 != journalBlocks {
				return fmt.Errorf("%w: journal.jrnl.crc holds %d checksums for %d blocks",
					ErrInvalid, f.Bytes/4, journalBlocks)
			}
		}
	}
	if journalBlocks > 0 && !crcFound {
		return fmt.Errorf("%w: journal has %d blocks but no journal.jrnl.crc", ErrInvalid, journalBlocks)
	}
	return nil
}

// Marshal serializes the manifest as stored on disk: two-space indent, sorted
// keys, trailing newline. Sorting makes the file diffable and reproducible.
func (m *Manifest) Marshal() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	plain, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("manifest: marshal: %w", err)
	}
	var tree any
	dec := json.NewDecoder(bytes.NewReader(plain))
	dec.UseNumber()
	if err := dec.Decode(&tree); err != nil {
		return nil, fmt.Errorf("manifest: decode: %w", err)
	}
	raw, err := marshalSorted(tree)
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// Unmarshal parses a manifest from disk and validates it. It does not verify the
// content hash; use Verify for that, because a hot bucket legitimately edits
// the manifest between epochs.
func Unmarshal(b []byte) (*Manifest, error) {
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(b))
	// Unknown fields are ignored by design (§12): a newer writer may add
	// fields and an older reader must still serve the bucket.
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("manifest: parse: %w", err)
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

// HashPathComponent returns the 8-hex-character fragment used in bucket
// directory names. It is derived from ContentHash so a bucket's path can be
// checked by eye against its manifest.
func (m *Manifest) HashPathComponent() (string, error) {
	h := m.ContentHash
	if h == "" {
		var err error
		h, err = m.ComputeHash()
		if err != nil {
			return "", err
		}
	}
	h = strings.TrimPrefix(h, "sha256:")
	if len(h) < 8 {
		return "", fmt.Errorf("%w: content hash too short", ErrInvalid)
	}
	return h[:8], nil
}

// FileByName returns the file entry with the given name.
func (m *Manifest) FileByName(name string) (File, bool) {
	for _, f := range m.Files {
		if f.Name == name {
			return f, true
		}
	}
	return File{}, false
}
