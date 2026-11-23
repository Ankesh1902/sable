package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func validManifest() *Manifest {
	return &Manifest{
		Format:      Format{Magic: Magic, Major: Major, Minor: Minor},
		BucketID:    "b_main_20250301T000000Z_0000000042_9f3a1c22",
		TenantID:    "t_acme",
		Index:       "main",
		State:       StateWarm,
		CreatedAt:   "2025-03-01T00:00:03.114Z",
		SealedAt:    "2025-03-01T00:30:00.000Z",
		TimeRange:   TimeRange{MinMs: 1740787200000, MaxMs: 1740788999999},
		DocCount:    10,
		RawBytes:    1520,
		StoredBytes: 380,
		Codec:       Codec{Name: "zstd", Level: 3},
		Files: []File{
			{Name: "journal.jrnl", Bytes: 300, Blocks: 2, SHA256: strings.Repeat("a", 64)},
			{Name: "journal.jrnl.crc", Bytes: 8, SHA256: strings.Repeat("b", 64)},
			{Name: "terms.dict", Bytes: 80, SHA256: strings.Repeat("c", 64)},
		},
		Sourcetypes:   []string{"access_combined"},
		Hosts:         []string{"web-01"},
		Sources:       []string{"/var/log/nginx/access.log"},
		IndexedFields: []string{"host", "status"},
		EventIDRange:  DocIDRange{First: 100, Last: 109},
		DocIDEncoding: "blocked_u32",
		Bloom:         BloomParams{K: 10, BlockDocs: 8192, NumBlocks: 1, Hash: "xxh3-128"},
		Replication:   Replication{RF: 2, SF: 2, Copies: []string{"idx-a", "idx-b"}},
		Lineage:       &Lineage{Op: OpIngest},
		TextnormVer:   1,
	}
}

func TestSealComputesHashAndValidates(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !strings.HasPrefix(m.ContentHash, "sha256:") {
		t.Fatalf("content hash %q is not sha256-prefixed", m.ContentHash)
	}
	if err := m.Verify(); err != nil {
		t.Fatalf("Verify after Seal: %v", err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate after Seal: %v", err)
	}
}

// The canonical hash must not depend on Go struct field order or on whether the
// signature is present: both would silently invalidate every stored hash during
// a refactor.
func TestHashIsIndependentOfSignature(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	before := m.ContentHash
	m.Signature = &Signature{Alg: "ed25519", KeyID: "idx-a", Sig: "AAAA"}
	if err := m.Verify(); err != nil {
		t.Fatalf("Verify with signature: %v", err)
	}
	if m.ContentHash != before {
		t.Fatalf("content hash changed when signing: %s -> %s", before, m.ContentHash)
	}
}

func TestHashIsStable(t *testing.T) {
	m1 := validManifest()
	if err := m1.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	m2 := validManifest()
	if err := m2.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if m1.ContentHash != m2.ContentHash {
		t.Fatalf("identical manifests hashed differently:\n%s\n%s", m1.ContentHash, m2.ContentHash)
	}
}

func TestHashChangesWithContent(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	base := m.ContentHash
	m.Files[0].SHA256 = strings.Repeat("d", 64)
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if m.ContentHash == base {
		t.Fatal("changing a file hash did not change the content hash")
	}
}

func TestCanonicalBytesAreSortedAndIndented(t *testing.T) {
	m := validManifest()
	raw, err := m.canonicalBytes()
	if err != nil {
		t.Fatalf("canonicalBytes: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, "\n  \"bucket_id\":") {
		t.Fatalf("canonical form is not 2-space indented:\n%s", s)
	}
	// Keys must be lexicographically ordered; check a known adjacency.
	if strings.Index(s, `"bucket_id"`) > strings.Index(s, `"codec"`) {
		t.Fatalf("keys are not sorted:\n%s", s)
	}
	if strings.Contains(s, `"content_hash": "`) {
		t.Fatal("canonical form must clear content_hash")
	}
	if !strings.HasPrefix(s, "{") {
		t.Fatalf("canonical form does not start with an object: %q", s[:1])
	}
}

func TestVerifyDetectsTampering(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	m.DocCount = 11
	m.EventIDRange.Last = 110
	if err := m.Verify(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("want ErrInvalid after tampering, got %v", err)
	}
}

func TestVerifyDetectsHashEdit(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	m.ContentHash = "sha256:" + strings.Repeat("0", 64)
	if err := m.Verify(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("want ErrInvalid, got %v", err)
	}
}

func TestVerifyMissingHash(t *testing.T) {
	m := validManifest()
	if err := m.Verify(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("want ErrInvalid for empty hash, got %v", err)
	}
}

func TestValidateRejections(t *testing.T) {
	cases := map[string]func(m *Manifest){
		"foreign magic":           func(m *Manifest) { m.Format.Magic = "XXXX" },
		"future major":            func(m *Manifest) { m.Format.Major = 2 },
		"missing bucket id":       func(m *Manifest) { m.BucketID = "" },
		"unknown state":           func(m *Manifest) { m.State = "shredded" },
		"inverted doc range":      func(m *Manifest) { m.EventIDRange = DocIDRange{First: 10, Last: 5} },
		"doc count vs range":      func(m *Manifest) { m.DocCount = 99 },
		"inverted time range":     func(m *Manifest) { m.TimeRange = TimeRange{MinMs: 10, MaxMs: 5} },
		"path traversal":          func(m *Manifest) { m.Files[0].Name = "../escape" },
		"absolute path":           func(m *Manifest) { m.Files[0].Name = "/etc/passwd" },
		"duplicate file":          func(m *Manifest) { m.Files[1].Name = m.Files[0].Name },
		"short sha":               func(m *Manifest) { m.Files[2].SHA256 = "abc" },
		"crc count mismatch":      func(m *Manifest) { m.Files[1].Bytes = 12 },
		"ragged crc":              func(m *Manifest) { m.Files[1].Bytes = 7 },
		"missing crc table":       func(m *Manifest) { m.Files = m.Files[:1] },
		"sf exceeds rf":           func(m *Manifest) { m.Replication.SF = 3 },
		"too many copies":         func(m *Manifest) { m.Replication.Copies = []string{"a", "b", "c"} },
		"merge without parents":   func(m *Manifest) { m.Lineage = &Lineage{Op: OpMerge} },
		"unknown lineage op":      func(m *Manifest) { m.Lineage = &Lineage{Op: "settle"} },
		"unknown doc id encoding": func(m *Manifest) { m.DocIDEncoding = "dense_u64" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			m := validManifest()
			mutate(m)
			if err := m.Validate(); err == nil {
				t.Fatalf("%s was accepted", name)
			}
		})
	}
}

func TestValidateAcceptsEmptyBucket(t *testing.T) {
	m := validManifest()
	m.DocCount = 0
	m.EventIDRange = DocIDRange{}
	m.TimeRange = TimeRange{}
	m.Files = nil
	m.Replication = Replication{}
	m.Lineage = nil
	if err := m.Validate(); err != nil {
		t.Fatalf("empty bucket rejected: %v", err)
	}
}

func TestMarshalUnmarshalRoundTrip(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw, err := m.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !bytes.HasSuffix(raw, []byte("}\n")) {
		t.Fatalf("manifest does not end with a newline: %q", raw[len(raw)-3:])
	}
	got, err := Unmarshal(raw)
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if err := got.Verify(); err != nil {
		t.Fatalf("Verify after round trip: %v", err)
	}
	if got.ContentHash != m.ContentHash {
		t.Fatalf("content hash changed across serialization: %s != %s", got.ContentHash, m.ContentHash)
	}
}

func TestUnmarshalIgnoresUnknownFields(t *testing.T) {
	// §12: a newer writer may add fields; an older reader must still serve.
	raw := []byte(`{
	  "format": {"magic": "SBLB", "major": 1, "minor": 5},
	  "bucket_id": "b_x", "tenant_id": "t", "index": "main", "state": "warm",
	  "time_range": {"min_ms": 0, "max_ms": 1}, "doc_count": 0,
	  "codec": {"name": "zstd", "level": 3, "dict_id": 0},
	  "files": [], "sourcetypes": [], "hosts": [], "sources": [],
	  "indexed_fields": [], "event_id_range": {"first": 0, "last": 0},
	  "doc_id_encoding": "blocked_u32",
	  "bloom": {"kp": 10, "block_docs": 8192, "num_blocks": 0, "hash": "xxh3-128"},
	  "replication": {"rf": 0, "sf": 0, "copies": []},
	  "content_hash": "", "manifest_epoch": 0, "textnorm_version": 1,
	  "future_field": {"nested": [1, 2, 3]}
	}`)
	if _, err := Unmarshal(raw); err != nil {
		t.Fatalf("unknown fields were rejected: %v", err)
	}
}

func TestUnmarshalRejectsBadJSON(t *testing.T) {
	if _, err := Unmarshal([]byte(`{"format":`)); err == nil {
		t.Fatal("truncated JSON was accepted")
	}
}

func TestHashPathComponent(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	comp, err := m.HashPathComponent()
	if err != nil {
		t.Fatalf("HashPathComponent: %v", err)
	}
	if len(comp) != 8 {
		t.Fatalf("component %q is %d chars, want 8", comp, len(comp))
	}
	// It must be the leading hex of the content hash, verifiable by eye.
	want := strings.TrimPrefix(m.ContentHash, "sha256:")[:8]
	if comp != want {
		t.Fatalf("component %q != %q", comp, want)
	}
}

func TestFileByName(t *testing.T) {
	m := validManifest()
	if _, ok := m.FileByName("terms.dict"); !ok {
		t.Fatal("terms.dict not found")
	}
	if _, ok := m.FileByName("missing"); ok {
		t.Fatal("missing file reported present")
	}
}

// The hash must survive a full write/read cycle byte-for-byte, which is what
// merge verification compares.
func TestHashStableAcrossMarshalCycle(t *testing.T) {
	m := validManifest()
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw, err := m.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got, err := Unmarshal(raw)
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	h, err := got.ComputeHash()
	if err != nil {
		t.Fatalf("ComputeHash: %v", err)
	}
	sum := sha256.Sum256([]byte("x"))
	_ = hex.EncodeToString(sum[:])
	if h != m.ContentHash {
		t.Fatalf("hash drifted: %s != %s", h, m.ContentHash)
	}
}
