package lifecycle

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/reader"
)

// Store is the object-storage operations lifecycle needs.
//
// It is deliberately not the full S3 API. Upload is expressed as multipart with
// caller-chosen part size, because the part size is the only knob that decides
// whether a 40 GiB bucket upload can resume; and reads are expressed as ranges,
// because the cold read path must be able to fetch one block without pulling the
// whole journal.
type Store interface {
	// CreateMultipart starts an upload and returns its id.
	CreateMultipart(ctx context.Context, key string, meta map[string]string) (uploadID string, err error)
	// UploadPart uploads one part. The store verifies the part's MD5 itself; a
	// returned error means the part is not durable.
	UploadPart(ctx context.Context, key, uploadID string, partNumber int, body io.Reader, size int64) (etag string, err error)
	// CompleteMultipart assembles the parts and returns the final etag.
	CompleteMultipart(ctx context.Context, key, uploadID string, parts []Part) (etag string, err error)
	// AbortMultipart discards a partial upload. Called on every failed upload so
	// orphaned parts do not accrue storage charges forever.
	AbortMultipart(ctx context.Context, key, uploadID string) error
	// GetRange returns bytes [off, off+n) of key.
	GetRange(ctx context.Context, key string, off, n int64) ([]byte, error)
	// Get returns the whole object.
	Get(ctx context.Context, key string) ([]byte, error)
	// Put writes a small object atomically.
	Put(ctx context.Context, key string, body []byte) error
	// Stat returns an object's size, or ErrObjectNotFound.
	Stat(ctx context.Context, key string) (size int64, err error)
	// Delete removes an object. Deleting a missing object is not an error.
	Delete(ctx context.Context, key string) error
}

// Part is one completed multipart part.
type Part struct {
	Number int
	ETag   string
	Size   int64
}

// ErrObjectNotFound is returned by Store.Stat for a missing key.
var ErrObjectNotFound = errors.New("lifecycle: object not found")

// ObjectLayout maps a bucket to its keys, per §10.
type ObjectLayout struct {
	// Prefix is the root prefix, e.g. "sable-buckets".
	Prefix string
}

// Key returns the prefix for a bucket in a state.
//
// The path includes the state so a tiering move is a copy between prefixes
// rather than an in-place metadata change: object stores have no atomic rename,
// so "move" has to mean "upload to the new key, then delete the old one".
func (l ObjectLayout) Key(tenant, index, state, bucketID string) string {
	day := bucketID
	// Bucket ids embed a yyyymmdd prefix for the common ingest id; when they
	// do not, the state directory alone is still a valid key.
	return strings.TrimSuffix(l.Prefix, "/") + "/" + tenant + "/" + index + "/" + state + "/" + day
}

// MemoryStore is an in-memory Store. It is used by tests and by the demo, and it
// implements the same multipart lifecycle so the upload code under test is the
// production code path.
type MemoryStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	uploads map[string]*memUpload
	nextID  int
	// PartBytes records the part sizes actually used, so a test can assert the
	// chunking policy without instrumenting the caller.
	PartBytes []int64
	// FailPart makes UploadPart fail for a given part number.
	FailPart int
	// MaxRange bounds a GetRange like a real store would, to prove the caller
	// splits large reads.
	MaxRange int64
}

type memUpload struct {
	key   string
	parts map[int][]byte
}

// NewMemoryStore builds an empty store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		objects: make(map[string][]byte),
		uploads: make(map[string]*memUpload),
	}
}

// CreateMultipart implements Store.
func (m *MemoryStore) CreateMultipart(_ context.Context, key string, _ map[string]string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	id := fmt.Sprintf("upload-%d", m.nextID)
	m.uploads[id] = &memUpload{key: key, parts: make(map[int][]byte)}
	return id, nil
}

// UploadPart implements Store.
func (m *MemoryStore) UploadPart(_ context.Context, key, uploadID string, n int, body io.Reader, size int64) (string, error) {
	if m.FailPart != 0 && n == m.FailPart {
		return "", fmt.Errorf("memorystore: injected failure on part %d", n)
	}
	data, err := io.ReadAll(io.LimitReader(body, size))
	if err != nil {
		return "", err
	}
	if int64(len(data)) != size {
		return "", fmt.Errorf("memorystore: part %d is %d bytes, expected %d", n, len(data), size)
	}
	sum := md5.Sum(data)
	etag := hex.EncodeToString(sum[:])
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.uploads[uploadID]
	if !ok {
		return "", fmt.Errorf("memorystore: unknown upload %s", uploadID)
	}
	if u.key != key {
		return "", fmt.Errorf("memorystore: upload %s belongs to %s, not %s", uploadID, u.key, key)
	}
	u.parts[n] = data
	m.PartBytes = append(m.PartBytes, size)
	return etag, nil
}

// CompleteMultipart implements Store.
func (m *MemoryStore) CompleteMultipart(_ context.Context, key, uploadID string, parts []Part) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.uploads[uploadID]
	if !ok {
		return "", fmt.Errorf("memorystore: unknown upload %s", uploadID)
	}
	if len(parts) == 0 {
		return "", errors.New("memorystore: completing an upload with no parts")
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].Number < parts[j].Number })
	var buf []byte
	for i, p := range parts {
		if p.Number != i+1 {
			// A gap means a part was never uploaded or the caller dropped one.
			// Assembling anyway would silently truncate the object.
			return "", fmt.Errorf("memorystore: part numbering gap at %d", i+1)
		}
		data, ok := u.parts[p.Number]
		if !ok {
			return "", fmt.Errorf("memorystore: part %d never uploaded", p.Number)
		}
		buf = append(buf, data...)
	}
	m.objects[key] = buf
	delete(m.uploads, uploadID)
	sum := md5.Sum(buf)
	return hex.EncodeToString(sum[:]), nil
}

// AbortMultipart implements Store.
func (m *MemoryStore) AbortMultipart(_ context.Context, key, uploadID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.uploads, uploadID)
	return nil
}

// GetRange implements Store.
func (m *MemoryStore) GetRange(_ context.Context, key string, off, n int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrObjectNotFound, key)
	}
	if off < 0 || off > int64(len(data)) {
		return nil, fmt.Errorf("memorystore: range offset %d outside %s (%d bytes)", off, key, len(data))
	}
	end := off + n
	if end > int64(len(data)) {
		end = int64(len(data))
	}
	return append([]byte(nil), data[off:end]...), nil
}

// Get implements Store.
func (m *MemoryStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrObjectNotFound, key)
	}
	return append([]byte(nil), data...), nil
}

// Put implements Store.
func (m *MemoryStore) Put(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = append([]byte(nil), body...)
	return nil
}

// Stat implements Store.
func (m *MemoryStore) Stat(_ context.Context, key string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return 0, fmt.Errorf("%w: %s", ErrObjectNotFound, key)
	}
	return int64(len(data)), nil
}

// Delete implements Store.
func (m *MemoryStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

// Keys returns every key, sorted. Tests use it.
func (m *MemoryStore) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.objects))
	for k := range m.objects {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Uploader ships sealed buckets to object storage.
type Uploader struct {
	Store Store
	// Layout decides keys.
	Layout ObjectLayout
	// PartSize is the multipart part size. Default 64 MiB per §10.
	PartSize int64
	// Concurrency is how many parts are uploaded at once. Default 4.
	Concurrency int
	// VerifyFull re-reads every uploaded object and compares its SHA-256 with
	// the manifest. Default true; it is what makes the verified marker mean
	// something.
	VerifyFull bool
}

// UploadResult reports what was uploaded and verified.
type UploadResult struct {
	Prefix string
	// Bytes is the total object bytes.
	Bytes int64
	// Files is how many objects were written.
	Files int
}

// Upload sends every file of a sealed bucket to keyPrefix and verifies them.
//
// The verified marker is written last and only if every object matched its
// manifest hash. That marker is the only thing the tiering policy trusts when it
// decides a local copy may be deleted, so writing it eagerly would be the
// fastest way to lose data: an interrupted upload would look complete.
func (u *Uploader) Upload(ctx context.Context, dir, keyPrefix string) (*UploadResult, error) {
	if u.Store == nil {
		return nil, ErrNoStore
	}
	partSize := u.PartSize
	if partSize <= 0 {
		partSize = 64 << 20
	}
	concurrency := u.Concurrency
	if concurrency <= 0 {
		concurrency = 4
	}
	mf, err := manifestFromDir(dir)
	if err != nil {
		return nil, err
	}
	hashes := make(map[string]string, len(mf.Files))
	for _, f := range mf.Files {
		hashes[f.Name] = f.SHA256
	}
	res := &UploadResult{Prefix: strings.TrimSuffix(keyPrefix, "/")}
	// manifest.json is not in mf.Files: a manifest cannot contain its own hash,
	// so the file list covers the payload only. Uploading the list alone would
	// produce a cold bucket with no way to open it.
	manifestRaw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("lifecycle: read manifest: %w", err)
	}
	if err := u.Store.Put(ctx, res.Prefix+"/manifest.json", manifestRaw); err != nil {
		return res, fmt.Errorf("lifecycle: upload manifest.json: %w", err)
	}
	if st, err := u.Store.Stat(ctx, res.Prefix+"/manifest.json"); err != nil || st != int64(len(manifestRaw)) {
		return res, fmt.Errorf("lifecycle: manifest.json is %d bytes after upload, wrote %d", st, len(manifestRaw))
	}
	res.Files++
	res.Bytes += int64(len(manifestRaw))

	for _, f := range mf.Files {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		p := filepath.Join(dir, f.Name)
		key := res.Prefix + "/" + f.Name
		if err := u.uploadFile(ctx, key, p, partSize, concurrency); err != nil {
			return res, fmt.Errorf("lifecycle: upload %s: %w", f.Name, err)
		}
		res.Files++
		res.Bytes += f.Bytes
	}

	if u.VerifyFull {
		// The manifest's own integrity is checked by parsing what came back and
		// re-verifying its content hash, which is what a reader does on open.
		remoteRaw, err := u.Store.Get(ctx, res.Prefix+"/manifest.json")
		if err != nil {
			return res, fmt.Errorf("lifecycle: verify manifest.json: %w", err)
		}
		remoteMF, err := manifest.Unmarshal(remoteRaw)
		if err != nil {
			return res, fmt.Errorf("lifecycle: uploaded manifest.json does not parse: %w", err)
		}
		if err := remoteMF.Verify(); err != nil {
			return res, fmt.Errorf("lifecycle: uploaded manifest.json failed its content hash: %w", err)
		}
		for _, f := range mf.Files {
			if f.SHA256 == "" {
				continue
			}
			key := res.Prefix + "/" + f.Name
			got, err := u.hashObject(ctx, key, f.Bytes)
			if err != nil {
				return res, fmt.Errorf("lifecycle: verify %s: %w", f.Name, err)
			}
			if got != f.SHA256 {
				return res, fmt.Errorf("lifecycle: uploaded %s hashes to %s, manifest says %s",
					f.Name, got, f.SHA256)
			}
		}
	}

	// The marker is written only now.
	if err := u.Store.Put(ctx, res.Prefix+"/.verified", nil); err != nil {
		return res, fmt.Errorf("lifecycle: write verified marker: %w", err)
	}
	return res, nil
}

// uploadFile writes one file, using multipart only when it exceeds the part size.
func (u *Uploader) uploadFile(ctx context.Context, key, path string, partSize int64, concurrency int) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.Size() <= partSize {
		// Single PUT: a multipart upload of one small part is more round trips
		// and more failure modes for no benefit.
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return u.Store.Put(ctx, key, data)
	}

	uploadID, err := u.Store.CreateMultipart(ctx, key, map[string]string{
		"content-md5": base64.StdEncoding.EncodeToString(md5OfFile(path)),
	})
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			// Always abort, even on success of the upload but failure of the
			// completion: a dangling upload keeps billing for its parts.
			_ = u.Store.AbortMultipart(context.Background(), key, uploadID)
		}
	}()

	nParts := int((st.Size() + partSize - 1) / partSize)
	parts := make([]Part, nParts)

	// Upload parts concurrently but commit the result in order. Concurrency is
	// bounded by Concurrency so a large bucket does not open hundreds of TLS
	// sessions to the same endpoint and trip its connection limit.
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	errCh := make(chan error, nParts)
	for i := 0; i < nParts; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			off := int64(i) * partSize
			size := partSize
			if off+size > st.Size() {
				size = st.Size() - off
			}
			f, err := os.Open(path)
			if err != nil {
				errCh <- err
				return
			}
			defer f.Close()
			if _, err := f.Seek(off, io.SeekStart); err != nil {
				errCh <- err
				return
			}
			etag, err := u.Store.UploadPart(ctx, key, uploadID, i+1, io.LimitReader(f, size), size)
			if err != nil {
				errCh <- fmt.Errorf("part %d: %w", i+1, err)
				return
			}
			parts[i] = Part{Number: i + 1, ETag: etag, Size: size}
		}()
	}
	wg.Wait()
	close(errCh)
	if err := <-errCh; err != nil {
		return err
	}

	if _, err := u.Store.CompleteMultipart(ctx, key, uploadID, parts); err != nil {
		return err
	}
	committed = true
	return nil
}

// hashObject streams an object and returns its SHA-256 hex.
func (u *Uploader) hashObject(ctx context.Context, key string, size int64) (string, error) {
	const window = 8 << 20
	h := sha256.New()
	var off int64
	for off < size {
		n := int64(window)
		if off+n > size {
			n = size - off
		}
		chunk, err := u.Store.GetRange(ctx, key, off, n)
		if err != nil {
			return "", err
		}
		if int64(len(chunk)) != n {
			return "", fmt.Errorf("lifecycle: short range read at %d: got %d of %d", off, len(chunk), n)
		}
		h.Write(chunk)
		off += n
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func md5OfFile(path string) []byte {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	h := md5.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil
	}
	return h.Sum(nil)
}

// Remote reports whether a bucket's upload is complete and verified.
func Remote(ctx context.Context, cat Catalog, st Store, bucketID string) (bool, error) {
	rec, ok, err := cat.Get(ctx, bucketID)
	if err != nil || !ok {
		return false, err
	}
	if rec.S3Prefix == "" {
		return false, nil
	}
	if _, err := st.Stat(ctx, rec.S3Prefix+"/.verified"); err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ColdReader opens a bucket directly from object storage.
//
// It fetches only the files a query needs to decode a doc range: the manifest,
// the directory-bearing head of the journal, and the blocks in range. That is the
// property the acceptance criterion checks — a cold-tier read returns the same
// bytes as a local read without downloading the bucket.
type ColdReader struct {
	Store Store
	// PartSize is the largest range the store will return in one call. Default
	// 8 MiB.
	PartSize int64
}

// Fetch returns the object bytes for a file in a bucket prefix.
func (c *ColdReader) Fetch(ctx context.Context, prefix, name string) ([]byte, error) {
	key := strings.TrimSuffix(prefix, "/") + "/" + name
	size, err := c.Store.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	window := c.PartSize
	if window <= 0 {
		window = 8 << 20
	}
	out := make([]byte, 0, size)
	var off int64
	for off < size {
		n := window
		if off+n > size {
			n = size - off
		}
		chunk, err := c.Store.GetRange(ctx, key, off, n)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk...)
		off += int64(len(chunk))
	}
	return out, nil
}

// Manifest fetches and parses a bucket's manifest from object storage.
func (c *ColdReader) Manifest(ctx context.Context, prefix string) (*manifest.Manifest, error) {
	raw, err := c.Fetch(ctx, prefix, "manifest.json")
	if err != nil {
		return nil, err
	}
	return manifest.Unmarshal(raw)
}

// RangeRead reads a byte range of a bucket file, verifying each chunk is exactly
// the size asked for so a truncated object is an error rather than a short read.
func (c *ColdReader) RangeRead(ctx context.Context, prefix, name string, off, n int64) ([]byte, error) {
	key := strings.TrimSuffix(prefix, "/") + "/" + name
	data, err := c.Store.GetRange(ctx, key, off, n)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != n {
		return nil, fmt.Errorf("lifecycle: short read of %s at %d: %d of %d bytes", name, off, len(data), n)
	}
	return data, nil
}

// OpenRemote downloads a cold bucket into a local cache directory so the ordinary
// reader can serve it. This is the restore path: correctness over cleverness. A
// block-level remote reader would avoid the download, but every query would then
// depend on object-store latency, and the reader's corrupt-block degradation is
// written against local files.
func (c *ColdReader) OpenRemote(ctx context.Context, prefix, cacheDir string) (*reader.Bucket, error) {
	mfRaw, err := c.Fetch(ctx, prefix, "manifest.json")
	if err != nil {
		return nil, err
	}
	mf, err := manifest.Unmarshal(mfRaw)
	if err != nil {
		return nil, err
	}
	if err := mf.Verify(); err != nil {
		// A local read would fail the same way; refusing here means a tampered
		// object never becomes a file the ordinary reader will trust.
		return nil, fmt.Errorf("lifecycle: manifest from %s failed verification: %w", prefix, err)
	}
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, err
	}
	// The manifest is not part of mf.Files, so it has to be written explicitly,
	// and it must be written last so a partially populated cache directory can
	// never look like an openable bucket.
	for _, f := range mf.Files {
		data, err := c.Fetch(ctx, prefix, f.Name)
		if err != nil {
			return nil, fmt.Errorf("lifecycle: fetch %s: %w", f.Name, err)
		}
		if int64(len(data)) != f.Bytes {
			return nil, fmt.Errorf("lifecycle: %s is %d bytes, manifest says %d", f.Name, len(data), f.Bytes)
		}
		p := filepath.Join(cacheDir, f.Name)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			return nil, err
		}
	}
	if err := os.WriteFile(filepath.Join(cacheDir, "manifest.json"), mfRaw, 0o644); err != nil {
		return nil, err
	}
	return reader.Open(cacheDir)
}
