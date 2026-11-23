package lifecycle

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/reader"
)

// bucketComplete reports whether dir holds a sealed bucket: a manifest exists and
// every file it names is present at the recorded size.
//
// This is the check a restart uses to decide whether a directory is a finished
// bucket that was never registered (adopt it) or an interrupted seal (collect
// it). Looking only for manifest.json would adopt a directory whose manifest was
// written but whose journal was not, which is precisely the corrupt state the
// write order in Seal is designed to make impossible.
func bucketComplete(dir string) (bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	mf, err := manifest.Unmarshal(raw)
	if err != nil {
		return false, nil // an unparseable manifest is an incomplete seal
	}
	for _, f := range mf.Files {
		st, err := os.Stat(filepath.Join(dir, f.Name))
		if err != nil || st.Size() != f.Bytes {
			return false, nil
		}
	}
	if err := mf.Verify(); err != nil {
		return false, nil
	}
	return true, nil
}

// manifestFromDir reads a bucket's manifest.
func manifestFromDir(dir string) (*manifest.Manifest, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("lifecycle: read manifest in %s: %w", dir, err)
	}
	mf, err := manifest.Unmarshal(raw)
	if err != nil {
		return nil, fmt.Errorf("lifecycle: parse manifest in %s: %w", dir, err)
	}
	return mf, nil
}

// verifyBucket opens the bucket and confirms every file's SHA-256.
//
// A merge is the moment the inputs stop being the source of truth, so the output
// is hashed before anything is removed. A silent bit flip here would be
// unrecoverable once the parents are collected.
func verifyBucket(dir string) error {
	mf, err := manifestFromDir(dir)
	if err != nil {
		return err
	}
	for _, f := range mf.Files {
		if f.SHA256 == "" {
			continue
		}
		p := filepath.Join(dir, f.Name)
		fh, err := os.Open(p)
		if err != nil {
			return fmt.Errorf("lifecycle: open %s: %w", p, err)
		}
		h := sha256.New()
		if _, err := copyTo(h, fh); err != nil {
			_ = fh.Close()
			return fmt.Errorf("lifecycle: hash %s: %w", p, err)
		}
		_ = fh.Close()
		got := hex.EncodeToString(h.Sum(nil))
		if got != f.SHA256 {
			return fmt.Errorf("lifecycle: %s hash %s does not match manifest %s", f.Name, got, f.SHA256)
		}
	}
	b, err := reader.Open(dir)
	if err != nil {
		return fmt.Errorf("lifecycle: open %s: %w", dir, err)
	}
	return b.Close()
}

// writeFileAtomic writes data to dir/name via a temporary file and a rename.
func writeFileAtomic(dir, name string, data []byte) error {
	tmp := filepath.Join(dir, name+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, name))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func timeSpanLabel(minMs, maxMs int64) string {
	return time.UnixMilli(minMs).UTC().Format("20060102T000000Z")
}

func sanitize(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if r == '/' || r == '\\' || r == '.' || r == ' ' {
			out = append(out, '_')
			continue
		}
		out = append(out, r)
	}
	return string(out)
}

func fnv64a(s string) uint64 {
	const (
		offset = 14695981039346656037
		prime  = 1099511628211
	)
	h := uint64(offset)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	return h
}

func fnv64aAppend(h uint64, s string) uint64 {
	const prime = 1099511628211
	h ^= 0xff // separator, so ("ab","c") and ("a","bc") differ
	h *= prime
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	return h
}

func copyTo(dst io.Writer, src io.Reader) (int64, error) {
	return io.Copy(dst, src)
}
