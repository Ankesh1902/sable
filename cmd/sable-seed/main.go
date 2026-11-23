// Command sable-seed writes a small but realistic set of buckets.
//
// It exists so a demo, a preview, or a manual test starts from real sealed
// buckets rather than an empty directory: the console's tables, histogram and
// cluster view all need data to be meaningful, and hand-crafting bucket
// directories would bypass the writer the product actually uses.
//
// The events are generated, not fixtures: a fixed seed makes a run reproducible,
// and the timestamps are spread over several hours so a timechart has more than
// one bucket to draw.
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

type seedConfig struct {
	root       string
	index      string
	buckets    int
	eventsEach int
	seed       int64
	// demo writes the two-index corpus the preview uses: a busy main index and
	// a smaller security index. One flag beats remembering two invocations.
	demo bool
}

func main() {
	var cfg seedConfig
	flag.StringVar(&cfg.root, "root", "./data", "bucket root")
	flag.StringVar(&cfg.index, "index", "main", "index name")
	flag.IntVar(&cfg.buckets, "buckets", 4, "number of sealed buckets to write")
	flag.IntVar(&cfg.eventsEach, "events", 2500, "events per bucket")
	flag.Int64Var(&cfg.seed, "seed", 42, "random seed for reproducible data")
	flag.BoolVar(&cfg.demo, "demo", false, "write the preview corpus (main + security) instead of one index")
	flag.Parse()

	if cfg.demo {
		// The two indexes exist so the console can show a scoped search and a
		// cross-index field comparison without anyone hand-seeding twice.
		for _, d := range []seedConfig{
			{root: cfg.root, index: "main", buckets: 6, eventsEach: 2500, seed: 7},
			{root: cfg.root, index: "security", buckets: 3, eventsEach: 1200, seed: 11},
		} {
			if err := run(d); err != nil {
				fmt.Fprintf(os.Stderr, "sable-seed: %v\n", err)
				os.Exit(1)
			}
		}
		fmt.Printf("demo corpus ready in %s\n", cfg.root)
		return
	}

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "sable-seed: %v\n", err)
		os.Exit(1)
	}
}

func run(cfg seedConfig) error {
	rng := rand.New(rand.NewSource(cfg.seed))
	// Start four hours ago, so "last hour" and "last 24 hours" both show data.
	base := time.Now().Add(-4 * time.Hour).Truncate(time.Hour)
	perBucket := time.Hour

	for b := 0; b < cfg.buckets; b++ {
		start := base.Add(time.Duration(b) * perBucket)
		// Bucket ids follow the indexer's convention: UTC hour, so the id and
		// the contents agree.
		id := fmt.Sprintf("b_%s_%s", cfg.index, start.UTC().Format("20060102T150000Z"))
		dir := filepath.Join(cfg.root, cfg.index, "warm", id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("mkdir %s: %w", dir, err)
		}

		events := make([]journal.RawEvent, 0, cfg.eventsEach)
		span := perBucket.Milliseconds() / int64(cfg.eventsEach)
		if span <= 0 {
			span = 1
		}
		for i := 0; i < cfg.eventsEach; i++ {
			events = append(events, makeEvent(rng, start.UnixMilli()+int64(i)*span))
		}

		h, err := writer.Open(writer.Options{
			Dir: dir, BucketID: id, Index: cfg.index, Tenant: "t_default",
			SyncEnabled: true,
		})
		if err != nil {
			return fmt.Errorf("open %s: %w", id, err)
		}
		if err := h.Append(events); err != nil {
			_ = h.Close()
			return fmt.Errorf("append %s: %w", id, err)
		}
		res, err := h.Seal(writer.SealOptions{Sync: true})
		if err != nil {
			return fmt.Errorf("seal %s: %w", id, err)
		}
		fmt.Printf("wrote %s: %d docs, %d bytes\n", id, res.Manifest.DocCount, res.Manifest.StoredBytes)
	}
	return nil
}

// makeEvent builds one access-log line. The fields are the ones a real
// access_combined event carries, so a `stats by` or a numeric comparison in the
// console has something to aggregate.
func makeEvent(rng *rand.Rand, ts int64) journal.RawEvent {
	paths := []string{"/api/orders", "/api/users", "/api/cart", "/healthz", "/api/search", "/static/app.js"}
	hosts := []string{"web-1", "web-2", "web-3", "api-1"}
	users := []string{"alice", "bob", "carol", "dave", "erin", "frank"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}

	// Weight errors toward a realistic minority rather than a uniform spread,
	// so a `status>=500` search returns a small, plausible subset.
	var status int
	switch roll := rng.Intn(100); {
	case roll < 78:
		status = 200
	case roll < 88:
		status = 304
	case roll < 94:
		status = 404
	case roll < 98:
		status = 500
	default:
		status = 503
	}
	duration := 5 + rng.Intn(420)
	if status >= 500 {
		duration += 200
	}
	raw := fmt.Sprintf(`%s %s status=%d duration_ms=%d user=%s bytes_sent=%d`,
		methods[rng.Intn(len(methods))],
		paths[rng.Intn(len(paths))],
		status, duration, users[rng.Intn(len(users))], 200+rng.Intn(8000))

	return journal.RawEvent{
		TsMs: ts,
		// Index time is set to a small offset after the event time, which is
		// what a real indexer records. Leaving it zero made _indextime render
		// as 1970 in the console.
		IndexTimeMs: ts + 40,
		Host:        hosts[rng.Intn(len(hosts))],
		Source:      "/var/log/nginx/access.log",
		Sourcetype:  "access_combined",
		Raw:         []byte(raw),
	}
}
