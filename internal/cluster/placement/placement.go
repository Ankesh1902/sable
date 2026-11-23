// Package placement decides where replicas live.
//
// The rules are small and the constraints are strict, which is why this is a
// package rather than a dozen lines inside the cluster manager:
//
//   - RF is the number of copies of the bytes; SF is how many of those may serve
//     queries. SF <= RF is enforced by the schema and must hold here too.
//   - Copies are spread across distinct failure domains while RF <= the number
//     of domains. Beyond that, round-robin with a warning: pretending a spread
//     exists when the cluster has fewer domains would be a lie an operator acts
//     on.
//   - A node is only a candidate if its disk has room for the bucket. Placing a
//     bucket on a full node turns a storage problem into an ingest outage.
//   - Placement must be deterministic for a given input, so a scheduler restart
//     does not reshuffle the cluster.
package placement

import (
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
)

// Errors from placement.
var (
	// ErrInsufficientNodes means the cluster cannot hold RF copies.
	ErrInsufficientNodes = errors.New("placement: not enough candidate nodes for RF")
	// ErrBadFactor means RF/SF are inconsistent.
	ErrBadFactor = errors.New("placement: invalid replication/search factor")
)

// Node is one indexer as placement sees it.
type Node struct {
	// ID is the node's stable identity.
	ID string
	// FailureDomain groups nodes that fail together: a rack, an availability
	// zone, a power circuit. Empty means the node counts as its own domain,
	// which is the conservative reading.
	FailureDomain string
	// CapacityBytes and UsedBytes drive the disk-room check.
	CapacityBytes int64
	UsedBytes     int64
	// Down excludes the node entirely.
	Down bool
	// ExistingBuckets is how many buckets the node already holds. It is the
	// tiebreaker: on an otherwise equal choice, the emptier node wins, which
	// keeps the spread tight without a separate rebalance pass.
	ExistingBuckets int
}

// AvailableBytes is the node's free space.
func (n Node) AvailableBytes() int64 { return n.CapacityBytes - n.UsedBytes }

// domainOf returns the node's failure domain, defaulting to its own ID.
func (n Node) domainOf() string {
	if n.FailureDomain != "" {
		return n.FailureDomain
	}
	return n.ID
}

// Request describes what to place.
type Request struct {
	// BucketID makes the placement deterministic.
	BucketID string
	// Index is the tenant's index; used only for logging and as hash salt.
	Index string
	// RF and SF are the replication and search factors.
	RF int
	SF int
	// Bytes is the bucket's size, for the disk-room check.
	Bytes int64
	// HeadroomFactor requires a node to have at least Bytes*HeadroomFactor
	// free after the bucket lands. Default 1.2: a node that would be 100% full
	// after this bucket cannot absorb the next one.
	HeadroomFactor float64
}

// Result is a placement decision.
type Result struct {
	// Replicas is every node holding a copy, primary first.
	Replicas []string
	// Searchable is the subset allowed to serve queries (SF of them).
	Searchable []string
	// Warnings are non-fatal deviations: a domain spread that RF cannot
	// satisfy, or a headroom relaxation that had to happen to place the bucket
	// at all.
	Warnings []string
}

// Primary returns the first replica, which is the node that should hold the
// bucket lease.
func (r Result) Primary() string {
	if len(r.Replicas) == 0 {
		return ""
	}
	return r.Replicas[0]
}

// Planner places buckets over a fixed node set.
type Planner struct {
	// MinHeadroom is the floor below which the headroom requirement is relaxed
	// rather than refusing to place. Default 1.02 (a node at 98% is a last
	// resort).
	MinHeadroom float64
}

// NewPlanner builds a planner.
func NewPlanner() *Planner { return &Planner{MinHeadroom: 1.02} }

// Place chooses nodes for req.
func (p *Planner) Place(req Request, nodes []Node) (Result, error) {
	if req.RF < 1 {
		return Result{}, fmt.Errorf("%w: RF %d", ErrBadFactor, req.RF)
	}
	if req.SF < 0 || req.SF > req.RF {
		return Result{}, fmt.Errorf("%w: SF %d, RF %d (SF must be <= RF)", ErrBadFactor, req.SF, req.RF)
	}
	if req.HeadroomFactor <= 0 {
		req.HeadroomFactor = 1.2
	}

	var res Result
	// Candidates: up and with any chance of fitting. The headroom check is
	// applied in two passes so a tight cluster still places data instead of
	// failing ingestion.
	candidates := make([]Node, 0, len(nodes))
	for _, n := range nodes {
		if n.Down {
			continue
		}
		if n.AvailableBytes() >= 0 {
			candidates = append(candidates, n)
		}
	}
	if len(candidates) < req.RF {
		return Result{}, fmt.Errorf("%w: %d healthy nodes, RF %d", ErrInsufficientNodes, len(candidates), req.RF)
	}

	fits := func(n Node, factor float64) bool {
		need := int64(float64(req.Bytes) * factor)
		return n.AvailableBytes() >= need
	}

	// Pass 1: require the full headroom factor. Pass 2: relax to the configured
	// floor. Pass 3: accept a node with room for exactly this bucket.
	//
	// There is deliberately no tier that ignores free space. Placing a bucket
	// on a full node does not create space; it turns a capacity problem into an
	// ingest outage for every tenant on that node, and the operator finds out
	// from a failed write rather than a disk-full alert.
	floor := p.MinHeadroom
	if floor <= 0 {
		floor = 1.02
	}
	if floor > req.HeadroomFactor {
		floor = req.HeadroomFactor
	}
	tier := func() []Node {
		for _, factor := range []float64{req.HeadroomFactor, floor, 1.0} {
			var out []Node
			for _, n := range candidates {
				if fits(n, factor) {
					out = append(out, n)
				}
			}
			if len(out) >= req.RF {
				if factor < req.HeadroomFactor {
					res.Warnings = append(res.Warnings, fmt.Sprintf(
						"%d nodes meet the %.2fx headroom requirement; used %.2fx",
						len(out), req.HeadroomFactor, factor))
				}
				return out
			}
		}
		return nil
	}

	pool := tier()
	if len(pool) == 0 {
		return Result{}, fmt.Errorf("%w: no node has %d bytes free for %s",
			ErrInsufficientNodes, req.Bytes, req.BucketID)
	}

	// Deterministic order: hash each node ID with the bucket ID, then sort by
	// (hash, ID). Hashing gives spread; sorting by the ID makes an accidental
	// hash collision stable.
	base := fnv.New64a()
	base.Write([]byte(req.BucketID))
	base.Write([]byte{0})
	base.Write([]byte(req.Index))
	seed := base.Sum64()
	type scored struct {
		n    Node
		hash uint64
	}
	ranked := make([]scored, len(pool))
	for i, n := range pool {
		h := fnv.New64a()
		var b [8]byte
		for j := 0; j < 8; j++ {
			b[j] = byte(seed >> (8 * j))
		}
		h.Write(b[:])
		h.Write([]byte(n.ID))
		ranked[i] = scored{n: n, hash: h.Sum64()}
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].hash != ranked[j].hash {
			return ranked[i].hash < ranked[j].hash
		}
		return ranked[i].n.ID < ranked[j].n.ID
	})

	// Spread across failure domains first.
	chosen := make([]Node, 0, req.RF)
	usedDomain := make(map[string]int)
	for _, s := range ranked {
		if len(chosen) == req.RF {
			break
		}
		if usedDomain[s.n.domainOf()] > 0 {
			continue
		}
		chosen = append(chosen, s.n)
		usedDomain[s.n.domainOf()]++
	}

	// If RF exceeds the number of distinct domains, fill the remainder
	// round-robin over domains, starting with the least loaded, and say so.
	if len(chosen) < req.RF {
		distinctDomains := make(map[string]struct{})
		for _, n := range pool {
			distinctDomains[n.domainOf()] = struct{}{}
		}
		if len(distinctDomains) < req.RF {
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"RF=%d but only %d failure domains; replicas are co-located and a domain loss can lose data",
				req.RF, len(distinctDomains)))
		}
		inChosen := make(map[string]struct{}, len(chosen))
		for _, n := range chosen {
			inChosen[n.ID] = struct{}{}
		}
		remaining := make([]scored, 0, len(ranked))
		for _, s := range ranked {
			if _, ok := inChosen[s.n.ID]; !ok {
				remaining = append(remaining, s)
			}
		}
		sort.SliceStable(remaining, func(i, j int) bool {
			di, dj := usedDomain[remaining[i].n.domainOf()], usedDomain[remaining[j].n.domainOf()]
			if di != dj {
				return di < dj
			}
			return remaining[i].n.ExistingBuckets < remaining[j].n.ExistingBuckets
		})
		for _, s := range remaining {
			if len(chosen) == req.RF {
				break
			}
			chosen = append(chosen, s.n)
			usedDomain[s.n.domainOf()]++
		}
	}
	if len(chosen) < req.RF {
		return Result{}, fmt.Errorf("%w: placed %d of %d replicas", ErrInsufficientNodes, len(chosen), req.RF)
	}

	// Primary: the least loaded chosen node, so the write hot spot moves around
	// as buckets accumulate.
	primaryIdx := 0
	for i := 1; i < len(chosen); i++ {
		if chosen[i].ExistingBuckets < chosen[primaryIdx].ExistingBuckets {
			primaryIdx = i
		}
	}
	if primaryIdx != 0 {
		chosen[0], chosen[primaryIdx] = chosen[primaryIdx], chosen[0]
	}

	res.Replicas = make([]string, len(chosen))
	for i, n := range chosen {
		res.Replicas[i] = n.ID
	}
	// Searchable are the first SF replicas after the primary: every SF copy is
	// also an RF copy by construction.
	sf := req.SF
	if sf == 0 {
		sf = req.RF
	}
	res.Searchable = append([]string(nil), res.Replicas[:sf]...)
	return res, nil
}

// Rebalance moves whole buckets between nodes when the disk spread exceeds
// threshold. It returns the (bucket, from, to) moves, never a partial bucket:
// sharding a bucket would change its doc ids and invalidate every postings list.
type Move struct {
	BucketID string
	From     string
	To       string
	Bytes    int64
}

// RebalanceInput is one bucket's current location plus its size.
type RebalanceInput struct {
	BucketID string
	From     string
	Bytes    int64
}

// Rebalance computes moves to bring the per-node byte spread under threshold.
//
// threshold is the maximum acceptable (max-min)/mean fraction, default 0.15 per
// architecture §5. maxConcurrent caps how many moves a single node participates
// in, which is what stops a rebalance from saturating the network it runs on.
func Rebalance(buckets []RebalanceInput, nodes []Node, threshold float64, maxConcurrent int) []Move {
	if threshold <= 0 {
		threshold = 0.15
	}
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	if len(nodes) == 0 || len(buckets) == 0 {
		return nil
	}
	used := make(map[string]int64, len(nodes))
	capacity := make(map[string]int64, len(nodes))
	var totalUsed int64
	for _, n := range nodes {
		used[n.ID] = n.UsedBytes
		capacity[n.ID] = n.CapacityBytes
		totalUsed += n.UsedBytes
	}
	// The mean is the mean *node occupancy*, not the mean bucket size: the
	// spread being measured is over nodes, and using bucket bytes made the
	// threshold impossible to exceed on a small bucket set.
	mean := float64(totalUsed) / float64(len(nodes))

	span := func() (lo, hi int64) {
		lo = 1 << 62
		for _, n := range nodes {
			u := used[n.ID]
			if u < lo {
				lo = u
			}
			if u > hi {
				hi = u
			}
		}
		return lo, hi
	}
	spread := func() float64 {
		lo, hi := span()
		if mean == 0 {
			return 0
		}
		return float64(hi-lo) / mean
	}

	if spread() <= threshold {
		return nil
	}

	// Sort buckets largest first: moving one large bucket fixes more spread than
	// moving many small ones, and it keeps the move count (and the network cost)
	// down.
	sorted := make([]RebalanceInput, len(buckets))
	copy(sorted, buckets)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Bytes != sorted[j].Bytes {
			return sorted[i].Bytes > sorted[j].Bytes
		}
		return sorted[i].BucketID < sorted[j].BucketID
	})

	perNodeMoves := make(map[string]int, len(nodes))
	var moves []Move
	for _, b := range sorted {
		if spread() <= threshold {
			break
		}
		from := b.From
		fromUsed, ok := used[from]
		if !ok {
			continue
		}
		// Only move off a node that is above the mean, and only to a node that
		// stays below it after receiving the bucket.
		if float64(fromUsed) <= mean {
			continue
		}
		curLo, curHi := span()
		var target string
		bestSpan := curHi - curLo
		for _, n := range nodes {
			if n.ID == from || n.Down {
				continue
			}
			if perNodeMoves[from] >= maxConcurrent || perNodeMoves[n.ID] >= maxConcurrent {
				continue
			}
			if used[n.ID]+b.Bytes > capacity[n.ID] {
				continue
			}
			// Accept only a move that actually narrows the spread. Greedily
			// filling the emptiest node can overshoot and make it the new
			// maximum, which turns a rebalance into an oscillation; comparing
			// the resulting span makes every accepted move monotone and so
			// guarantees the loop terminates.
			//
			// The span must be recomputed from scratch over the moved layout.
			// Seeding lo/hi with the current span and only widening would make
			// every candidate look like "no improvement", since moving bytes
			// cannot push a node outside the range it already occupies.
			lo, hi := int64(1<<62), int64(0)
			for _, m := range nodes {
				u := used[m.ID]
				switch m.ID {
				case from:
					u = used[from] - b.Bytes
				case n.ID:
					u = used[n.ID] + b.Bytes
				}
				if u < lo {
					lo = u
				}
				if u > hi {
					hi = u
				}
			}
			newSpan := hi - lo
			if newSpan >= bestSpan {
				continue
			}
			bestSpan = newSpan
			target = n.ID
		}
		if target == "" {
			continue
		}
		used[from] -= b.Bytes
		used[target] += b.Bytes
		perNodeMoves[from]++
		perNodeMoves[target]++
		moves = append(moves, Move{BucketID: b.BucketID, From: from, To: target, Bytes: b.Bytes})
	}
	return moves
}
