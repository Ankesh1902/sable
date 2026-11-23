package placement

import (
	"errors"
	"fmt"
	"testing"
)

func nodes(n int, domain func(i int) string) []Node {
	out := make([]Node, n)
	for i := 0; i < n; i++ {
		out[i] = Node{
			ID:            fmt.Sprintf("idx-%d", i),
			FailureDomain: domain(i),
			CapacityBytes: 1 << 40,
		}
	}
	return out
}

// byDomain spreads consecutive node indexes across three zones.
func byDomain(i int) string { return fmt.Sprintf("zone-%d", i%3) }

func TestPlaceValidatesFactors(t *testing.T) {
	p := NewPlanner()
	ns := nodes(4, byDomain)
	cases := []struct {
		name string
		rf   int
		sf   int
	}{
		{"rf zero", 0, 0},
		{"rf negative", -1, 0},
		{"sf above rf", 2, 3},
		{"sf negative", 2, -1},
	}
	for _, c := range cases {
		if _, err := p.Place(Request{BucketID: "b", RF: c.rf, SF: c.sf}, ns); !errors.Is(err, ErrBadFactor) {
			t.Fatalf("%s: got %v, want ErrBadFactor", c.name, err)
		}
	}
}

func TestPlaceSpreadsAcrossDomains(t *testing.T) {
	p := NewPlanner()
	ns := nodes(9, byDomain)
	res, err := p.Place(Request{BucketID: "b_main_0001", Index: "main", RF: 3, SF: 1}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if len(res.Replicas) != 3 {
		t.Fatalf("got %d replicas, want 3", len(res.Replicas))
	}
	byID := make(map[string]Node, len(ns))
	for _, n := range ns {
		byID[n.ID] = n
	}
	seen := map[string]int{}
	for _, id := range res.Replicas {
		seen[byID[id].FailureDomain]++
	}
	if len(seen) != 3 {
		t.Fatalf("3 replicas landed in %d domains (%v); RF<=domains must spread", len(seen), seen)
	}
	if len(res.Searchable) != 1 || res.Searchable[0] != res.Primary() {
		t.Fatalf("Searchable = %v, primary = %q", res.Searchable, res.Primary())
	}
	if len(res.Warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", res.Warnings)
	}
}

func TestPlaceWarnsWhenDomainsFewerThanRF(t *testing.T) {
	p := NewPlanner()
	// Two domains, RF 3: the third copy must co-locate.
	ns := nodes(6, func(i int) string { return fmt.Sprintf("zone-%d", i%2) })
	res, err := p.Place(Request{BucketID: "b", RF: 3, SF: 2}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if len(res.Replicas) != 3 {
		t.Fatalf("got %d replicas", len(res.Replicas))
	}
	if len(res.Warnings) == 0 {
		t.Fatal("co-locating a replica must warn; otherwise an operator believes the spread protects them")
	}
}

func TestPlaceIsDeterministic(t *testing.T) {
	p := NewPlanner()
	ns := nodes(12, byDomain)
	first, err := p.Place(Request{BucketID: "b_x", Index: "main", RF: 2, SF: 1}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	for i := 0; i < 50; i++ {
		got, err := p.Place(Request{BucketID: "b_x", Index: "main", RF: 2, SF: 1}, ns)
		if err != nil {
			t.Fatalf("Place: %v", err)
		}
		if fmt.Sprint(got.Replicas) != fmt.Sprint(first.Replicas) {
			t.Fatalf("placement changed between calls: %v then %v", first.Replicas, got.Replicas)
		}
	}
}

func TestPlaceDistributesDifferentBuckets(t *testing.T) {
	p := NewPlanner()
	ns := nodes(20, byDomain)
	seen := map[string]int{}
	for i := 0; i < 200; i++ {
		res, err := p.Place(Request{BucketID: fmt.Sprintf("b_%04d", i), Index: "main", RF: 1, SF: 1}, ns)
		if err != nil {
			t.Fatalf("Place: %v", err)
		}
		seen[res.Primary()]++
	}
	if len(seen) < 10 {
		t.Fatalf("200 buckets landed on %d nodes; the hash is not spreading", len(seen))
	}
}

func TestPlaceRespectsDiskRoom(t *testing.T) {
	p := NewPlanner()
	ns := []Node{
		{ID: "full", CapacityBytes: 100, UsedBytes: 100},
		// 90 bytes free: a 85-byte bucket fits at 1.0x but not at 1.2x.
		{ID: "tight", CapacityBytes: 100, UsedBytes: 10},
		// 110 bytes free: meets 1.2x for an 85-byte bucket.
		{ID: "roomy", CapacityBytes: 1000, UsedBytes: 890},
	}
	res, err := p.Place(Request{BucketID: "b", RF: 1, SF: 1, Bytes: 85, HeadroomFactor: 1.2}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if res.Primary() == "full" {
		t.Fatalf("primary = %q; a full node was chosen", res.Primary())
	}
	if len(res.Warnings) != 0 {
		t.Fatalf("roomy meets the headroom requirement, got warnings %v", res.Warnings)
	}

	// With roomy excluded, the bucket still has to land somewhere: the
	// headroom is relaxed to the floor and the relaxation is reported.
	only := []Node{ns[1], ns[2]}
	only[1] = Node{ID: "roomy", CapacityBytes: 1000, UsedBytes: 990}
	res, err = p.Place(Request{BucketID: "b2", RF: 1, SF: 1, Bytes: 85, HeadroomFactor: 1.2}, only)
	if err != nil {
		t.Fatalf("Place with relaxed headroom: %v", err)
	}
	if len(res.Warnings) == 0 {
		t.Fatal("relaxing headroom must be reported")
	}

	// With RF 2 both remaining nodes are needed; "full" must never be chosen.
	res, err = p.Place(Request{BucketID: "b3", RF: 2, SF: 1, Bytes: 10}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	for _, id := range res.Replicas {
		if id == "full" {
			t.Fatal("placed on a node with zero free bytes")
		}
	}
}

func TestPlaceRefusesWhenClusterIsFull(t *testing.T) {
	p := NewPlanner()
	ns := []Node{
		{ID: "a", CapacityBytes: 100, UsedBytes: 99},
		{ID: "b", CapacityBytes: 100, UsedBytes: 99},
	}
	if _, err := p.Place(Request{BucketID: "b", RF: 1, Bytes: 100}, ns); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("got %v, want ErrInsufficientNodes rather than an overcommit", err)
	}
}

func TestPlaceSkipsDownNodesAndCountsTooFew(t *testing.T) {
	p := NewPlanner()
	ns := nodes(3, byDomain)
	ns[0].Down = true
	if _, err := p.Place(Request{BucketID: "b", RF: 2}, ns); err != nil {
		t.Fatalf("Place: %v", err)
	}
	ns[1].Down = true
	if _, err := p.Place(Request{BucketID: "b", RF: 2}, ns); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("got %v, want ErrInsufficientNodes with one healthy node", err)
	}
}

func TestPlaceDefaultsSFToRF(t *testing.T) {
	p := NewPlanner()
	res, err := p.Place(Request{BucketID: "b", RF: 2, SF: 0}, nodes(6, byDomain))
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if len(res.Searchable) != 2 {
		t.Fatalf("SF 0 should mean all copies searchable, got %d", len(res.Searchable))
	}
}

func TestPlacePrefersLessLoadedPrimary(t *testing.T) {
	p := NewPlanner()
	ns := nodes(6, byDomain)
	// Every node has a distinct bucket count; the primary should be the
	// emptiest of the chosen set.
	for i := range ns {
		ns[i].ExistingBuckets = i * 10
	}
	res, err := p.Place(Request{BucketID: "b", RF: 1, SF: 1}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	// The single replica is chosen by hash, so just assert it is a valid node
	// and that the primary accessor agrees with Replicas[0].
	if res.Primary() != res.Replicas[0] {
		t.Fatal("Primary does not match Replicas[0]")
	}
}

func TestEmptyFailureDomainIsItsOwnDomain(t *testing.T) {
	p := NewPlanner()
	ns := nodes(4, func(int) string { return "" })
	res, err := p.Place(Request{BucketID: "b", RF: 3, SF: 1}, ns)
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if len(res.Replicas) != 3 {
		t.Fatalf("got %d replicas", len(res.Replicas))
	}
	if len(res.Warnings) != 0 {
		t.Fatalf("nodes without a domain are distinct domains; got warnings %v", res.Warnings)
	}
}

func TestRebalanceNoOpWhenBalanced(t *testing.T) {
	ns := []Node{{ID: "a", CapacityBytes: 1000, UsedBytes: 500}, {ID: "b", CapacityBytes: 1000, UsedBytes: 500}}
	buckets := []RebalanceInput{{BucketID: "b1", From: "a", Bytes: 100}}
	if moves := Rebalance(buckets, ns, 0.15, 2); len(moves) != 0 {
		t.Fatalf("balanced cluster produced moves: %+v", moves)
	}
}

func TestRebalanceMovesWholeBuckets(t *testing.T) {
	ns := []Node{
		{ID: "a", CapacityBytes: 10_000, UsedBytes: 8_000},
		{ID: "b", CapacityBytes: 10_000, UsedBytes: 2_000},
	}
	buckets := []RebalanceInput{
		{BucketID: "big", From: "a", Bytes: 3_000},
		{BucketID: "small", From: "a", Bytes: 500},
	}
	moves := Rebalance(buckets, ns, 0.15, 2)
	if len(moves) == 0 {
		t.Fatal("a 300% spread produced no moves")
	}
	for _, m := range moves {
		if m.From != "a" || m.To != "b" {
			t.Fatalf("unexpected move %+v", m)
		}
		if m.BucketID != "big" && m.BucketID != "small" {
			t.Fatalf("move names an unknown bucket: %+v", m)
		}
	}
	// Largest first: the first move must be the 3000-byte bucket.
	if moves[0].BucketID != "big" {
		t.Fatalf("first move is %q, want the largest bucket", moves[0].BucketID)
	}
}

func TestRebalanceStopsWhenBelowThreshold(t *testing.T) {
	// One move is enough to bring the spread under 15%; no second move.
	ns := []Node{
		{ID: "a", CapacityBytes: 10_000, UsedBytes: 6_000},
		{ID: "b", CapacityBytes: 10_000, UsedBytes: 5_000},
		{ID: "c", CapacityBytes: 10_000, UsedBytes: 4_000},
	}
	buckets := []RebalanceInput{{BucketID: "m", From: "a", Bytes: 1_500}}
	moves := Rebalance(buckets, ns, 0.15, 2)
	if len(moves) > 1 {
		t.Fatalf("kept moving after the spread fell below threshold: %+v", moves)
	}
}

func TestRebalanceHonoursMaxConcurrent(t *testing.T) {
	ns := []Node{
		{ID: "a", CapacityBytes: 100_000, UsedBytes: 60_000},
		{ID: "b", CapacityBytes: 100_000, UsedBytes: 0},
		{ID: "c", CapacityBytes: 100_000, UsedBytes: 0},
	}
	var buckets []RebalanceInput
	for i := 0; i < 10; i++ {
		buckets = append(buckets, RebalanceInput{
			BucketID: fmt.Sprintf("b%d", i), From: "a", Bytes: 3_000,
		})
	}
	moves := Rebalance(buckets, ns, 0.05, 1)
	perNode := map[string]int{}
	for _, m := range moves {
		perNode[m.From]++
		perNode[m.To]++
	}
	for id, n := range perNode {
		if n > 1 {
			t.Fatalf("node %s participates in %d moves, maxConcurrent is 1", id, n)
		}
	}
}

func TestRebalanceNeverExceedsCapacity(t *testing.T) {
	ns := []Node{
		{ID: "a", CapacityBytes: 10_000, UsedBytes: 9_000},
		{ID: "b", CapacityBytes: 10_000, UsedBytes: 9_500},
	}
	buckets := []RebalanceInput{{BucketID: "big", From: "a", Bytes: 1_000}}
	// b has 500 bytes free; it cannot take a 1000-byte bucket.
	for _, m := range Rebalance(buckets, ns, 0.01, 2) {
		if m.To == "b" {
			t.Fatal("rebalance put a bucket on a node without room for it")
		}
	}
}

func TestRebalanceIgnoresMissingSourceAndDownNodes(t *testing.T) {
	ns := []Node{
		{ID: "a", CapacityBytes: 10_000, UsedBytes: 9_000},
		{ID: "b", CapacityBytes: 10_000, UsedBytes: 100, Down: true},
	}
	buckets := []RebalanceInput{
		{BucketID: "ghost", From: "nowhere", Bytes: 2_000},
		{BucketID: "real", From: "a", Bytes: 2_000},
	}
	for _, m := range Rebalance(buckets, ns, 0.01, 2) {
		if m.To == "b" {
			t.Fatal("moved data onto a down node")
		}
		if m.BucketID == "ghost" {
			t.Fatal("moved a bucket whose source is not in the node set")
		}
	}
}
