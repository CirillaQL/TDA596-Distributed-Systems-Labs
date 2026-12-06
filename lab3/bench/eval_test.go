package bench

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"testing"
	"time"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/node"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/routing"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/utils"
)

type evalSummary struct {
	Variant        string
	Nodes          int
	SimulatedRTTMs int
	Lookups        int
	AvgHops        float64
	P95Hops        int
	AvgRounds      float64
	P95Rounds      int
	AvgLocalSteps  float64
	P95LocalSteps  int
	MaxLocalSteps  int
	ZeroLocalPct   float64
	AvgLatencyMs   float64
	P95LatencyMs   float64
	AvgTableSize   float64
	MaintRPCsPerS  float64
}

func startEvalCluster(t *testing.T, count int, rSucc int, customIDs []*big.Int, isChord bool, factory node.RouterFactory) []*node.Node {
	t.Helper()
	nodes := make([]*node.Node, 0, count)

	for i := 0; i < count; i++ {
		joinAddr := ""
		if i > 0 {
			joinAddr = nodes[0].Self().Address
		}
		var id *big.Int
		if i < len(customIDs) {
			id = customIDs[i]
		}
		n, err := node.New(node.Config{
			Address:              "127.0.0.1:0",
			ID:                   id,
			JoinAddress:          joinAddr,
			NumSuccessors:        rSucc,
			StabilizeInterval:    200 * time.Millisecond,
			FixFingersInterval:   150 * time.Millisecond,
			CheckPredInterval:    400 * time.Millisecond,
			EnableSelfListenAddr: true,
			TransportOptions: transport.Options{
				DialTimeout:    2 * time.Second,
				CallTimeout:    6 * time.Second,
				HandlerTimeout: 6 * time.Second,
			},
		}, factory)
		if err != nil {
			t.Fatalf("New node %d failed: %v", i, err)
		}
		if err := n.Start(context.Background()); err != nil {
			for _, s := range nodes {
				_ = s.Stop()
			}
			t.Fatalf("Start node %d failed: %v", i, err)
		}
		nodes = append(nodes, n)
	}

	waitConverged(t, nodes, 15*time.Second)

	// Fully populate routing tables at RTT=0 before applying simulated latency.
	populateRounds := 20
	if isChord {
		populateRounds = ring.KeyBits
	}
	for round := 0; round < populateRounds; round++ {
		for _, n := range nodes {
			n.Router().Maintain(context.Background())
		}
	}
	return nodes
}

func waitConverged(t *testing.T, nodes []*node.Node, timeout time.Duration) {
	t.Helper()
	sorted := make([]*node.Node, len(nodes))
	copy(sorted, nodes)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Self().ID.Cmp(sorted[j].Self().ID) < 0
	})
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		for i, n := range sorted {
			wantSucc := sorted[(i+1)%len(sorted)].Self()
			wantPred := sorted[(i-1+len(sorted))%len(sorted)].Self()
			succs := n.Successors()
			pred := n.Predecessor()
			if len(succs) == 0 || !succs[0].Equal(wantSucc) || pred == nil || !pred.Equal(wantPred) {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("cluster of %d nodes failed to converge within %v", len(nodes), timeout)
}

func runEval(t *testing.T, variant string, count int, rtt time.Duration, lookups int, factory node.RouterFactory) evalSummary {
	t.Helper()
	nodes := startEvalCluster(t, count, 4, nil, variant == "Chord", factory)
	defer func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}()

	// Measure steady-state background maintenance traffic over 1 second (at RTT=0).
	for _, n := range nodes {
		n.Transport().ResetStats()
	}
	time.Sleep(1 * time.Second)
	var maintRPCs int64
	for _, n := range nodes {
		maintRPCs += n.Transport().Stats().SentCalls
	}

	if rtt > 0 {
		for _, n := range nodes {
			n.Transport().SetSimulatedRTT(rtt)
		}
	}

	hops := make([]int, 0, lookups)
	roundCounts := make([]int, 0, lookups)
	localSteps := make([]int, 0, lookups)
	latencies := make([]float64, 0, lookups)
	zeroLocal := 0

	for i := 0; i < lookups; i++ {
		key := ring.HashString(fmt.Sprintf("bench-key-%d-%d", count, i))
		querier := nodes[i%len(nodes)]
		start := time.Now()
		res, err := querier.Router().FindSuccessor(context.Background(), key)
		elapsed := float64(time.Since(start).Microseconds()) / 1000.0
		if err != nil {
			t.Fatalf("%s lookup %d failed: %v", variant, i, err)
		}
		hops = append(hops, res.Hops)
		roundCounts = append(roundCounts, res.Rounds)
		localSteps = append(localSteps, res.LocalSteps)
		latencies = append(latencies, elapsed)
		if res.LocalSteps == 0 {
			zeroLocal++
		}
	}

	var totalTable int
	for _, n := range nodes {
		totalTable += n.Router().RoutingTableSize()
	}

	return evalSummary{
		Variant:        variant,
		Nodes:          count,
		SimulatedRTTMs: int(rtt / time.Millisecond),
		Lookups:        lookups,
		AvgHops:        avgInt(hops),
		P95Hops:        p95Int(hops),
		AvgRounds:      avgInt(roundCounts),
		P95Rounds:      p95Int(roundCounts),
		AvgLocalSteps:  avgInt(localSteps),
		P95LocalSteps:  p95Int(localSteps),
		MaxLocalSteps:  maxInt(localSteps),
		ZeroLocalPct:   100.0 * float64(zeroLocal) / float64(lookups),
		AvgLatencyMs:   avgFloat(latencies),
		P95LatencyMs:   p95Float(latencies),
		AvgTableSize:   float64(totalTable) / float64(count),
		MaintRPCsPerS:  float64(maintRPCs) / float64(count),
	}
}

func TestCompareChordVsKademlia(t *testing.T) {
	_ = utils.InitLogger("error")

	chordFactory := func(view routing.RingView, client transport.Client) routing.Router {
		return routing.NewFingerRouter(view, client)
	}
	kadBaseFactory := func(view routing.RingView, client transport.Client) routing.Router {
		return routing.NewKademliaRouter(view, client, routing.KademliaOptions{
			K:                     8,
			Alpha:                 3,
			OptimizeShortlist:     false,
			OptimizeSuccessorSkip: false,
		})
	}
	kadOptFactory := func(view routing.RingView, client transport.Client) routing.Router {
		return routing.NewKademliaRouter(view, client, routing.KademliaOptions{
			K:                     8,
			Alpha:                 3,
			OptimizeShortlist:     true,
			OptimizeSuccessorSkip: true,
		})
	}

	variants := []struct {
		name    string
		factory node.RouterFactory
	}{
		{"Chord", chordFactory},
		{"Kademlia-Base", kadBaseFactory},
		{"Kademlia-Opt", kadOptFactory},
	}

	t.Run("UniformScaling", func(t *testing.T) {
		t.Log("=== Experiment 1: Uniform Ring Scaling (RTT=0ms, 100 lookups) ===")
		t.Log("Variant       | N  | RTT | AvgHops | P95Hops | AvgRounds | P95Rounds | AvgLocal | P95Local | MaxLocal | ZeroLocal% | AvgLat(ms) | P95Lat(ms) | TableSize | MaintRPC/s")
		for _, n := range []int{8, 16, 32} {
			for _, v := range variants {
				s := runEval(t, v.name, n, 0, 100, v.factory)
				logSummary(t, s)
			}
		}
	})

	t.Run("SimulatedLatency", func(t *testing.T) {
		t.Log("=== Experiment 2: Realistic Network Latency (N=16 & N=32, RTT=15ms, 50 lookups) ===")
		t.Log("Variant       | N  | RTT | AvgHops | P95Hops | AvgRounds | P95Rounds | AvgLocal | P95Local | MaxLocal | ZeroLocal% | AvgLat(ms) | P95Lat(ms) | TableSize | MaintRPC/s")
		for _, n := range []int{16, 32} {
			for _, v := range variants {
				s := runEval(t, v.name, n, 15*time.Millisecond, 50, v.factory)
				logSummary(t, s)
			}
		}
	})

	// Experiment 3: Power-of-2 Carry Boundary Worst-Case Local Search (N=17).
	// Nodes at base+0 .. base+15 and base+32; target = base+16 has XOR=16 to base+0 (closest!)
	// vs XOR=31 to base+15 and XOR=48 to base+32 (true owner), forcing baseline to walk across the whole cluster.
	t.Run("BoundaryWorstCase", func(t *testing.T) {
		t.Log("=== Experiment 3: Power-of-2 Boundary Worst-Case Local Search (N=17, RTT=0ms) ===")
		base := new(big.Int).Lsh(big.NewInt(1), 159)
		boundaryIDs := make([]*big.Int, 0, 17)
		for i := 0; i < 16; i++ {
			boundaryIDs = append(boundaryIDs, new(big.Int).Add(base, big.NewInt(int64(i))))
		}
		boundaryIDs = append(boundaryIDs, new(big.Int).Add(base, big.NewInt(32)))
		target := new(big.Int).Add(base, big.NewInt(16))

		for _, v := range variants[1:] {
			nodes := startEvalCluster(t, len(boundaryIDs), 4, boundaryIDs, false, v.factory)
			var localSteps []int
			for _, q := range nodes {
				res, err := q.Router().FindSuccessor(context.Background(), target)
				if err != nil {
					t.Fatalf("boundary lookup failed: %v", err)
				}
				if res.Owner.ID.Cmp(boundaryIDs[16]) != 0 {
					t.Fatalf("wrong owner on boundary lookup: got %v, want %v", res.Owner.ID, boundaryIDs[16])
				}
				localSteps = append(localSteps, res.LocalSteps)
			}
			for _, n := range nodes {
				_ = n.Stop()
			}
			t.Logf("%-13s | Power-of-2 boundary (target=2^159+16, owner=2^159+32) local steps across 17 queriers: avg=%.2f p95=%d max=%d",
				v.name, avgInt(localSteps), p95Int(localSteps), maxInt(localSteps))
		}
	})
}

func logSummary(t *testing.T, s evalSummary) {
	t.Helper()
	t.Logf("%-13s | %-2d | %-3d | %-7.2f | %-7d | %-9.2f | %-9d | %-8.2f | %-8d | %-8d | %-10.1f | %-10.2f | %-10.2f | %-9.2f | %-10.2f",
		s.Variant, s.Nodes, s.SimulatedRTTMs, s.AvgHops, s.P95Hops,
		s.AvgRounds, s.P95Rounds, s.AvgLocalSteps, s.P95LocalSteps, s.MaxLocalSteps,
		s.ZeroLocalPct, s.AvgLatencyMs, s.P95LatencyMs, s.AvgTableSize, s.MaintRPCsPerS)
}

func avgInt(xs []int) float64 {
	if len(xs) == 0 {
		return 0
	}
	sum := 0
	for _, x := range xs {
		sum += x
	}
	return float64(sum) / float64(len(xs))
}

func p95Int(xs []int) int {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]int(nil), xs...)
	sort.Ints(cp)
	idx := int(0.95 * float64(len(cp)-1))
	return cp[idx]
}

func maxInt(xs []int) int {
	m := 0
	for _, x := range xs {
		if x > m {
			m = x
		}
	}
	return m
}

func avgFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sum := 0.0
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}

func p95Float(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]float64(nil), xs...)
	sort.Float64s(cp)
	idx := int(0.95 * float64(len(cp)-1))
	return cp[idx]
}
