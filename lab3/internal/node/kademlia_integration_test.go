package node

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/routing"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
)

func startKademliaCluster(t *testing.T, count, rSucc int, kOpts routing.KademliaOptions) []*Node {
	t.Helper()
	nodes := make([]*Node, 0, count)
	factory := func(view routing.RingView, client transport.Client) routing.Router {
		return routing.NewKademliaRouter(view, client, kOpts)
	}

	for i := 0; i < count; i++ {
		joinAddr := ""
		if i > 0 {
			joinAddr = nodes[0].Self().Address
		}
		n, err := New(Config{
			Address:              "127.0.0.1:0",
			JoinAddress:          joinAddr,
			NumSuccessors:        rSucc,
			StabilizeInterval:    40 * time.Millisecond,
			FixFingersInterval:   40 * time.Millisecond,
			CheckPredInterval:    40 * time.Millisecond,
			EnableSelfListenAddr: true,
		}, factory)
		if err != nil {
			t.Fatalf("New kademlia node %d failed: %v", i, err)
		}
		if err := n.Start(context.Background()); err != nil {
			for _, started := range nodes {
				_ = started.Stop()
			}
			t.Fatalf("Start kademlia node %d failed: %v", i, err)
		}
		nodes = append(nodes, n)
	}

	t.Cleanup(func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	})
	return nodes
}

func TestKademliaNode_RingStoreLookupAndFaultTolerance(t *testing.T) {
	nodes := startKademliaCluster(t, 8, 4, routing.KademliaOptions{
		K:                     8,
		Alpha:                 3,
		OptimizeShortlist:     false,
		OptimizeSuccessorSkip: false,
	})
	waitRingConverged(t, nodes, 4*time.Second)

	files := make(map[string]string, 12)
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("kad-doc-%d.txt", i)
		content := fmt.Sprintf("kademlia-payload-%d", i)
		files[name] = content
		if _, _, err := nodes[i%len(nodes)].StoreContent(context.Background(), name, content); err != nil {
			t.Fatalf("StoreContent(%s) failed: %v", name, err)
		}
	}

	for name, want := range files {
		for _, q := range nodes {
			_, entry, err := q.LookupFile(context.Background(), name)
			if err != nil || entry.Content != want {
				t.Fatalf("LookupFile(%s) failed: got=%q err=%v", name, entry.Content, err)
			}
		}
	}

	if !strings.Contains(nodes[0].FormatState(), "Bucket[") {
		t.Fatalf("expected k-bucket output in PrintState:\n%s", nodes[0].FormatState())
	}

	// Kill 3 consecutive nodes and verify Phase 2 replicas still survive under Kademlia routing.
	sorted := make([]*Node, len(nodes))
	copy(sorted, nodes)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Self().ID.Cmp(sorted[j].Self().ID) < 0
	})
	_ = sorted[1].Stop()
	_ = sorted[2].Stop()
	_ = sorted[3].Stop()
	alive := append(append([]*Node{}, sorted[:1]...), sorted[4:]...)
	waitRingConverged(t, alive, 4*time.Second)

	for name, want := range files {
		_, entry, err := alive[0].LookupFile(context.Background(), name)
		if err != nil || entry.Content != want {
			t.Fatalf("post-crash Kademlia LookupFile(%s) failed: got=%q err=%v", name, entry.Content, err)
		}
	}
}
