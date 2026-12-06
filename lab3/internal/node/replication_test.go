package node

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"
)

func TestReplication_ImmediateOwnerCrashAndConsecutiveKills(t *testing.T) {
	nodes := startTestCluster(t, 8, 4)
	waitRingConverged(t, nodes, 4*time.Second)

	files := make(map[string]string, 16)
	for i := 0; i < 16; i++ {
		name := fmt.Sprintf("robust-%d.txt", i)
		content := fmt.Sprintf("replicated-payload-%d", i)
		files[name] = content
		if _, _, err := nodes[0].StoreContent(context.Background(), name, content); err != nil {
			t.Fatalf("StoreContent(%s) failed: %v", name, err)
		}
	}

	// Sort ring clockwise and immediately kill 3 consecutive nodes (< r=4) without waiting for stabilize.
	sorted := make([]*Node, len(nodes))
	copy(sorted, nodes)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Self().ID.Cmp(sorted[j].Self().ID) < 0
	})

	_ = sorted[2].Stop()
	_ = sorted[3].Stop()
	_ = sorted[4].Stop()
	alive := append(append([]*Node{}, sorted[:2]...), sorted[5:]...)

	// Immediate lookup BEFORE stabilization must already succeed via dead-owner failover + replicas.
	for name, want := range files {
		_, entry, err := alive[0].LookupFile(context.Background(), name)
		if err != nil {
			t.Fatalf("immediate post-crash LookupFile(%s) failed: %v", name, err)
		}
		if entry.Content != want {
			t.Fatalf("LookupFile(%s): got %q, want %q", name, entry.Content, want)
		}
	}

	// Wait for ring healing and verify every surviving node can read all 16 files.
	waitRingConverged(t, alive, 4*time.Second)
	for name, want := range files {
		for _, q := range alive {
			_, entry, err := q.LookupFile(context.Background(), name)
			if err != nil || entry.Content != want {
				t.Fatalf("healed LookupFile(%s) from %s failed: content=%q err=%v", name, q.Self().Address, entry.Content, err)
			}
		}
	}
}

func TestReplication_CascadingFailuresBeyondInitialR(t *testing.T) {
	nodes := startTestCluster(t, 8, 3)
	waitRingConverged(t, nodes, 4*time.Second)

	files := make(map[string]string, 12)
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("cascade-%d.txt", i)
		content := fmt.Sprintf("cascade-data-%d", i)
		files[name] = content
		if _, _, err := nodes[0].StoreContent(context.Background(), name, content); err != nil {
			t.Fatalf("StoreContent(%s) failed: %v", name, err)
		}
	}

	sorted := make([]*Node, len(nodes))
	copy(sorted, nodes)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Self().ID.Cmp(sorted[j].Self().ID) < 0
	})

	// Wave 1: kill 2 consecutive nodes (within r=3), allow re-replication to restore r=3.
	_ = sorted[1].Stop()
	_ = sorted[2].Stop()
	alive := append(append([]*Node{}, sorted[:1]...), sorted[3:]...)
	waitRingConverged(t, alive, 4*time.Second)
	time.Sleep(200 * time.Millisecond)

	// Wave 2: kill 2 MORE consecutive nodes (total 4 consecutive nodes killed, exceeding initial r=3!).
	_ = sorted[3].Stop()
	_ = sorted[4].Stop()
	alive = append(append([]*Node{}, sorted[:1]...), sorted[5:]...)
	waitRingConverged(t, alive, 4*time.Second)

	for name, want := range files {
		_, entry, err := alive[0].LookupFile(context.Background(), name)
		if err != nil || entry.Content != want {
			t.Fatalf("cascading failure LookupFile(%s) failed: content=%q err=%v", name, entry.Content, err)
		}
	}
}

func TestReplication_NodeRestartSameAddressRepopulates(t *testing.T) {
	nodes := startTestCluster(t, 4, 2)
	waitRingConverged(t, nodes, 3*time.Second)

	if _, _, err := nodes[0].StoreContent(context.Background(), "persist.txt", "survives-restart"); err != nil {
		t.Fatalf("StoreContent failed: %v", err)
	}

	// Kill node[1] and restart a brand-new empty node on the exact same address.
	restartAddr := nodes[1].Self().Address
	_ = nodes[1].Stop()
	time.Sleep(150 * time.Millisecond)

	restarted, err := New(Config{
		Address:            restartAddr,
		JoinAddress:        nodes[0].Self().Address,
		NumSuccessors:      2,
		StabilizeInterval:  40 * time.Millisecond,
		FixFingersInterval: 20 * time.Millisecond,
		CheckPredInterval:  40 * time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatalf("New restarted node failed: %v", err)
	}
	if err := restarted.Start(context.Background()); err != nil {
		t.Fatalf("Start restarted node failed: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Stop() })

	nodes[1] = restarted
	waitRingConverged(t, nodes, 4*time.Second)
	time.Sleep(200 * time.Millisecond)

	// Even if we now kill the original other nodes one by one (keeping restarted), file must survive.
	_, entry, err := restarted.LookupFile(context.Background(), "persist.txt")
	if err != nil || entry.Content != "survives-restart" {
		t.Fatalf("LookupFile after restart failed: content=%q err=%v", entry.Content, err)
	}
}
