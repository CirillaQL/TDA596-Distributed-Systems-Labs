package node

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
)

func startTestCluster(t *testing.T, count int, rSucc int) []*Node {
	t.Helper()
	nodes := make([]*Node, 0, count)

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
			FixFingersInterval:   20 * time.Millisecond,
			CheckPredInterval:    40 * time.Millisecond,
			EnableSelfListenAddr: true,
		}, nil)
		if err != nil {
			t.Fatalf("New node %d failed: %v", i, err)
		}
		if err := n.Start(context.Background()); err != nil {
			for _, started := range nodes {
				_ = started.Stop()
			}
			t.Fatalf("Start node %d failed: %v", i, err)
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

func waitRingConverged(t *testing.T, nodes []*Node, timeout time.Duration) {
	t.Helper()
	sorted := make([]*Node, len(nodes))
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
		time.Sleep(30 * time.Millisecond)
	}

	var diag strings.Builder
	for _, n := range sorted {
		diag.WriteString(n.FormatState())
		diag.WriteString("---\n")
	}
	t.Fatalf("ring did not converge within %v:\n%s", timeout, diag.String())
}

func TestNode_RingFormationStoreLookupAndMigration(t *testing.T) {
	nodes := startTestCluster(t, 4, 4)
	waitRingConverged(t, nodes, 3*time.Second)

	// Upload files through a 4-node ring.
	tmpDir := t.TempDir()
	files := map[string]string{
		"Hello.txt":  "hello chord",
		"Alpha.txt":  "alpha data",
		"Beta.txt":   "beta data",
		"Gamma.txt":  "gamma data",
		"Delta.txt":  "delta data",
		"Omega.txt":  "omega data",
		"Report.txt": "distributed systems",
	}
	for name, content := range files {
		p := filepath.Join(tmpDir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		if _, _, err := nodes[0].StoreLocalFile(context.Background(), p); err != nil {
			t.Fatalf("StoreLocalFile(%s) failed: %v", name, err)
		}
	}

	// Join 4 more nodes (total 8 nodes) and verify ownership migration keeps all files accessible.
	for i := 0; i < 4; i++ {
		n, err := New(Config{
			Address:              "127.0.0.1:0",
			JoinAddress:          nodes[0].Self().Address,
			NumSuccessors:        4,
			StabilizeInterval:    40 * time.Millisecond,
			FixFingersInterval:   20 * time.Millisecond,
			CheckPredInterval:    40 * time.Millisecond,
			EnableSelfListenAddr: true,
		}, nil)
		if err != nil {
			t.Fatalf("New extra node failed: %v", err)
		}
		if err := n.Start(context.Background()); err != nil {
			t.Fatalf("Start extra node failed: %v", err)
		}
		t.Cleanup(func() { _ = n.Stop() })
		nodes = append(nodes, n)
	}
	waitRingConverged(t, nodes, 4*time.Second)

	for name, wantContent := range files {
		for _, querier := range nodes {
			_, entry, err := querier.LookupFile(context.Background(), name)
			if err != nil {
				t.Fatalf("LookupFile(%s) from %s failed: %v", name, querier.Self().Address, err)
			}
			if entry.Content != wantContent {
				t.Fatalf("LookupFile(%s): got %q, want %q", name, entry.Content, wantContent)
			}
		}
	}

	// Verify interactive command loop handles StoreFile, Lookup, and PrintState.
	var out bytes.Buffer
	extraPath := filepath.Join(tmpDir, "CLI.txt")
	_ = os.WriteFile(extraPath, []byte("from-cli"), 0o600)
	cmds := fmt.Sprintf("StoreFile %s\nLookup CLI.txt\nPrintState\n", extraPath)
	if err := nodes[0].RunCommandLoop(context.Background(), strings.NewReader(cmds), &out); err != nil {
		t.Fatalf("RunCommandLoop failed: %v", err)
	}
	output := out.String()
	if !strings.Contains(output, "Stored CLI.txt") || !strings.Contains(output, "from-cli") || !strings.Contains(output, "Successors (4):") {
		t.Fatalf("unexpected CLI output:\n%s", output)
	}
}

func TestNode_FaultRecoveryOnNodeKills(t *testing.T) {
	nodes := startTestCluster(t, 8, 4)
	waitRingConverged(t, nodes, 4*time.Second)

	// Kill 2 nodes (within r=4 fault tolerance).
	_ = nodes[2].Stop()
	_ = nodes[5].Stop()

	alive := make([]*Node, 0, 6)
	for i, n := range nodes {
		if i == 2 || i == 5 {
			continue
		}
		alive = append(alive, n)
	}

	waitRingConverged(t, alive, 4*time.Second)

	// Upload and verify lookups across the healed 6-node ring.
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("post-crash-%d.txt", i)
		payload := fmt.Sprintf("value-%d", i)
		owner, _, err := alive[0].StoreContent(context.Background(), name, payload)
		if err != nil {
			t.Fatalf("StoreContent(%s) after crash failed: %v", name, err)
		}
		res, entry, err := alive[len(alive)-1].LookupFile(context.Background(), name)
		if err != nil {
			t.Fatalf("LookupFile(%s) after crash failed: %v", name, err)
		}
		if !res.Owner.Equal(owner) || entry.Content != payload {
			t.Fatalf("mismatch for %s: owner=%s want=%s content=%q", name, ring.FormatID(res.Owner.ID), ring.FormatID(owner.ID), entry.Content)
		}
	}
}
