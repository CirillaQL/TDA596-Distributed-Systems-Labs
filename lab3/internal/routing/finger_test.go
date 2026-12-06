package routing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
)

type mockRingView struct {
	mu    sync.RWMutex
	self  ring.NodeRef
	pred  *ring.NodeRef
	succs []ring.NodeRef
}

func (m *mockRingView) Self() ring.NodeRef { return m.self.Clone() }
func (m *mockRingView) Predecessor() *ring.NodeRef {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.pred == nil {
		return nil
	}
	c := m.pred.Clone()
	return &c
}
func (m *mockRingView) Successors() []ring.NodeRef {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ring.NodeRef, len(m.succs))
	for i, s := range m.succs {
		out[i] = s.Clone()
	}
	return out
}
func (m *mockRingView) GetRemotePredecessor(context.Context, string) (*ring.NodeRef, error) {
	return nil, nil
}
func (m *mockRingView) GetRemoteSuccessors(context.Context, string) ([]ring.NodeRef, error) {
	return nil, nil
}
func (m *mockRingView) Ping(context.Context, string) error { return nil }

type mockNetwork struct {
	mu      sync.RWMutex
	routers map[string]*FingerRouter
	dead    map[string]bool
}

func (n *mockNetwork) Call(ctx context.Context, addr, method string, req, reply any) error {
	n.mu.RLock()
	if n.dead[addr] {
		n.mu.RUnlock()
		return errors.New("connection refused")
	}
	r, ok := n.routers[addr]
	n.mu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown peer %s", addr)
	}
	if method != RPCFindSuccessorStep {
		return fmt.Errorf("unknown method %s", method)
	}

	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	var stepReq FindSuccessorStepReq
	if err := json.Unmarshal(b, &stepReq); err != nil {
		return err
	}
	resp, err := r.handleFindSuccessorStep(ctx, stepReq)
	if err != nil {
		return err
	}
	rb, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	return json.Unmarshal(rb, reply)
}

func setupMockRing(t *testing.T, nNodes int, rSucc int) (*mockNetwork, []ring.NodeRef, []*FingerRouter) {
	t.Helper()
	netw := &mockNetwork{
		routers: make(map[string]*FingerRouter),
		dead:    make(map[string]bool),
	}

	nodes := make([]ring.NodeRef, nNodes)
	for i := 0; i < nNodes; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", 5000+i)
		nodes[i] = ring.NodeRef{Address: addr, ID: ring.HashString(addr)}
	}
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID.Cmp(nodes[j].ID) < 0
	})

	routers := make([]*FingerRouter, nNodes)
	for i := 0; i < nNodes; i++ {
		succs := make([]ring.NodeRef, 0, rSucc)
		for k := 1; k <= rSucc && k < nNodes; k++ {
			succs = append(succs, nodes[(i+k)%nNodes])
		}
		if len(succs) == 0 {
			succs = []ring.NodeRef{nodes[i]}
		}
		pred := nodes[(i-1+nNodes)%nNodes]
		view := &mockRingView{
			self:  nodes[i],
			pred:  &pred,
			succs: succs,
		}
		r := NewFingerRouter(view, netw)
		r.OnCreate()
		routers[i] = r
		netw.routers[nodes[i].Address] = r
	}

	// Populate all 160 fingers across all nodes via Maintain.
	for round := 0; round < ring.KeyBits; round++ {
		for _, r := range routers {
			r.Maintain(context.Background())
		}
	}

	return netw, nodes, routers
}

func expectedOwner(nodes []ring.NodeRef, key *big.Int) ring.NodeRef {
	for _, n := range nodes {
		if n.ID.Cmp(key) >= 0 {
			return n
		}
	}
	return nodes[0]
}

func TestFingerRouter_IterativeLookupAndFormatting(t *testing.T) {
	_, nodes, routers := setupMockRing(t, 16, 4)

	for i := 0; i < 40; i++ {
		key := ring.HashString(fmt.Sprintf("file-%d.txt", i))
		want := expectedOwner(nodes, key)

		res, err := routers[i%len(routers)].FindSuccessor(context.Background(), key)
		if err != nil {
			t.Fatalf("FindSuccessor failed: %v", err)
		}
		if !res.Owner.Equal(want) {
			t.Fatalf("key %d: got owner %s, want %s", i, res.Owner.Address, want.Address)
		}
		if res.Hops > 16 {
			t.Fatalf("unexpectedly high hops %d on 16-node ring", res.Hops)
		}
	}

	state := routers[0].FormatRoutingState()
	if !strings.Contains(state, "Finger[1]:") {
		t.Fatalf("expected Finger[1] in formatted state, got:\n%s", state)
	}
	if routers[0].RoutingTableSize() == 0 {
		t.Fatalf("expected non-zero routing table size")
	}
}

func TestFingerRouter_DeadHopFallbackAndJoin(t *testing.T) {
	netw, nodes, routers := setupMockRing(t, 8, 4)

	// Kill a mid-ring node while fingers still point to it.
	victim := nodes[4]
	netw.mu.Lock()
	netw.dead[victim.Address] = true
	netw.mu.Unlock()

	key := new(big.Int).Add(victim.ID, big.NewInt(1))
	res, err := routers[0].FindSuccessor(context.Background(), key)
	if err != nil {
		t.Fatalf("lookup with dead intermediate finger failed: %v", err)
	}
	want := nodes[5]
	if !res.Owner.Equal(want) {
		t.Fatalf("got owner %s, want %s", res.Owner.Address, want.Address)
	}

	// Verify OnJoin discovers correct successor via bootstrap node.
	joinAddr := "127.0.0.1:9999"
	joinNode := ring.NodeRef{Address: joinAddr, ID: ring.HashString(joinAddr)}
	joinView := &mockRingView{self: joinNode}
	joinRouter := NewFingerRouter(joinView, netw)

	succ, err := joinRouter.OnJoin(context.Background(), nodes[0])
	if err != nil {
		t.Fatalf("OnJoin failed: %v", err)
	}
	// If expected owner happens to be the dead victim, skip strict match on victim.
	exp := expectedOwner(nodes, joinNode.ID)
	if !exp.Equal(victim) && !succ.Equal(exp) {
		t.Fatalf("OnJoin got successor %s, want %s", succ.Address, exp.Address)
	}
}

func TestFingerRouter_ConcurrentMaintainAndLookupRaceFree(t *testing.T) {
	_, _, routers := setupMockRing(t, 8, 4)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		r := routers[i]
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				r.Maintain(context.Background())
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				key := ring.HashString(fmt.Sprintf("concurrent-%d.txt", j))
				if _, err := r.FindSuccessor(context.Background(), key); err != nil {
					t.Errorf("concurrent FindSuccessor failed: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
