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

func TestBucketTable_InsertLRUReplaceAndClosest(t *testing.T) {
	self := ring.NodeRef{Address: "127.0.0.1:4000", ID: big.NewInt(0)}
	bt := NewBucketTable(self, 2)

	p1 := ring.NodeRef{Address: "127.0.0.1:4001", ID: big.NewInt(0b1000)}
	p2 := ring.NodeRef{Address: "127.0.0.1:4002", ID: big.NewInt(0b1001)}
	p3 := ring.NodeRef{Address: "127.0.0.1:4003", ID: big.NewInt(0b1010)}

	if _, head := bt.TryInsert(p1); head != nil {
		t.Fatalf("unexpected eviction on p1")
	}
	if _, head := bt.TryInsert(p2); head != nil {
		t.Fatalf("unexpected eviction on p2")
	}

	// Re-inserting p1 moves it to tail so p2 becomes LRU head.
	if _, head := bt.TryInsert(p1); head != nil {
		t.Fatalf("unexpected eviction on refresh p1")
	}

	idx, head := bt.TryInsert(p3)
	if head == nil || !head.Equal(p2) {
		t.Fatalf("expected LRU head p2, got %+v", head)
	}
	bt.ReplaceHead(idx, *head, p3)

	closest := bt.Closest(big.NewInt(0b1011), 2, nil)
	if len(closest) != 2 || !closest[0].Equal(p3) || !closest[1].Equal(p1) {
		t.Fatalf("unexpected XOR closest order: %+v", closest)
	}
	if bt.Size() != 2 || !strings.Contains(bt.FormatState(), "Bucket[3]") {
		t.Fatalf("unexpected size/state: size=%d state=%s", bt.Size(), bt.FormatState())
	}
}

type kadMockNetwork struct {
	mu      sync.RWMutex
	routers map[string]*KademliaRouter
	views   map[string]*kadMockView
	dead    map[string]bool
}

type kadMockView struct {
	net   *kadMockNetwork
	self  ring.NodeRef
	pred  ring.NodeRef
	succs []ring.NodeRef
}

func (v *kadMockView) Self() ring.NodeRef { return v.self.Clone() }
func (v *kadMockView) Predecessor() *ring.NodeRef {
	c := v.pred.Clone()
	return &c
}
func (v *kadMockView) Successors() []ring.NodeRef {
	out := make([]ring.NodeRef, len(v.succs))
	for i, s := range v.succs {
		out[i] = s.Clone()
	}
	return out
}
func (v *kadMockView) GetRemotePredecessor(_ context.Context, addr string) (*ring.NodeRef, error) {
	v.net.mu.RLock()
	defer v.net.mu.RUnlock()
	if v.net.dead[addr] {
		return nil, errors.New("dead peer")
	}
	peer, ok := v.net.views[addr]
	if !ok {
		return nil, errors.New("unknown peer")
	}
	c := peer.pred.Clone()
	return &c, nil
}
func (v *kadMockView) GetRemoteSuccessors(_ context.Context, addr string) ([]ring.NodeRef, error) {
	v.net.mu.RLock()
	defer v.net.mu.RUnlock()
	if v.net.dead[addr] {
		return nil, errors.New("dead peer")
	}
	peer, ok := v.net.views[addr]
	if !ok {
		return nil, errors.New("unknown peer")
	}
	return peer.Successors(), nil
}
func (v *kadMockView) Ping(_ context.Context, addr string) error {
	v.net.mu.RLock()
	defer v.net.mu.RUnlock()
	if v.net.dead[addr] {
		return errors.New("dead peer")
	}
	return nil
}

func (n *kadMockNetwork) Call(ctx context.Context, addr, method string, req, reply any) error {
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
	if method != RPCKademliaFindNode {
		return fmt.Errorf("unknown method %s", method)
	}
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	var fnReq FindNodeReq
	if err := json.Unmarshal(b, &fnReq); err != nil {
		return err
	}
	resp, err := r.handleFindNode(ctx, fnReq)
	if err != nil {
		return err
	}
	rb, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	return json.Unmarshal(rb, reply)
}

func setupKademliaMockRing(t *testing.T, nNodes int, opts KademliaOptions) (*kadMockNetwork, []ring.NodeRef, []*KademliaRouter) {
	t.Helper()
	netw := &kadMockNetwork{
		routers: make(map[string]*KademliaRouter),
		views:   make(map[string]*kadMockView),
		dead:    make(map[string]bool),
	}

	nodes := make([]ring.NodeRef, nNodes)
	for i := 0; i < nNodes; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", 6000+i)
		nodes[i] = ring.NodeRef{Address: addr, ID: ring.HashString(addr)}
	}
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID.Cmp(nodes[j].ID) < 0
	})

	routers := make([]*KademliaRouter, nNodes)
	for i := 0; i < nNodes; i++ {
		succs := make([]ring.NodeRef, 0, 4)
		for k := 1; k <= 4 && k < nNodes; k++ {
			succs = append(succs, nodes[(i+k)%nNodes])
		}
		view := &kadMockView{
			net:   netw,
			self:  nodes[i],
			pred:  nodes[(i-1+nNodes)%nNodes],
			succs: succs,
		}
		r := NewKademliaRouter(view, netw, opts)
		r.OnCreate()
		routers[i] = r
		netw.views[nodes[i].Address] = view
		netw.routers[nodes[i].Address] = r
	}

	// Seed each node's k-buckets with its neighbors and run refresh rounds.
	for i, r := range routers {
		r.ObservePeer(nodes[(i+1)%nNodes])
		r.ObservePeer(nodes[(i-1+nNodes)%nNodes])
		r.ObservePeer(nodes[(i+nNodes/2)%nNodes])
	}
	for round := 0; round < 4; round++ {
		for _, r := range routers {
			r.Maintain(context.Background())
		}
	}

	return netw, nodes, routers
}

func TestKademliaRouter_LookupMatchesChordOwnership(t *testing.T) {
	for _, opt := range []bool{false, true} {
		name := "baseline"
		if opt {
			name = "optimized"
		}
		t.Run(name, func(t *testing.T) {
			_, nodes, routers := setupKademliaMockRing(t, 16, KademliaOptions{
				K:                     8,
				Alpha:                 3,
				OptimizeShortlist:     opt,
				OptimizeSuccessorSkip: opt,
			})

			for i := 0; i < 40; i++ {
				key := ring.HashString(fmt.Sprintf("kad-file-%d.txt", i))
				want := expectedOwner(nodes, key)

				res, err := routers[i%len(routers)].FindSuccessor(context.Background(), key)
				if err != nil {
					t.Fatalf("FindSuccessor failed: %v", err)
				}
				if !res.Owner.Equal(want) {
					t.Fatalf("key %d: got owner %s, want %s", i, res.Owner.Address, want.Address)
				}
			}
		})
	}
}

func TestKademliaRouter_ConcurrentLookupAndMaintainRaceFree(t *testing.T) {
	_, _, routers := setupKademliaMockRing(t, 12, KademliaOptions{K: 8, Alpha: 3})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		r := routers[i]
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				r.Maintain(context.Background())
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				key := ring.HashString(fmt.Sprintf("race-key-%d", j))
				if _, err := r.FindSuccessor(context.Background(), key); err != nil {
					t.Errorf("concurrent FindSuccessor failed: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
