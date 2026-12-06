package routing

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
)

const (
	RPCFindSuccessorStep = "Chord.FindSuccessorStep"
	defaultMaxSteps      = 64
)

var ErrLookupFailed = errors.New("routing: lookup exceeded max steps or all hops failed")

type FindSuccessorStepReq struct {
	ID       *big.Int `json:"id"`
	Excluded []string `json:"excluded,omitempty"`
}

type FindSuccessorStepResp struct {
	Found bool         `json:"found"`
	Node  ring.NodeRef `json:"node"`
}

// FingerRouter implements standard 1-indexed 160-bit Chord finger routing.
type FingerRouter struct {
	view     RingView
	client   transport.Client
	maxSteps int

	mu         sync.RWMutex
	fingers    [ring.KeyBits + 1]ring.NodeRef
	nextFinger int
}

var _ Router = (*FingerRouter)(nil)

func NewFingerRouter(view RingView, client transport.Client) *FingerRouter {
	return &FingerRouter{
		view:       view,
		client:     client,
		maxSteps:   defaultMaxSteps,
		nextFinger: 1,
	}
}

func (r *FingerRouter) RegisterRPCs(t *transport.TCPTransport) {
	t.Register(RPCFindSuccessorStep, transport.TypedHandler(r.handleFindSuccessorStep))
}

func (r *FingerRouter) OnCreate() {
	self := r.view.Self()
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 1; i <= ring.KeyBits; i++ {
		r.fingers[i] = self.Clone()
	}
	r.nextFinger = 1
}

func (r *FingerRouter) OnJoin(ctx context.Context, bootstrap ring.NodeRef) (ring.NodeRef, error) {
	self := r.view.Self()
	res, err := r.findIterative(ctx, bootstrap, self.ID, nil)
	if err != nil {
		return ring.NodeRef{}, err
	}

	r.mu.Lock()
	for i := 1; i <= ring.KeyBits; i++ {
		r.fingers[i] = res.Owner.Clone()
	}
	r.nextFinger = 1
	r.mu.Unlock()

	return res.Owner.Clone(), nil
}

// FindSuccessor iteratively locates the successor of id starting from the local node.
func (r *FingerRouter) FindSuccessor(ctx context.Context, id *big.Int) (LookupResult, error) {
	if id == nil {
		return LookupResult{}, errors.New("routing: target id is nil")
	}
	return r.findIterative(ctx, r.view.Self(), id, nil)
}

// FindSuccessorExcluding locates the successor of id while skipping known-dead addresses.
func (r *FingerRouter) FindSuccessorExcluding(ctx context.Context, id *big.Int, excluded []string) (LookupResult, error) {
	if id == nil {
		return LookupResult{}, errors.New("routing: target id is nil")
	}
	return r.findIterative(ctx, r.view.Self(), id, excluded)
}

func (r *FingerRouter) Maintain(ctx context.Context) {
	self := r.view.Self()

	r.mu.Lock()
	idx := r.nextFinger
	r.nextFinger = (idx % ring.KeyBits) + 1
	r.mu.Unlock()

	target := ring.Jump(self.ID, idx)
	res, err := r.FindSuccessor(ctx, target)
	if err != nil || res.Owner.IsZero() {
		return
	}

	r.mu.Lock()
	r.fingers[idx] = res.Owner.Clone()
	r.mu.Unlock()
}

func (r *FingerRouter) ObservePeer(_ ring.NodeRef) {}

func (r *FingerRouter) RemovePeer(peer ring.NodeRef) {
	if peer.IsZero() {
		return
	}
	fallback := r.view.Self()
	if succs := r.view.Successors(); len(succs) > 0 && !succs[0].Equal(peer) {
		fallback = succs[0]
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 1; i <= ring.KeyBits; i++ {
		if r.fingers[i].Equal(peer) {
			r.fingers[i] = fallback.Clone()
		}
	}
}

func (r *FingerRouter) FingerSnapshot() []ring.NodeRef {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]ring.NodeRef, ring.KeyBits+1)
	for i := 1; i <= ring.KeyBits; i++ {
		out[i] = r.fingers[i].Clone()
	}
	return out
}

func (r *FingerRouter) RoutingTableSize() int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	unique := make(map[string]struct{})
	for i := 1; i <= ring.KeyBits; i++ {
		if !r.fingers[i].IsZero() {
			unique[r.fingers[i].Address] = struct{}{}
		}
	}
	return len(unique)
}

func (r *FingerRouter) FormatRoutingState() string {
	fingers := r.FingerSnapshot()
	var sb strings.Builder
	var prev ring.NodeRef
	for i := 1; i <= ring.KeyBits; i++ {
		f := fingers[i]
		if f.IsZero() {
			continue
		}
		if !prev.IsZero() && f.Equal(prev) {
			continue
		}
		ip, port := f.HostPort()
		fmt.Fprintf(&sb, "  Finger[%d]: ID=%s IP=%s Port=%s\n", i, ring.FormatID(f.ID), ip, port)
		prev = f
	}
	return sb.String()
}

func (r *FingerRouter) handleFindSuccessorStep(_ context.Context, req FindSuccessorStepReq) (FindSuccessorStepResp, error) {
	if req.ID == nil {
		return FindSuccessorStepResp{}, errors.New("routing: nil target id")
	}
	var excluded map[string]struct{}
	if len(req.Excluded) > 0 {
		excluded = make(map[string]struct{}, len(req.Excluded))
		for _, addr := range req.Excluded {
			excluded[addr] = struct{}{}
		}
	}
	found, next := r.localStep(req.ID, excluded)
	return FindSuccessorStepResp{Found: found, Node: next}, nil
}

// localStep implements n.find_successor(id) using only local ring and finger state.
func (r *FingerRouter) localStep(id *big.Int, excluded map[string]struct{}) (bool, ring.NodeRef) {
	self := r.view.Self()
	succs := r.view.Successors()

	var succ ring.NodeRef
	for _, s := range succs {
		if s.IsZero() {
			continue
		}
		if _, skip := excluded[s.Address]; skip {
			continue
		}
		succ = s
		break
	}
	if succ.IsZero() || succ.Equal(self) {
		return true, self.Clone()
	}

	if ring.Between(id, self.ID, succ.ID, true) {
		return true, succ.Clone()
	}

	next := r.closestPrecedingNode(self, succs, id, excluded)
	if next.IsZero() || next.Equal(self) {
		return true, succ.Clone()
	}
	return false, next
}

// closestPrecedingNode scans fingers (m..1) and successors for the highest node in (self, id).
func (r *FingerRouter) closestPrecedingNode(self ring.NodeRef, succs []ring.NodeRef, id *big.Int, excluded map[string]struct{}) ring.NodeRef {
	var best ring.NodeRef

	consider := func(cand ring.NodeRef) {
		if cand.IsZero() || cand.Equal(self) {
			return
		}
		if _, skip := excluded[cand.Address]; skip {
			return
		}
		if !ring.Between(cand.ID, self.ID, id, false) {
			return
		}
		if best.IsZero() || ring.Between(cand.ID, best.ID, id, false) {
			best = cand.Clone()
		}
	}

	r.mu.RLock()
	for i := ring.KeyBits; i >= 1; i-- {
		consider(r.fingers[i])
	}
	r.mu.RUnlock()

	for _, s := range succs {
		consider(s)
	}

	if !best.IsZero() {
		return best
	}
	for _, s := range succs {
		if !s.IsZero() {
			if _, skip := excluded[s.Address]; !skip {
				return s.Clone()
			}
		}
	}
	return self.Clone()
}

func (r *FingerRouter) findIterative(ctx context.Context, start ring.NodeRef, id *big.Int, initialExcluded []string) (LookupResult, error) {
	self := r.view.Self()
	curr := start.Clone()
	failed := make(map[string]struct{}, len(initialExcluded))
	for _, addr := range initialExcluded {
		failed[addr] = struct{}{}
	}
	var history []ring.NodeRef
	hops := 0

	excludedList := func() []string {
		if len(failed) == 0 {
			return nil
		}
		out := make([]string, 0, len(failed))
		for addr := range failed {
			out = append(out, addr)
		}
		return out
	}

	for step := 0; step < r.maxSteps; step++ {
		if ctx != nil && ctx.Err() != nil {
			return LookupResult{}, ctx.Err()
		}
		if curr.IsZero() {
			return LookupResult{}, ErrLookupFailed
		}

		if curr.Equal(self) {
			found, next := r.localStep(id, failed)
			if found {
				return LookupResult{Owner: next, Hops: hops, Rounds: hops}, nil
			}
			history = append(history, curr)
			curr = next
			continue
		}

		var resp FindSuccessorStepResp
		hops++
		err := r.client.Call(ctx, curr.Address, RPCFindSuccessorStep, FindSuccessorStepReq{
			ID:       id,
			Excluded: excludedList(),
		}, &resp)
		if err != nil {
			failed[curr.Address] = struct{}{}
			r.RemovePeer(curr)
			if len(history) > 0 {
				curr = history[len(history)-1]
				history = history[:len(history)-1]
				continue
			}
			if start.Equal(self) {
				found, fallback := r.localStep(id, failed)
				if found {
					return LookupResult{Owner: fallback, Hops: hops, Rounds: hops}, nil
				}
				curr = fallback
				continue
			}
			return LookupResult{}, err
		}

		if resp.Found {
			return LookupResult{Owner: resp.Node.Clone(), Hops: hops, Rounds: hops}, nil
		}
		if resp.Node.IsZero() || resp.Node.Equal(curr) {
			return LookupResult{Owner: curr.Clone(), Hops: hops, Rounds: hops}, nil
		}
		if _, dead := failed[resp.Node.Address]; dead {
			return LookupResult{}, ErrLookupFailed
		}
		history = append(history, curr)
		curr = resp.Node.Clone()
	}

	return LookupResult{}, ErrLookupFailed
}
