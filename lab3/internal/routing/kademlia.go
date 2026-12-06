package routing

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"sync"
	"time"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
)

const (
	RPCKademliaFindNode = "Kademlia.FindNode"
	defaultKademliaK    = 8
	defaultKademliaA    = 3
	maxKademliaRounds   = 32
	maxLinearSteps      = 256
)

type KademliaOptions struct {
	K                     int
	Alpha                 int
	OptimizeShortlist     bool
	OptimizeSuccessorSkip bool
}

type FindNodeReq struct {
	TargetID *big.Int     `json:"target_id"`
	Sender   ring.NodeRef `json:"sender"`
}

type FindNodeResp struct {
	Closest []ring.NodeRef `json:"closest"`
}

// KademliaRouter replaces Chord's FingerTable with XOR k-buckets, parallel FIND_NODE, and local linear search.
type KademliaRouter struct {
	view   RingView
	client transport.Client
	opts   KademliaOptions
	table  *BucketTable

	mu          sync.Mutex
	refreshCursor int
}

var _ Router = (*KademliaRouter)(nil)

func NewKademliaRouter(view RingView, client transport.Client, opts KademliaOptions) *KademliaRouter {
	if opts.K <= 0 {
		opts.K = defaultKademliaK
	}
	if opts.Alpha <= 0 {
		opts.Alpha = defaultKademliaA
	}
	return &KademliaRouter{
		view:   view,
		client: client,
		opts:   opts,
		table:  NewBucketTable(view.Self(), opts.K),
	}
}

func (r *KademliaRouter) RegisterRPCs(t *transport.TCPTransport) {
	t.Register(RPCKademliaFindNode, transport.TypedHandler(r.handleFindNode))
}

func (r *KademliaRouter) OnCreate() {
	r.table.Reset(r.view.Self())
}

func (r *KademliaRouter) OnJoin(ctx context.Context, bootstrap ring.NodeRef) (ring.NodeRef, error) {
	self := r.view.Self()
	r.table.Reset(self)
	r.ObservePeer(bootstrap)

	shortlist, _, _ := r.findNodeIterative(ctx, self.ID, []ring.NodeRef{bootstrap}, nil)
	owner, _, err := r.resolveOwnerFromShortlist(ctx, self.ID, shortlist, nil, true)
	if err != nil {
		return ring.NodeRef{}, err
	}
	return owner, nil
}

// FindSuccessor runs concurrent Kademlia FIND_NODE followed by local ring search to locate the Chord owner.
func (r *KademliaRouter) FindSuccessor(ctx context.Context, id *big.Int) (LookupResult, error) {
	return r.FindSuccessorExcluding(ctx, id, nil)
}

// FindSuccessorExcluding performs Kademlia lookup + local linear search while skipping excluded addresses.
func (r *KademliaRouter) FindSuccessorExcluding(ctx context.Context, id *big.Int, excluded []string) (LookupResult, error) {
	if id == nil {
		return LookupResult{}, errors.New("routing: target id is nil")
	}

	exclMap := make(map[string]struct{}, len(excluded))
	for _, addr := range excluded {
		exclMap[addr] = struct{}{}
	}

	shortlist, kadRPCs, kadRounds := r.findNodeIterative(ctx, id, nil, exclMap)
	owner, localSteps, err := r.resolveOwnerFromShortlist(ctx, id, shortlist, exclMap, false)
	if err != nil {
		return LookupResult{}, err
	}

	return LookupResult{
		Owner:      owner,
		Hops:       kadRPCs + localSteps,
		Rounds:     kadRounds + localSteps,
		LocalSteps: localSteps,
	}, nil
}

// Maintain refreshes one k-bucket per --tff tick using a random target ID in that bucket's XOR band.
func (r *KademliaRouter) Maintain(ctx context.Context) {
	indices := r.table.NonEmptyBucketIndices()
	if len(indices) == 0 {
		for _, s := range r.view.Successors() {
			r.ObservePeer(s)
		}
		if pred := r.view.Predecessor(); pred != nil {
			r.ObservePeer(*pred)
		}
		return
	}

	r.mu.Lock()
	idx := indices[r.refreshCursor%len(indices)]
	r.refreshCursor++
	r.mu.Unlock()

	target := randomIDInBucket(r.view.Self().ID, idx)
	r.findNodeIterative(ctx, target, nil, nil)
}

func (r *KademliaRouter) ObservePeer(peer ring.NodeRef) {
	if peer.IsZero() {
		return
	}
	idx, lruHead := r.table.TryInsert(peer)
	if lruHead == nil {
		return
	}
	// Probe LRU head asynchronously outside the bucket lock to preserve Kademlia eviction semantics.
	go func(bucketIdx int, head, cand ring.NodeRef) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := r.view.Ping(ctx, head.Address); err != nil {
			r.table.ReplaceHead(bucketIdx, head, cand)
		} else {
			r.table.PromoteHead(bucketIdx, head)
		}
	}(idx, *lruHead, peer.Clone())
}

func (r *KademliaRouter) RemovePeer(peer ring.NodeRef) {
	r.table.Remove(peer)
}

func (r *KademliaRouter) FormatRoutingState() string {
	return r.table.FormatState()
}

func (r *KademliaRouter) RoutingTableSize() int {
	return r.table.Size()
}

func (r *KademliaRouter) handleFindNode(_ context.Context, req FindNodeReq) (FindNodeResp, error) {
	if req.TargetID == nil {
		return FindNodeResp{}, errors.New("routing: nil target id")
	}
	if !req.Sender.IsZero() {
		r.ObservePeer(req.Sender)
	}
	closest := r.table.Closest(req.TargetID, r.opts.K, nil)
	return FindNodeResp{Closest: closest}, nil
}

// findNodeIterative implements Kademlia's alpha-concurrent iterative FIND_NODE lookup.
func (r *KademliaRouter) findNodeIterative(ctx context.Context, targetID *big.Int, extraSeeds []ring.NodeRef, excluded map[string]struct{}) ([]ring.NodeRef, int, int) {
	self := r.view.Self()
	known := make(map[string]ring.NodeRef)
	queried := make(map[string]bool)
	failed := make(map[string]bool)

	addCand := func(c ring.NodeRef) {
		if c.IsZero() {
			return
		}
		if _, skip := excluded[c.Address]; skip {
			return
		}
		if failed[c.Address] {
			return
		}
		if _, ok := known[c.Address]; !ok {
			known[c.Address] = c.Clone()
		}
	}

	addCand(self)
	queried[self.Address] = true
	for _, c := range r.table.Closest(targetID, r.opts.K, excluded) {
		addCand(c)
	}
	for _, s := range r.view.Successors() {
		addCand(s)
	}
	if pred := r.view.Predecessor(); pred != nil {
		addCand(*pred)
	}
	for _, c := range extraSeeds {
		addCand(c)
	}

	totalRPCs := 0
	rounds := 0
	var bestDist *big.Int

	for round := 0; round < maxKademliaRounds; round++ {
		if ctx != nil && ctx.Err() != nil {
			break
		}

		sorted := sortedCandidates(known, failed, targetID)
		if len(sorted) == 0 {
			break
		}

		currBest := ring.XORDistance(sorted[0].ID, targetID)
		improved := bestDist == nil || currBest.Cmp(bestDist) < 0
		if improved {
			bestDist = currBest
		}

		limit := r.opts.Alpha
		if !improved {
			limit = r.opts.K
		}

		topLimit := r.opts.K
		if len(sorted) < topLimit {
			topLimit = len(sorted)
		}

		batch := make([]ring.NodeRef, 0, limit)
		for i := 0; i < topLimit && len(batch) < limit; i++ {
			if !queried[sorted[i].Address] {
				queried[sorted[i].Address] = true
				batch = append(batch, sorted[i])
			}
		}
		if len(batch) == 0 {
			break
		}

		rounds++
		totalRPCs += len(batch)

		type rpcOut struct {
			peer ring.NodeRef
			resp FindNodeResp
			err  error
		}
		results := make([]rpcOut, len(batch))
		var wg sync.WaitGroup
		for i, peer := range batch {
			i, peer := i, peer
			wg.Add(1)
			go func() {
				defer wg.Done()
				var resp FindNodeResp
				err := r.client.Call(ctx, peer.Address, RPCKademliaFindNode, FindNodeReq{
					TargetID: targetID,
					Sender:   self,
				}, &resp)
				results[i] = rpcOut{peer: peer, resp: resp, err: err}
			}()
		}
		wg.Wait()

		for _, res := range results {
			if res.err != nil {
				failed[res.peer.Address] = true
				delete(known, res.peer.Address)
				r.RemovePeer(res.peer)
				continue
			}
			r.ObservePeer(res.peer)
			for _, c := range res.resp.Closest {
				addCand(c)
			}
		}

		if !improved {
			break
		}
	}

	return sortedCandidates(known, failed, targetID), totalRPCs, rounds
}

func (r *KademliaRouter) resolveOwnerFromShortlist(ctx context.Context, targetID *big.Int, shortlist []ring.NodeRef, excluded map[string]struct{}, excludeSelf bool) (ring.NodeRef, int, error) {
	self := r.view.Self()
	candidates := make([]ring.NodeRef, 0, len(shortlist))
	for _, c := range shortlist {
		if excludeSelf && c.Equal(self) {
			continue
		}
		if _, skip := excluded[c.Address]; skip {
			continue
		}
		candidates = append(candidates, c)
	}
	if len(candidates) == 0 {
		if excludeSelf {
			return ring.NodeRef{}, 0, ErrLookupFailed
		}
		return self.Clone(), 0, nil
	}

	if r.opts.OptimizeShortlist {
		sortByRingProximity(candidates, targetID)
	}

	totalLocalSteps := 0
	for _, start := range candidates {
		owner, steps, err := r.localLinearSearch(ctx, start, targetID, excluded)
		totalLocalSteps += steps
		if err == nil && !owner.IsZero() {
			return owner, totalLocalSteps, nil
		}
	}
	return ring.NodeRef{}, totalLocalSteps, ErrLookupFailed
}

// localLinearSearch walks successors or predecessors from start to locate the true Chord owner.
func (r *KademliaRouter) localLinearSearch(ctx context.Context, start ring.NodeRef, targetID *big.Int, excluded map[string]struct{}) (ring.NodeRef, int, error) {
	self := r.view.Self()
	curr := start.Clone()
	steps := 0
	visited := make(map[string]bool)

	cwDist, ccwDist := ringDistances(curr.ID, targetID)
	walkForward := cwDist.Cmp(ccwDist) <= 0

	if curr.ID.Cmp(targetID) == 0 {
		if _, skip := excluded[curr.Address]; !skip {
			return curr, 0, nil
		}
		walkForward = true
	}

	if !walkForward {
		for steps < maxLinearSteps {
			if ctx != nil && ctx.Err() != nil {
				return ring.NodeRef{}, steps, ctx.Err()
			}
			if visited[curr.Address] {
				break
			}
			visited[curr.Address] = true

			var (
				pred *ring.NodeRef
				err  error
			)
			if curr.Equal(self) {
				pred = r.view.Predecessor()
			} else {
				steps++
				pred, err = r.view.GetRemotePredecessor(ctx, curr.Address)
			}
			if err != nil || pred == nil || pred.IsZero() || pred.Equal(curr) {
				// Fall back to forward search when predecessor pointer is temporarily absent.
				walkForward = true
				break
			}
			if _, skip := excluded[pred.Address]; skip {
				walkForward = true
				break
			}
			if ring.Between(targetID, pred.ID, curr.ID, true) {
				return curr, steps, nil
			}
			curr = pred.Clone()
		}
		if !walkForward {
			return ring.NodeRef{}, steps, ErrLookupFailed
		}
		visited = make(map[string]bool)
	}

	for steps < maxLinearSteps {
		if ctx != nil && ctx.Err() != nil {
			return ring.NodeRef{}, steps, ctx.Err()
		}
		if visited[curr.Address] {
			return ring.NodeRef{}, steps, ErrLookupFailed
		}
		visited[curr.Address] = true

		var (
			succs []ring.NodeRef
			err   error
		)
		if curr.Equal(self) {
			succs = r.view.Successors()
		} else {
			steps++
			succs, err = r.view.GetRemoteSuccessors(ctx, curr.Address)
		}
		if err != nil {
			r.RemovePeer(curr)
			return ring.NodeRef{}, steps, err
		}

		aliveSuccs := make([]ring.NodeRef, 0, len(succs))
		for _, s := range succs {
			if s.IsZero() {
				continue
			}
			if _, skip := excluded[s.Address]; skip {
				continue
			}
			aliveSuccs = append(aliveSuccs, s)
		}
		if len(aliveSuccs) == 0 || aliveSuccs[0].Equal(curr) {
			return curr, steps, nil
		}

		if ring.Between(targetID, curr.ID, aliveSuccs[0].ID, true) {
			return aliveSuccs[0], steps, nil
		}

		next := aliveSuccs[0]
		if r.opts.OptimizeSuccessorSkip {
			prev := aliveSuccs[0]
			for i := 1; i < len(aliveSuccs); i++ {
				cand := aliveSuccs[i]
				if ring.Between(targetID, prev.ID, cand.ID, true) {
					return cand, steps, nil
				}
				if ring.Between(cand.ID, prev.ID, targetID, false) {
					next = cand
					prev = cand
				} else {
					break
				}
			}
		}
		curr = next
	}

	return ring.NodeRef{}, steps, ErrLookupFailed
}

func sortedCandidates(known map[string]ring.NodeRef, failed map[string]bool, targetID *big.Int) []ring.NodeRef {
	out := make([]ring.NodeRef, 0, len(known))
	for addr, c := range known {
		if !failed[addr] {
			out = append(out, c.Clone())
		}
	}
	sortByXORDistance(out, targetID)
	return out
}

func ringDistances(from, to *big.Int) (cw, ccw *big.Int) {
	mod := ring.HashMod()
	cw = new(big.Int).Sub(to, from)
	if cw.Sign() < 0 {
		cw.Add(cw, mod)
	}
	ccw = new(big.Int).Sub(from, to)
	if ccw.Sign() < 0 {
		ccw.Add(ccw, mod)
	}
	return cw, ccw
}

func minRingDistance(a, b *big.Int) *big.Int {
	cw, ccw := ringDistances(a, b)
	if cw.Cmp(ccw) <= 0 {
		return cw
	}
	return ccw
}

func sortByRingProximity(nodes []ring.NodeRef, targetID *big.Int) {
	type scored struct {
		node ring.NodeRef
		dist *big.Int
	}
	list := make([]scored, len(nodes))
	for i, n := range nodes {
		list[i] = scored{node: n, dist: minRingDistance(n.ID, targetID)}
	}
	for i := 1; i < len(list); i++ {
		cur := list[i]
		j := i - 1
		for j >= 0 && cur.dist.Cmp(list[j].dist) < 0 {
			list[j+1] = list[j]
			j--
		}
		list[j+1] = cur
	}
	for i, s := range list {
		nodes[i] = s.node
	}
}

func randomIDInBucket(selfID *big.Int, bucketIdx int) *big.Int {
	band := new(big.Int).Lsh(big.NewInt(1), uint(bucketIdx))
	offset := big.NewInt(0)
	if bucketIdx > 0 {
		if r, err := rand.Int(rand.Reader, band); err == nil {
			offset = r
		}
	}
	delta := new(big.Int).Add(band, offset)
	return new(big.Int).Xor(selfID, delta)
}
