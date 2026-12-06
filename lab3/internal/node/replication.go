package node

import (
	"context"
	"sync"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/storage"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/utils"
)

type peerSyncState struct {
	instanceID int64
	versions   map[string]uint64
}

// replicateEntries synchronously pushes file copies in parallel to all distinct remote successors.
func (n *Node) replicateEntries(ctx context.Context, entries []storage.Entry) {
	if len(entries) == 0 {
		return
	}
	succs := n.Successors()
	var wg sync.WaitGroup
	for _, s := range succs {
		if s.IsZero() || s.Equal(n.self) {
			continue
		}
		peer := s.Clone()
		wg.Add(1)
		go func() {
			defer wg.Done()
			var resp ReplicateFilesResp
			if err := n.transport.Call(ctx, peer.Address, RPCReplicateFiles, ReplicateFilesReq{
				Entries: entries,
			}, &resp); err != nil {
				utils.WithField("addr", n.self.Address).Debugf("replicate to %s failed: %v", peer.Address, err)
				return
			}
			n.recordReplicated(peer.Address, resp.InstanceID, entries)
		}()
	}
	wg.Wait()
}

// syncReplicas performs delta-based re-replication of owned files to all current successors.
func (n *Node) syncReplicas(ctx context.Context, succs []ring.NodeRef, peerInstances map[string]int64) {
	owned := n.ownedEntries()

	active := make(map[string]struct{}, len(succs))
	for _, s := range succs {
		if !s.IsZero() && !s.Equal(n.self) {
			active[s.Address] = struct{}{}
		}
	}

	// Drop tracking state for peers that left our successor list.
	n.repMu.Lock()
	for addr := range n.replicated {
		if _, ok := active[addr]; !ok {
			delete(n.replicated, addr)
		}
	}
	n.repMu.Unlock()

	if len(owned) == 0 || len(active) == 0 {
		return
	}

	for _, s := range succs {
		if s.IsZero() || s.Equal(n.self) {
			continue
		}
		knownInst := peerInstances[s.Address]
		delta := n.computeDelta(s.Address, knownInst, owned)
		if len(delta) == 0 {
			continue
		}
		var resp ReplicateFilesResp
		if err := n.transport.Call(ctx, s.Address, RPCReplicateFiles, ReplicateFilesReq{
			Entries: delta,
		}, &resp); err != nil {
			continue
		}
		n.recordReplicated(s.Address, resp.InstanceID, delta)
	}
}

// ownedEntries returns primary files owned by self (or all local files while predecessor is unknown).
func (n *Node) ownedEntries() []storage.Entry {
	pred := n.Predecessor()
	if pred == nil || pred.IsZero() || pred.Equal(n.self) {
		return n.store.List()
	}
	return n.store.ListInRange(pred.ID, n.self.ID, true)
}

func (n *Node) computeDelta(addr string, instanceID int64, owned []storage.Entry) []storage.Entry {
	n.repMu.Lock()
	defer n.repMu.Unlock()

	st, ok := n.replicated[addr]
	if !ok || (instanceID != 0 && st.instanceID != instanceID) {
		return owned
	}

	delta := make([]storage.Entry, 0)
	for _, e := range owned {
		if ver, exists := st.versions[e.Name]; !exists || ver < e.Version {
			delta = append(delta, e)
		}
	}
	return delta
}

func (n *Node) recordReplicated(addr string, instanceID int64, entries []storage.Entry) {
	n.repMu.Lock()
	defer n.repMu.Unlock()

	st, ok := n.replicated[addr]
	if !ok || (instanceID != 0 && st.instanceID != instanceID) {
		st = &peerSyncState{
			instanceID: instanceID,
			versions:   make(map[string]uint64, len(entries)),
		}
		n.replicated[addr] = st
	}
	for _, e := range entries {
		if e.Version > st.versions[e.Name] {
			st.versions[e.Name] = e.Version
		}
	}
}

// gcStaleReplicas removes replicas outside the r-predecessor window only when all hops are healthy.
func (n *Node) gcStaleReplicas(ctx context.Context) {
	if n.store.Len() == 0 {
		return
	}
	pred := n.Predecessor()
	if pred == nil || pred.IsZero() || pred.Equal(n.self) {
		return
	}

	visited := map[string]struct{}{
		n.self.Address: {},
		pred.Address:   {},
	}
	curr := *pred

	// Walk r additional predecessor hops to find boundary node p_{r+1}.
	for hop := 0; hop < n.cfg.NumSuccessors; hop++ {
		prev, err := n.GetRemotePredecessor(ctx, curr.Address)
		if err != nil || prev == nil || prev.IsZero() {
			return
		}
		if _, seen := visited[prev.Address]; seen {
			// Ring size <= r+1: every node retains all replicas.
			return
		}
		visited[prev.Address] = struct{}{}
		curr = *prev
	}

	n.store.PruneOutsideRange(curr.ID, n.self.ID, true)
}

func (n *Node) handleReplicateFiles(_ context.Context, req ReplicateFilesReq) (ReplicateFilesResp, error) {
	applied, err := n.store.PutBatch(req.Entries)
	if err != nil {
		return ReplicateFilesResp{}, err
	}
	return ReplicateFilesResp{
		Applied:    applied,
		InstanceID: n.instanceID,
	}, nil
}
