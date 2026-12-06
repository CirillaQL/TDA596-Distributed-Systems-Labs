package routing

import (
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
)

// BucketIndex returns the 0-based XOR k-bucket index [0, 159] for peerID relative to selfID.
func BucketIndex(selfID, peerID *big.Int) int {
	dist := ring.XORDistance(selfID, peerID)
	if dist == nil || dist.Sign() == 0 {
		return -1
	}
	idx := dist.BitLen() - 1
	if idx >= ring.KeyBits {
		idx = ring.KeyBits - 1
	}
	return idx
}

// BucketTable maintains 160 XOR-distance k-buckets ordered by LRU recency.
type BucketTable struct {
	self ring.NodeRef
	k    int

	mu      sync.RWMutex
	buckets [ring.KeyBits][]ring.NodeRef
}

func NewBucketTable(self ring.NodeRef, k int) *BucketTable {
	if k <= 0 {
		k = 8
	}
	return &BucketTable{
		self: self.Clone(),
		k:    k,
	}
}

func (bt *BucketTable) Reset(self ring.NodeRef) {
	bt.mu.Lock()
	defer bt.mu.Unlock()
	bt.self = self.Clone()
	bt.buckets = [ring.KeyBits][]ring.NodeRef{}
}

// TryInsert inserts or promotes peer; returns the LRU head if the bucket is full and needs liveness check.
func (bt *BucketTable) TryInsert(peer ring.NodeRef) (bucketIdx int, lruHead *ring.NodeRef) {
	if peer.IsZero() {
		return -1, nil
	}

	bt.mu.Lock()
	defer bt.mu.Unlock()

	if peer.Equal(bt.self) {
		return -1, nil
	}
	idx := BucketIndex(bt.self.ID, peer.ID)
	if idx < 0 {
		return -1, nil
	}

	bucket := bt.buckets[idx]
	for i, existing := range bucket {
		if existing.Address == peer.Address {
			bucket = append(bucket[:i], bucket[i+1:]...)
			bt.buckets[idx] = append(bucket, peer.Clone())
			return idx, nil
		}
	}

	if len(bucket) < bt.k {
		bt.buckets[idx] = append(bucket, peer.Clone())
		return idx, nil
	}

	head := bucket[0].Clone()
	return idx, &head
}

func (bt *BucketTable) ReplaceHead(idx int, deadHead, replacement ring.NodeRef) {
	if idx < 0 || idx >= ring.KeyBits {
		return
	}
	bt.mu.Lock()
	defer bt.mu.Unlock()

	bucket := bt.buckets[idx]
	for i, existing := range bucket {
		if existing.Address == replacement.Address {
			bucket = append(bucket[:i], bucket[i+1:]...)
			bt.buckets[idx] = append(bucket, replacement.Clone())
			return
		}
	}
	if len(bucket) > 0 && bucket[0].Address == deadHead.Address {
		bucket = append(bucket[1:], replacement.Clone())
		bt.buckets[idx] = bucket
	}
}

func (bt *BucketTable) PromoteHead(idx int, aliveHead ring.NodeRef) {
	if idx < 0 || idx >= ring.KeyBits {
		return
	}
	bt.mu.Lock()
	defer bt.mu.Unlock()

	bucket := bt.buckets[idx]
	if len(bucket) > 0 && bucket[0].Address == aliveHead.Address {
		bucket = append(bucket[1:], bucket[0])
		bt.buckets[idx] = bucket
	}
}

func (bt *BucketTable) Remove(peer ring.NodeRef) {
	if peer.IsZero() {
		return
	}
	bt.mu.Lock()
	defer bt.mu.Unlock()

	idx := BucketIndex(bt.self.ID, peer.ID)
	if idx < 0 {
		return
	}
	bucket := bt.buckets[idx]
	for i, existing := range bucket {
		if existing.Address == peer.Address {
			bt.buckets[idx] = append(bucket[:i], bucket[i+1:]...)
			return
		}
	}
}

// Closest returns up to count peers sorted ascending by XOR distance to targetID.
func (bt *BucketTable) Closest(targetID *big.Int, count int, excluded map[string]struct{}) []ring.NodeRef {
	if targetID == nil || count <= 0 {
		return nil
	}

	bt.mu.RLock()
	all := make([]ring.NodeRef, 0)
	for i := 0; i < ring.KeyBits; i++ {
		for _, p := range bt.buckets[i] {
			if _, skip := excluded[p.Address]; skip {
				continue
			}
			all = append(all, p.Clone())
		}
	}
	bt.mu.RUnlock()

	sortByXORDistance(all, targetID)
	if len(all) > count {
		all = all[:count]
	}
	return all
}

func (bt *BucketTable) NonEmptyBucketIndices() []int {
	bt.mu.RLock()
	defer bt.mu.RUnlock()

	var indices []int
	for i := 0; i < ring.KeyBits; i++ {
		if len(bt.buckets[i]) > 0 {
			indices = append(indices, i)
		}
	}
	return indices
}

func (bt *BucketTable) Size() int {
	bt.mu.RLock()
	defer bt.mu.RUnlock()

	total := 0
	for i := 0; i < ring.KeyBits; i++ {
		total += len(bt.buckets[i])
	}
	return total
}

func (bt *BucketTable) FormatState() string {
	bt.mu.RLock()
	defer bt.mu.RUnlock()

	var sb strings.Builder
	for i := 0; i < ring.KeyBits; i++ {
		if len(bt.buckets[i]) == 0 {
			continue
		}
		fmt.Fprintf(&sb, "  Bucket[%d] (%d):\n", i, len(bt.buckets[i]))
		for _, p := range bt.buckets[i] {
			ip, port := p.HostPort()
			fmt.Fprintf(&sb, "    ID=%s IP=%s Port=%s\n", ring.FormatID(p.ID), ip, port)
		}
	}
	return sb.String()
}

func sortByXORDistance(nodes []ring.NodeRef, targetID *big.Int) {
	sort.Slice(nodes, func(i, j int) bool {
		di := ring.XORDistance(nodes[i].ID, targetID)
		dj := ring.XORDistance(nodes[j].ID, targetID)
		if cmp := di.Cmp(dj); cmp != 0 {
			return cmp < 0
		}
		return nodes[i].Address < nodes[j].Address
	})
}
