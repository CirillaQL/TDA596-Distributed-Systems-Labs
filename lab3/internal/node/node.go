package node

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/routing"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/storage"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/utils"
)

var (
	ErrFileNotFound  = errors.New("file not found")
	instanceSequence atomic.Int64
)

type excludingRouter interface {
	FindSuccessorExcluding(ctx context.Context, id *big.Int, excluded []string) (routing.LookupResult, error)
}

// RouterFactory constructs a pluggable Router bound to a Node's RingView and RPC client.
type RouterFactory func(view routing.RingView, client transport.Client) routing.Router

// Config defines runtime parameters for a Chord node.
type Config struct {
	Address              string
	ID                   *big.Int
	JoinAddress          string
	NumSuccessors        int
	StabilizeInterval    time.Duration
	FixFingersInterval   time.Duration
	CheckPredInterval    time.Duration
	TransportOptions     transport.Options
	EnableSelfListenAddr bool
}

// Node manages shared Chord ring state, periodic maintenance, replicated storage, and RPCs.
type Node struct {
	cfg        Config
	self       ring.NodeRef
	instanceID int64
	store      storage.Store
	transport  *transport.TCPTransport
	router     routing.Router

	mu          sync.RWMutex
	predecessor *ring.NodeRef
	successors  []ring.NodeRef

	repMu      sync.Mutex
	replicated map[string]*peerSyncState
	stabTicks  atomic.Uint64

	lifeMu  sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started bool
	stopped bool
}

var _ routing.RingView = (*Node)(nil)

func New(cfg Config, factory RouterFactory) (*Node, error) {
	if cfg.NumSuccessors <= 0 {
		cfg.NumSuccessors = 1
	}
	if cfg.StabilizeInterval <= 0 {
		cfg.StabilizeInterval = time.Second
	}
	if cfg.FixFingersInterval <= 0 {
		cfg.FixFingersInterval = 300 * time.Millisecond
	}
	if cfg.CheckPredInterval <= 0 {
		cfg.CheckPredInterval = time.Second
	}

	id := ring.CloneID(cfg.ID)
	if id == nil && cfg.Address != "" {
		id = ring.HashString(cfg.Address)
	}

	tr := transport.NewTCPTransport(cfg.TransportOptions)
	n := &Node{
		cfg:        cfg,
		self:       ring.NodeRef{Address: cfg.Address, ID: id},
		instanceID: time.Now().UnixNano() + instanceSequence.Add(1),
		store:      storage.NewMemoryStore(),
		transport:  tr,
		replicated: make(map[string]*peerSyncState),
	}
	if factory == nil {
		factory = func(view routing.RingView, client transport.Client) routing.Router {
			return routing.NewFingerRouter(view, client)
		}
	}
	n.router = factory(n, tr)
	n.registerRPCs()
	return n, nil
}

// Start binds TCP, creates or joins the ring, and launches periodic maintenance loops.
func (n *Node) Start(ctx context.Context) error {
	n.lifeMu.Lock()
	if n.started {
		n.lifeMu.Unlock()
		return errors.New("node: already started")
	}
	n.started = true
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.lifeMu.Unlock()

	if err := n.transport.Start(n.cfg.Address); err != nil {
		return err
	}

	if n.cfg.EnableSelfListenAddr || strings.HasSuffix(n.cfg.Address, ":0") {
		actualAddr := n.transport.ListenAddr()
		id := ring.CloneID(n.cfg.ID)
		if id == nil {
			id = ring.HashString(actualAddr)
		}
		n.self = ring.NodeRef{Address: actualAddr, ID: id}
	}

	if n.cfg.JoinAddress == "" {
		n.create()
	} else {
		if err := n.join(ctx, n.cfg.JoinAddress); err != nil {
			_ = n.Stop()
			return err
		}
	}

	n.startPeriodicLoops()
	utils.WithField("addr", n.self.Address).Infof("node started id=%s", ring.FormatID(n.self.ID))
	return nil
}

func (n *Node) Stop() error {
	n.lifeMu.Lock()
	if n.stopped {
		n.lifeMu.Unlock()
		return nil
	}
	n.stopped = true
	cancel := n.cancel
	n.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	err := n.transport.Close()
	n.wg.Wait()
	return err
}

func (n *Node) Self() ring.NodeRef {
	return n.self.Clone()
}

func (n *Node) Predecessor() *ring.NodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.predecessor == nil {
		return nil
	}
	c := n.predecessor.Clone()
	return &c
}

func (n *Node) Successors() []ring.NodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]ring.NodeRef, len(n.successors))
	for i, s := range n.successors {
		out[i] = s.Clone()
	}
	return out
}

func (n *Node) Store() storage.Store {
	return n.store
}

func (n *Node) Router() routing.Router {
	return n.router
}

func (n *Node) Transport() *transport.TCPTransport {
	return n.transport
}

func (n *Node) Ping(ctx context.Context, addr string) error {
	var resp PingResp
	return n.transport.Call(ctx, addr, RPCPing, nil, &resp)
}

func (n *Node) GetRemotePredecessor(ctx context.Context, addr string) (*ring.NodeRef, error) {
	var resp GetPredecessorResp
	if err := n.transport.Call(ctx, addr, RPCGetPredecessor, nil, &resp); err != nil {
		return nil, err
	}
	if resp.Predecessor == nil || resp.Predecessor.IsZero() {
		return nil, nil
	}
	c := resp.Predecessor.Clone()
	return &c, nil
}

func (n *Node) GetRemoteSuccessors(ctx context.Context, addr string) ([]ring.NodeRef, error) {
	list, _, err := n.getRemoteSuccessorsWithInstance(ctx, addr)
	return list, err
}

func (n *Node) getRemoteSuccessorsWithInstance(ctx context.Context, addr string) ([]ring.NodeRef, int64, error) {
	var resp GetSuccessorsResp
	if err := n.transport.Call(ctx, addr, RPCGetSuccessors, nil, &resp); err != nil {
		return nil, 0, err
	}
	out := make([]ring.NodeRef, 0, len(resp.Successors))
	for _, s := range resp.Successors {
		if !s.IsZero() {
			out = append(out, s.Clone())
		}
	}
	return out, resp.InstanceID, nil
}

func (n *Node) create() {
	n.mu.Lock()
	n.predecessor = nil
	n.successors = []ring.NodeRef{n.self.Clone()}
	n.mu.Unlock()
	n.router.OnCreate()
}

func (n *Node) join(ctx context.Context, bootstrapAddr string) error {
	var pingResp PingResp
	if err := n.transport.Call(ctx, bootstrapAddr, RPCPing, nil, &pingResp); err != nil {
		return fmt.Errorf("join: bootstrap %s unreachable: %w", bootstrapAddr, err)
	}
	bootstrap := pingResp.Node.Clone()

	succ, err := n.router.OnJoin(ctx, bootstrap)
	if err != nil {
		return fmt.Errorf("join: find successor via %s failed: %w", bootstrapAddr, err)
	}

	var remoteSuccs []ring.NodeRef
	if !succ.Equal(n.self) {
		if list, err := n.GetRemoteSuccessors(ctx, succ.Address); err == nil {
			remoteSuccs = list
		}
	}

	n.mu.Lock()
	n.predecessor = nil
	n.successors = n.buildSuccessorList(succ, remoteSuccs)
	n.mu.Unlock()

	n.router.ObservePeer(bootstrap)
	n.router.ObservePeer(succ)
	n.stabilize(ctx)
	return nil
}

func (n *Node) startPeriodicLoops() {
	n.wg.Add(3)
	go n.runPeriodic(n.cfg.StabilizeInterval, n.stabilize)
	go n.runPeriodic(n.cfg.FixFingersInterval, n.router.Maintain)
	go n.runPeriodic(n.cfg.CheckPredInterval, n.checkPredecessor)
}

func (n *Node) runPeriodic(interval time.Duration, fn func(context.Context)) {
	defer n.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			fn(n.ctx)
		}
	}
}

// stabilize maintains successor list integrity, notifies successor, and syncs file replicas.
func (n *Node) stabilize(ctx context.Context) {
	succs := n.Successors()
	peerInstances := make(map[string]int64)
	var (
		succ        ring.NodeRef
		predOfSucc  *ring.NodeRef
		remoteSuccs []ring.NodeRef
		foundAlive  bool
	)

	for _, cand := range succs {
		if cand.IsZero() {
			continue
		}
		if cand.Equal(n.self) {
			succ = n.self.Clone()
			predOfSucc = n.Predecessor()
			foundAlive = true
			break
		}

		p, err := n.GetRemotePredecessor(ctx, cand.Address)
		if err != nil {
			n.router.RemovePeer(cand)
			continue
		}
		rs, instID, err := n.getRemoteSuccessorsWithInstance(ctx, cand.Address)
		if err != nil {
			n.router.RemovePeer(cand)
			continue
		}
		peerInstances[cand.Address] = instID
		succ = cand
		predOfSucc = p
		remoteSuccs = rs
		foundAlive = true
		break
	}

	if !foundAlive {
		succ = n.self.Clone()
		predOfSucc = n.Predecessor()
	}

	if predOfSucc != nil && !predOfSucc.IsZero() && !predOfSucc.Equal(n.self) {
		if succ.Equal(n.self) || ring.Between(predOfSucc.ID, n.self.ID, succ.ID, false) {
			if rs, instID, err := n.getRemoteSuccessorsWithInstance(ctx, predOfSucc.Address); err == nil {
				peerInstances[predOfSucc.Address] = instID
				succ = predOfSucc.Clone()
				remoteSuccs = rs
			}
		}
	}

	newList := n.buildSuccessorList(succ, remoteSuccs)
	n.mu.Lock()
	n.successors = newList
	n.mu.Unlock()

	for _, s := range newList {
		if !s.Equal(n.self) {
			n.router.ObservePeer(s)
		}
	}

	if !succ.Equal(n.self) {
		var notifyResp NotifyResp
		if err := n.transport.Call(ctx, succ.Address, RPCNotify, NotifyReq{Candidate: n.self.Clone()}, &notifyResp); err != nil {
			utils.WithField("addr", n.self.Address).Debugf("notify %s failed: %v", succ.Address, err)
		} else if len(notifyResp.Transferred) > 0 {
			if _, err := n.store.PutBatch(notifyResp.Transferred); err != nil {
				utils.WithField("addr", n.self.Address).Warnf("store transferred files failed: %v", err)
			}
		}
	}

	n.syncReplicas(ctx, newList, peerInstances)
	if n.stabTicks.Add(1)%5 == 0 {
		n.gcStaleReplicas(ctx)
	}
}

func (n *Node) checkPredecessor(ctx context.Context) {
	pred := n.Predecessor()
	if pred == nil || pred.IsZero() || pred.Equal(n.self) {
		return
	}
	if err := n.Ping(ctx, pred.Address); err != nil {
		n.mu.Lock()
		if n.predecessor != nil && n.predecessor.Equal(*pred) {
			n.predecessor = nil
		}
		n.mu.Unlock()
		n.router.RemovePeer(*pred)
	}
}

func (n *Node) buildSuccessorList(primary ring.NodeRef, remote []ring.NodeRef) []ring.NodeRef {
	limit := n.cfg.NumSuccessors
	seen := make(map[string]struct{}, limit)
	out := make([]ring.NodeRef, 0, limit)

	appendUnique := func(ref ring.NodeRef) {
		if ref.IsZero() || ref.Equal(n.self) || len(out) >= limit {
			return
		}
		if _, ok := seen[ref.Address]; ok {
			return
		}
		seen[ref.Address] = struct{}{}
		out = append(out, ref.Clone())
	}

	appendUnique(primary)
	for _, r := range remote {
		appendUnique(r)
	}
	if len(out) == 0 {
		return []ring.NodeRef{n.self.Clone()}
	}
	return out
}

func (n *Node) registerRPCs() {
	n.transport.Register(RPCPing, transport.TypedHandler(n.handlePing))
	n.transport.Register(RPCGetPredecessor, transport.TypedHandler(n.handleGetPredecessor))
	n.transport.Register(RPCGetSuccessors, transport.TypedHandler(n.handleGetSuccessors))
	n.transport.Register(RPCNotify, transport.TypedHandler(n.handleNotify))
	n.transport.Register(RPCStoreFile, transport.TypedHandler(n.handleStoreFile))
	n.transport.Register(RPCGetFile, transport.TypedHandler(n.handleGetFile))
	n.transport.Register(RPCReplicateFiles, transport.TypedHandler(n.handleReplicateFiles))
	n.router.RegisterRPCs(n.transport)
}

func (n *Node) handlePing(_ context.Context, _ struct{}) (PingResp, error) {
	return PingResp{Node: n.self.Clone(), InstanceID: n.instanceID}, nil
}

func (n *Node) handleGetPredecessor(_ context.Context, _ struct{}) (GetPredecessorResp, error) {
	return GetPredecessorResp{Predecessor: n.Predecessor()}, nil
}

func (n *Node) handleGetSuccessors(_ context.Context, _ struct{}) (GetSuccessorsResp, error) {
	return GetSuccessorsResp{Successors: n.Successors(), InstanceID: n.instanceID}, nil
}

// handleNotify adopts closer predecessor and copies owned files while retaining local replicas.
func (n *Node) handleNotify(_ context.Context, req NotifyReq) (NotifyResp, error) {
	cand := req.Candidate.Clone()
	if cand.IsZero() || cand.Equal(n.self) {
		return NotifyResp{}, nil
	}

	changed := false
	accepted := false
	n.mu.Lock()
	if n.predecessor == nil || ring.Between(cand.ID, n.predecessor.ID, n.self.ID, false) {
		c := cand.Clone()
		n.predecessor = &c
		changed = true
		accepted = true
	} else if n.predecessor.Equal(cand) {
		accepted = true
	}
	n.mu.Unlock()

	if !accepted {
		return NotifyResp{}, nil
	}
	n.router.ObservePeer(cand)
	if !changed {
		return NotifyResp{}, nil
	}

	transferred := n.store.ListOutsideRange(cand.ID, n.self.ID, true)
	return NotifyResp{Transferred: transferred}, nil
}

func (n *Node) handleStoreFile(ctx context.Context, req StoreFileReq) (StoreFileResp, error) {
	entry, err := n.store.Put(req.Name, req.Content)
	if err != nil {
		return StoreFileResp{}, err
	}
	n.replicateEntries(ctx, []storage.Entry{entry})
	return StoreFileResp{Entry: entry}, nil
}

func (n *Node) handleGetFile(_ context.Context, req GetFileReq) (GetFileResp, error) {
	entry, ok := n.store.Get(req.Name)
	return GetFileResp{Entry: entry, Found: ok}, nil
}

// StoreLocalFile reads a file from disk, locates its Chord owner, uploads, and replicates it.
func (n *Node) StoreLocalFile(ctx context.Context, localPath string) (ring.NodeRef, storage.Entry, error) {
	data, err := os.ReadFile(localPath)
	if err != nil {
		return ring.NodeRef{}, storage.Entry{}, err
	}
	name := filepath.Base(localPath)
	return n.StoreContent(ctx, name, string(data))
}

func (n *Node) StoreContent(ctx context.Context, name, content string) (ring.NodeRef, storage.Entry, error) {
	key := ring.HashString(name)
	var excluded []string
	maxAttempts := n.cfg.NumSuccessors + 2

	for attempt := 0; attempt < maxAttempts; attempt++ {
		res, err := n.findSuccessorWithExclusion(ctx, key, excluded)
		if err != nil {
			return ring.NodeRef{}, storage.Entry{}, err
		}

		if res.Owner.Equal(n.self) {
			entry, err := n.store.Put(name, content)
			if err != nil {
				return ring.NodeRef{}, storage.Entry{}, err
			}
			n.replicateEntries(ctx, []storage.Entry{entry})
			return res.Owner, entry, nil
		}

		var resp StoreFileResp
		if err := n.transport.Call(ctx, res.Owner.Address, RPCStoreFile, StoreFileReq{
			Name:    name,
			Content: content,
		}, &resp); err != nil {
			n.router.RemovePeer(res.Owner)
			excluded = append(excluded, res.Owner.Address)
			continue
		}
		return res.Owner, resp.Entry, nil
	}
	return ring.NodeRef{}, storage.Entry{}, errors.New("store: all candidate owners unreachable")
}

// LookupFile resolves the Chord owner for filename with failover across crashed owners.
func (n *Node) LookupFile(ctx context.Context, name string) (routing.LookupResult, storage.Entry, error) {
	key := ring.HashString(name)
	var excluded []string
	maxAttempts := n.cfg.NumSuccessors + 2

	for attempt := 0; attempt < maxAttempts; attempt++ {
		res, err := n.findSuccessorWithExclusion(ctx, key, excluded)
		if err != nil {
			return routing.LookupResult{}, storage.Entry{}, err
		}

		if res.Owner.Equal(n.self) {
			entry, ok := n.store.Get(name)
			if !ok {
				return res, storage.Entry{}, ErrFileNotFound
			}
			return res, entry, nil
		}

		var resp GetFileResp
		if err := n.transport.Call(ctx, res.Owner.Address, RPCGetFile, GetFileReq{Name: name}, &resp); err != nil {
			n.router.RemovePeer(res.Owner)
			excluded = append(excluded, res.Owner.Address)
			continue
		}
		if !resp.Found {
			return res, storage.Entry{}, ErrFileNotFound
		}
		return res, resp.Entry, nil
	}
	return routing.LookupResult{}, storage.Entry{}, errors.New("lookup: all candidate owners unreachable")
}

func (n *Node) findSuccessorWithExclusion(ctx context.Context, id *big.Int, excluded []string) (routing.LookupResult, error) {
	if len(excluded) > 0 {
		if ex, ok := n.router.(excludingRouter); ok {
			return ex.FindSuccessorExcluding(ctx, id, excluded)
		}
	}
	return n.router.FindSuccessor(ctx, id)
}
