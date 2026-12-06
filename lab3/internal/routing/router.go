package routing

import (
	"context"
	"math/big"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
)

// LookupResult captures the resolved owner node and routing step metrics.
type LookupResult struct {
	Owner      ring.NodeRef
	Hops       int
	Rounds     int
	LocalSteps int
}

// RingView exposes read-only local and remote Chord ring operations to a Router.
type RingView interface {
	Self() ring.NodeRef
	Predecessor() *ring.NodeRef
	Successors() []ring.NodeRef
	GetRemotePredecessor(ctx context.Context, addr string) (*ring.NodeRef, error)
	GetRemoteSuccessors(ctx context.Context, addr string) ([]ring.NodeRef, error)
	Ping(ctx context.Context, addr string) error
}

// Router abstracts pluggable DHT routing tables (Chord FingerTable or Kademlia k-buckets).
type Router interface {
	RegisterRPCs(t *transport.TCPTransport)
	OnCreate()
	OnJoin(ctx context.Context, bootstrap ring.NodeRef) (ring.NodeRef, error)
	FindSuccessor(ctx context.Context, id *big.Int) (LookupResult, error)
	Maintain(ctx context.Context)
	ObservePeer(peer ring.NodeRef)
	RemovePeer(peer ring.NodeRef)
	FormatRoutingState() string
	RoutingTableSize() int
}
