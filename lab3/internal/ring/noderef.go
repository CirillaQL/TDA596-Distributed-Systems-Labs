package ring

import (
	"math/big"
	"net"
)

// NodeRef identifies and addresses a node on the 160-bit ring.
type NodeRef struct {
	Address string   `json:"address"`
	ID      *big.Int `json:"id"`
}

func (n NodeRef) Clone() NodeRef {
	return NodeRef{
		Address: n.Address,
		ID:      CloneID(n.ID),
	}
}

func (n NodeRef) IsZero() bool {
	return n.Address == "" || n.ID == nil
}

func (n NodeRef) Equal(other NodeRef) bool {
	if n.Address != other.Address {
		return false
	}
	if n.ID == nil || other.ID == nil {
		return n.ID == other.ID
	}
	return n.ID.Cmp(other.ID) == 0
}

func (n NodeRef) HostPort() (string, string) {
	host, port, err := net.SplitHostPort(n.Address)
	if err != nil {
		return n.Address, ""
	}
	return host, port
}
