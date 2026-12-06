package node

import (
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/storage"
)

const (
	RPCPing           = "Node.Ping"
	RPCGetPredecessor = "Node.GetPredecessor"
	RPCGetSuccessors  = "Node.GetSuccessors"
	RPCNotify         = "Node.Notify"
	RPCStoreFile      = "Node.StoreFile"
	RPCGetFile        = "Node.GetFile"
	RPCReplicateFiles = "Node.ReplicateFiles"
)

type PingResp struct {
	Node       ring.NodeRef `json:"node"`
	InstanceID int64        `json:"instance_id"`
}

type GetPredecessorResp struct {
	Predecessor *ring.NodeRef `json:"predecessor,omitempty"`
}

type GetSuccessorsResp struct {
	Successors []ring.NodeRef `json:"successors"`
	InstanceID int64          `json:"instance_id"`
}

type NotifyReq struct {
	Candidate ring.NodeRef `json:"candidate"`
}

type NotifyResp struct {
	Transferred []storage.Entry `json:"transferred,omitempty"`
}

type StoreFileReq struct {
	Name    string `json:"name"`
	Content string `json:"content"`
}

type StoreFileResp struct {
	Entry storage.Entry `json:"entry"`
}

type GetFileReq struct {
	Name string `json:"name"`
}

type GetFileResp struct {
	Entry storage.Entry `json:"entry"`
	Found bool          `json:"found"`
}

type ReplicateFilesReq struct {
	Entries []storage.Entry `json:"entries"`
}

type ReplicateFilesResp struct {
	Applied    int   `json:"applied"`
	InstanceID int64 `json:"instance_id"`
}
