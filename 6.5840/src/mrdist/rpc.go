package mrdist

import "6.5840/mr"

// KeyValue aliases mr.KeyValue so mrdist can load the same mrapps/*.so Go plugins
// without type mismatch panics during plugin.Lookup type assertions.
type KeyValue = mr.KeyValue

// TaskStatus represents the lifecycle state of a task tracked by Coordinator.
type TaskStatus string

const (
	DefaultCoordAddr = "127.0.0.1:1234"

	StatusInit       TaskStatus = "init"
	StatusInProgress TaskStatus = "in_progress"
	StatusCompleted  TaskStatus = "completed"
	StatusFailed     TaskStatus = "failed"
)

// TaskAction represents the scheduling directive returned by Coordinator.RequestTask.
type TaskAction string

const (
	ActionAssign TaskAction = "assign"
	ActionWait   TaskAction = "wait"
	ActionExit   TaskAction = "exit"
)

// TaskType identifies the kind of MapReduce task to execute or report.
type TaskType string

const (
	TaskTypeMap    TaskType = "map"
	TaskTypeReduce TaskType = "reduce"
)

// MapLocation describes where a Reduce worker can fetch the intermediate output
// of a completed Map task over the network.
type MapLocation struct {
	MapID      int    `json:"map_id"`
	WorkerAddr string `json:"worker_addr"` // Reachable host:port of the Map worker's file server
	Attempt    int    `json:"attempt"`
}

type RequestTaskArgs struct {
	WorkerID   string
	WorkerAddr string // Reachable host:port of this worker's file server
}

type RequestTaskReply struct {
	Action       TaskAction
	TaskType     TaskType
	TaskID       int
	Filename     string        // Logical input name for Map tasks
	NReduce      int
	NMap         int
	Attempts     int
	MapLocations []MapLocation // Populated for Reduce tasks
}

type ReportTaskArgs struct {
	WorkerID   string
	WorkerAddr string
	TaskType   TaskType
	TaskID     int
	Attempts   int
	Output     []byte // Final mr-out-X bytes sent back to coordinator for Reduce tasks
}

type ReportTaskReply struct {
	Accepted bool
}

// ReportFetchFailedArgs notifies the coordinator that a Reduce worker could not
// fetch intermediate files from a previously completed Map worker (Lab 2.1).
type ReportFetchFailedArgs struct {
	WorkerID      string
	ReduceID      int
	ReduceAttempt int
	MapID         int
	FailedAddr    string
	Attempt       int
}

type ReportFetchFailedReply struct {
	Acknowledged bool
}

// ReportProgressArgs lets a worker periodically report task progress for
// straggler mitigation / speculative execution (Lab 2.3).
type ReportProgressArgs struct {
	WorkerID string
	TaskType TaskType
	TaskID   int
	Attempts int
	Progress float64 // 0.0 to 1.0
}

type ReportProgressReply struct {
	OK bool
}
