package mr

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// Avoid starting the shared RPC socket when testing scheduling decisions.
func schedulingCoordinator(nMap, nReduce int) *Coordinator {
	c := &Coordinator{
		MapTasksList:    make(map[int]*MapTask),
		ReduceTasksList: make(map[int]*ReduceTask),
		NReduce:         nReduce,
	}
	for id := 0; id < nMap; id++ {
		c.MapTasksList[id] = &MapTask{
			ID: id, Filename: fmt.Sprintf("input-%d.txt", id), Status: StatusInit,
		}
	}
	for id := 0; id < nReduce; id++ {
		c.ReduceTasksList[id] = &ReduceTask{ID: id, Status: StatusInit}
	}
	return c
}

func TestRequestTaskConcurrentAssignments(t *testing.T) {
	c := schedulingCoordinator(5, 10)
	replies := make(chan RequestTaskReply, 20)
	var requests sync.WaitGroup
	for worker := 0; worker < 20; worker++ {
		requests.Add(1)
		go func(id int) {
			defer requests.Done()
			reply := RequestTaskReply{}
			if err := c.RequestTask(&RequestTaskArgs{WorkerID: id}, &reply); err != nil {
				t.Errorf("request: %v", err)
			}
			replies <- reply
		}(worker)
	}
	requests.Wait()
	close(replies)

	assigned := make(map[int]bool)
	waits := 0
	for reply := range replies {
		if reply.NMap != 5 || reply.NReduce != 10 {
			t.Fatalf("incorrect job dimensions: %+v", reply)
		}
		switch reply.Action {
		case ActionAssign:
			if reply.TaskType != TaskTypeMap {
				t.Fatalf("task assigned before Map completion: %+v", reply)
			}
			if assigned[reply.TaskID] {
				t.Fatalf("Map %d assigned twice without timeout", reply.TaskID)
			}
			assigned[reply.TaskID] = true
			if reply.Filename != fmt.Sprintf("input-%d.txt", reply.TaskID) || reply.Attempts != 1 {
				t.Fatalf("incorrect Map assignment: %+v", reply)
			}
		case ActionWait:
			if reply.TaskType != "" {
				t.Fatalf("expected empty TaskType on wait: %+v", reply)
			}
			waits++
		default:
			t.Fatalf("unexpected action before Map completion: %+v", reply)
		}
	}
	if len(assigned) != 5 || waits != 15 {
		t.Fatalf("got %d Maps and %d waits, want 5 and 15", len(assigned), waits)
	}
}

func TestRequestTaskStages(t *testing.T) {
	c := schedulingCoordinator(2, 2)
	c.MapTasksList[0].Status = StatusCompleted
	c.MapTasksList[1].Status = StatusInProgress
	c.MapTasksList[1].StartTime = time.Now()
	reply := RequestTaskReply{TaskType: TaskTypeMap, Filename: "stale.txt", Attempts: 99}
	if err := c.RequestTask(&RequestTaskArgs{}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Action != ActionWait || reply.TaskType != "" || reply.Filename != "" || reply.Attempts != 0 {
		t.Fatalf("expected wait with cleared task fields: %+v", reply)
	}

	c.MapTasksList[1].Status = StatusCompleted
	seen := make(map[int]bool)
	for i := 0; i < 2; i++ {
		if err := c.RequestTask(&RequestTaskArgs{}, &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Action != ActionAssign || reply.TaskType != TaskTypeReduce || seen[reply.TaskID] || reply.Attempts != 1 {
			t.Fatalf("expected distinct Reduce assignment: %+v", reply)
		}
		seen[reply.TaskID] = true
	}
	c.RequestTask(&RequestTaskArgs{}, &reply)
	if reply.Action != ActionWait || reply.TaskType != "" {
		t.Fatalf("expected wait while Reduces run: %+v", reply)
	}
	for _, task := range c.ReduceTasksList {
		task.Status = StatusCompleted
	}
	c.RequestTask(&RequestTaskArgs{}, &reply)
	if reply.Action != ActionExit || reply.TaskType != "" {
		t.Fatalf("expected exit after all Reduces complete: %+v", reply)
	}
}

func TestRequestTaskRetries(t *testing.T) {
	for _, taskType := range []TaskType{TaskTypeMap, TaskTypeReduce} {
		t.Run(string(taskType), func(t *testing.T) {
			c := schedulingCoordinator(1, 1)
			if taskType == TaskTypeReduce {
				c.MapTasksList[0].Status = StatusCompleted
			}
			reply := RequestTaskReply{}
			c.RequestTask(&RequestTaskArgs{WorkerID: 1}, &reply)
			c.RequestTask(&RequestTaskArgs{WorkerID: 2}, &reply)
			if reply.Action != ActionWait {
				t.Fatalf("task retried before timeout: %+v", reply)
			}
			if taskType == TaskTypeMap {
				c.MapTasksList[0].StartTime = time.Now().Add(-11 * time.Second)
			} else {
				c.ReduceTasksList[0].StartTime = time.Now().Add(-11 * time.Second)
			}
			before := time.Now()
			c.RequestTask(&RequestTaskArgs{WorkerID: 2}, &reply)
			if reply.Action != ActionAssign || reply.TaskType != taskType || reply.TaskID != 0 || reply.Attempts != 2 {
				t.Fatalf("expected retry of timed-out task: %+v", reply)
			}
			startedAt := c.MapTasksList[0].StartTime
			if taskType == TaskTypeReduce {
				startedAt = c.ReduceTasksList[0].StartTime
			}
			if startedAt.Before(before) {
				t.Fatal("retry did not renew task start time")
			}
			c.RequestTask(&RequestTaskArgs{WorkerID: 3}, &reply)
			if reply.Action != ActionWait {
				t.Fatalf("retry immediately assigned again: %+v", reply)
			}
		})
	}
}
