package mrdist

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultTaskTimeout           = 10 * time.Second
	defaultSpeculativeMinElapsed = 1 * time.Second
)

type CoordinatorConfig struct {
	ListenAddr            string        // TCP address to listen on, e.g. ":1234" or "0.0.0.0:1234"
	NReduce               int           // Number of reduce buckets
	OutputDir             string        // Directory where final mr-out-X files are written
	StateFile             string        // Optional local path for checkpoint persistence (Lab 2.2)
	TaskTimeout           time.Duration // Reassignment timeout (default 10s)
	DisableSpeculative    bool          // Disable LATE speculative execution (useful for A/B comparison)
	SpeculativeMinElapsed time.Duration // Minimum task runtime before considering speculation (default 1s)
}

// AttemptState tracks a single running execution attempt of a task for
// timeout handling, first-win commits, and LATE straggler detection.
type AttemptState struct {
	Attempt        int       `json:"attempt"`
	WorkerID       string    `json:"worker_id"`
	WorkerAddr     string    `json:"worker_addr"`
	StartTime      time.Time `json:"start_time"`
	Progress       float64   `json:"progress"`
	LastProgressAt time.Time `json:"last_progress_at"`
	Speculative    bool      `json:"speculative"`
}

type MapTask struct {
	ID               int                   `json:"id"`
	Filename         string                `json:"filename"`
	Status           TaskStatus            `json:"status"`
	StartTime        time.Time             `json:"start_time"`
	Attempts         int                   `json:"attempts"`
	MinValidAttempt  int                   `json:"min_valid_attempt"`
	WorkerAddr       string                `json:"worker_addr"`
	WinningAttempt   int                   `json:"winning_attempt"`
	ActiveAttempts   map[int]*AttemptState `json:"active_attempts"`
	SpeculativeCount int                   `json:"speculative_count"`
}

type ReduceTask struct {
	ID               int                   `json:"id"`
	Status           TaskStatus            `json:"status"`
	StartTime        time.Time             `json:"start_time"`
	Attempts         int                   `json:"attempts"`
	MinValidAttempt  int                   `json:"min_valid_attempt"`
	WinningAttempt   int                   `json:"winning_attempt"`
	ActiveAttempts   map[int]*AttemptState `json:"active_attempts"`
	SpeculativeCount int                   `json:"speculative_count"`
}

type workerPerf struct {
	Completed int     `json:"completed"`
	TotalSec  float64 `json:"total_sec"`
}

type CoordinatorStats struct {
	MapTasks          int
	MapAttempts       int
	MapSpeculative    int
	ReduceTasks       int
	ReduceAttempts    int
	ReduceSpeculative int
	JobElapsed        time.Duration // From first task assigned until job completion
	WallElapsed       time.Duration // From MakeCoordinator until job completion (or now)
}

type coordinatorSnapshot struct {
	NReduce                 int                    `json:"n_reduce"`
	MapTasks                map[int]*MapTask       `json:"map_tasks"`
	ReduceTasks             map[int]*ReduceTask    `json:"reduce_tasks"`
	CompletedMapDurations   []float64              `json:"completed_map_durations"`
	CompletedReduceDuration []float64              `json:"completed_reduce_durations"`
	WorkerStats             map[string]*workerPerf `json:"worker_stats"`
	FirstTaskAt             time.Time              `json:"first_task_at"`
	CompletedAt             time.Time              `json:"completed_at"`
}

type Coordinator struct {
	mu          sync.Mutex
	cfg         CoordinatorConfig
	MapTasks    map[int]*MapTask
	ReduceTasks map[int]*ReduceTask

	completedMapDurations    []float64
	completedReduceDurations []float64
	workerStats              map[string]*workerPerf

	createdAt   time.Time
	firstTaskAt time.Time
	completedAt time.Time

	listener net.Listener
	httpSrv  *http.Server
}

// MakeCoordinator initializes a TCP-backed Coordinator that serves both Go RPC
// and HTTP input-file downloads on the same port.
func MakeCoordinator(files []string, cfg CoordinatorConfig) (*Coordinator, error) {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = DefaultCoordAddr
	}
	if cfg.NReduce <= 0 {
		return nil, fmt.Errorf("invalid nReduce %d", cfg.NReduce)
	}
	if cfg.OutputDir == "" {
		cfg.OutputDir = "."
	}
	if cfg.TaskTimeout <= 0 {
		cfg.TaskTimeout = defaultTaskTimeout
	}
	if cfg.SpeculativeMinElapsed <= 0 {
		cfg.SpeculativeMinElapsed = defaultSpeculativeMinElapsed
	}

	c := &Coordinator{
		cfg:         cfg,
		MapTasks:    make(map[int]*MapTask, len(files)),
		ReduceTasks: make(map[int]*ReduceTask, cfg.NReduce),
		workerStats: make(map[string]*workerPerf),
		createdAt:   time.Now(),
	}

	for id, filename := range files {
		c.MapTasks[id] = &MapTask{
			ID:              id,
			Filename:        filename,
			Status:          StatusInit,
			MinValidAttempt: 1,
			ActiveAttempts:  make(map[int]*AttemptState),
		}
	}
	for id := 0; id < cfg.NReduce; id++ {
		c.ReduceTasks[id] = &ReduceTask{
			ID:              id,
			Status:          StatusInit,
			MinValidAttempt: 1,
			ActiveAttempts:  make(map[int]*AttemptState),
		}
	}

	if cfg.StateFile != "" {
		if err := c.loadState(); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("load coordinator state: %w", err)
		}
	}

	if err := c.startServer(); err != nil {
		return nil, err
	}
	return c, nil
}

// Addr returns the bound TCP address (useful when ListenAddr uses ":0").
func (c *Coordinator) Addr() string {
	if c.listener == nil {
		return ""
	}
	return c.listener.Addr().String()
}

// Close stops the coordinator's TCP listener and HTTP/RPC server.
func (c *Coordinator) Close() error {
	if c.httpSrv != nil {
		return c.httpSrv.Close()
	}
	if c.listener != nil {
		return c.listener.Close()
	}
	return nil
}

// Done reports whether all Map and Reduce tasks have completed.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.allDoneLocked()
}

func (c *Coordinator) allDoneLocked() bool {
	for id := 0; id < len(c.MapTasks); id++ {
		if c.MapTasks[id].Status != StatusCompleted {
			return false
		}
	}
	for id := 0; id < len(c.ReduceTasks); id++ {
		if c.ReduceTasks[id].Status != StatusCompleted {
			return false
		}
	}
	return true
}

// Stats returns timing and execution attempt statistics for the job.
func (c *Coordinator) Stats() CoordinatorStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	end := c.completedAt
	if end.IsZero() {
		end = time.Now()
	}
	s := CoordinatorStats{
		MapTasks:    len(c.MapTasks),
		ReduceTasks: len(c.ReduceTasks),
		WallElapsed: end.Sub(c.createdAt),
	}
	if !c.firstTaskAt.IsZero() {
		s.JobElapsed = end.Sub(c.firstTaskAt)
	}
	for id := 0; id < len(c.MapTasks); id++ {
		t := c.MapTasks[id]
		s.MapAttempts += t.Attempts
		s.MapSpeculative += t.SpeculativeCount
	}
	for id := 0; id < len(c.ReduceTasks); id++ {
		t := c.ReduceTasks[id]
		s.ReduceAttempts += t.Attempts
		s.ReduceSpeculative += t.SpeculativeCount
	}
	return s
}

// RequestTask assigns an available Map or Reduce task (or wait/exit) to a remote worker.
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	*reply = RequestTaskReply{
		Action:  ActionWait,
		NReduce: c.cfg.NReduce,
		NMap:    len(c.MapTasks),
	}
	now := time.Now()

	// 1. Map phase: assign init or timed-out Map tasks first.
	allMapsCompleted := true
	for id := 0; id < len(c.MapTasks); id++ {
		task := c.MapTasks[id]
		if task.Status == StatusCompleted {
			continue
		}
		allMapsCompleted = false
		if !c.isTaskAvailable(task.Status, task.StartTime, now) {
			continue
		}
		c.assignMapTask(task, args, now, false, reply)
		_ = c.saveStateLocked()
		return nil
	}
	if !allMapsCompleted {
		// Consider LATE speculative execution for a slow Map task if idle worker is healthy.
		if !c.cfg.DisableSpeculative && !c.isSlowWorkerLocked(args.WorkerID) {
			if candidate := c.pickSpeculativeMapLocked(args.WorkerID, now); candidate != nil {
				c.assignMapTask(candidate, args, now, true, reply)
				_ = c.saveStateLocked()
				return nil
			}
		}
		return nil
	}

	// 2. Reduce phase: all Maps are complete; assign init or timed-out Reduce tasks.
	allReducesCompleted := true
	for id := 0; id < len(c.ReduceTasks); id++ {
		task := c.ReduceTasks[id]
		if task.Status == StatusCompleted {
			continue
		}
		allReducesCompleted = false
		if !c.isTaskAvailable(task.Status, task.StartTime, now) {
			continue
		}
		c.assignReduceTask(task, args, now, false, reply)
		_ = c.saveStateLocked()
		return nil
	}
	if !allReducesCompleted {
		if !c.cfg.DisableSpeculative && !c.isSlowWorkerLocked(args.WorkerID) {
			if candidate := c.pickSpeculativeReduceLocked(args.WorkerID, now); candidate != nil {
				c.assignReduceTask(candidate, args, now, true, reply)
				_ = c.saveStateLocked()
				return nil
			}
		}
		return nil
	}

	reply.Action = ActionExit
	return nil
}

func (c *Coordinator) isTaskAvailable(status TaskStatus, startedAt, now time.Time) bool {
	switch status {
	case StatusInit, StatusFailed:
		return true
	case StatusInProgress:
		return now.Sub(startedAt) >= c.cfg.TaskTimeout
	default:
		return false
	}
}

func (c *Coordinator) assignMapTask(
	task *MapTask,
	args *RequestTaskArgs,
	now time.Time,
	speculative bool,
	reply *RequestTaskReply,
) {
	if c.firstTaskAt.IsZero() {
		c.firstTaskAt = now
	}
	wasInProgress := task.Status == StatusInProgress
	task.Status = StatusInProgress
	task.StartTime = now
	task.Attempts++
	if speculative {
		task.SpeculativeCount++
	}
	if task.ActiveAttempts == nil {
		task.ActiveAttempts = make(map[int]*AttemptState)
	}
	task.ActiveAttempts[task.Attempts] = &AttemptState{
		Attempt:        task.Attempts,
		WorkerID:       args.WorkerID,
		WorkerAddr:     args.WorkerAddr,
		StartTime:      now,
		LastProgressAt: now,
		Speculative:    speculative,
	}

	switch {
	case speculative:
		log.Printf("[coordinator] SPECULATE(LATE) map #%d (%s) attempt=%d -> worker=%s",
			task.ID, filepath.Base(task.Filename), task.Attempts, args.WorkerID)
	case wasInProgress:
		log.Printf("[coordinator] REASSIGN(timeout) map #%d (%s) attempt=%d -> worker=%s",
			task.ID, filepath.Base(task.Filename), task.Attempts, args.WorkerID)
	default:
		log.Printf("[coordinator] ASSIGN map #%d (%s) attempt=%d -> worker=%s",
			task.ID, filepath.Base(task.Filename), task.Attempts, args.WorkerID)
	}

	reply.Action = ActionAssign
	reply.TaskType = TaskTypeMap
	reply.TaskID = task.ID
	reply.Filename = task.Filename
	reply.Attempts = task.Attempts
}

func (c *Coordinator) assignReduceTask(
	task *ReduceTask,
	args *RequestTaskArgs,
	now time.Time,
	speculative bool,
	reply *RequestTaskReply,
) {
	if c.firstTaskAt.IsZero() {
		c.firstTaskAt = now
	}
	wasInProgress := task.Status == StatusInProgress
	task.Status = StatusInProgress
	task.StartTime = now
	task.Attempts++
	if speculative {
		task.SpeculativeCount++
	}
	if task.ActiveAttempts == nil {
		task.ActiveAttempts = make(map[int]*AttemptState)
	}
	task.ActiveAttempts[task.Attempts] = &AttemptState{
		Attempt:        task.Attempts,
		WorkerID:       args.WorkerID,
		WorkerAddr:     args.WorkerAddr,
		StartTime:      now,
		LastProgressAt: now,
		Speculative:    speculative,
	}

	switch {
	case speculative:
		log.Printf("[coordinator] SPECULATE(LATE) reduce #%d attempt=%d -> worker=%s",
			task.ID, task.Attempts, args.WorkerID)
	case wasInProgress:
		log.Printf("[coordinator] REASSIGN(timeout) reduce #%d attempt=%d -> worker=%s",
			task.ID, task.Attempts, args.WorkerID)
	default:
		log.Printf("[coordinator] ASSIGN reduce #%d attempt=%d -> worker=%s",
			task.ID, task.Attempts, args.WorkerID)
	}

	locations := make([]MapLocation, 0, len(c.MapTasks))
	for id := 0; id < len(c.MapTasks); id++ {
		mt := c.MapTasks[id]
		locations = append(locations, MapLocation{
			MapID:      mt.ID,
			WorkerAddr: mt.WorkerAddr,
			Attempt:    mt.WinningAttempt,
		})
	}

	reply.Action = ActionAssign
	reply.TaskType = TaskTypeReduce
	reply.TaskID = task.ID
	reply.Attempts = task.Attempts
	reply.MapLocations = locations
}

// ReportTask records completion of a Map task (saving its WorkerAddr metadata)
// or commits a Reduce task's output bytes to Coordinator's local OutputDir.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	*reply = ReportTaskReply{}
	now := time.Now()

	switch args.TaskType {
	case TaskTypeMap:
		task, ok := c.MapTasks[args.TaskID]
		if !ok {
			return fmt.Errorf("unknown Map task %d", args.TaskID)
		}
		if task.Status == StatusCompleted {
			if task.WinningAttempt == args.Attempts {
				reply.Accepted = true
			} else {
				log.Printf("[coordinator] IGNORE stale map #%d attempt=%d from worker=%s (winner=attempt %d)",
					task.ID, args.Attempts, args.WorkerID, task.WinningAttempt)
			}
			return nil
		}
		if task.Status != StatusInProgress {
			return nil
		}
		if args.Attempts < task.MinValidAttempt || args.Attempts > task.Attempts {
			log.Printf("[coordinator] IGNORE invalid map #%d attempt=%d from worker=%s",
				task.ID, args.Attempts, args.WorkerID)
			return nil
		}
		if args.WorkerAddr == "" {
			return fmt.Errorf("missing WorkerAddr for Map task %d", args.TaskID)
		}

		// First-win: accept the first valid attempt to complete (supports speculative backups
		// as well as results reported to a restarted Coordinator for pre-crash assignments).
		var dur float64
		if att, exists := task.ActiveAttempts[args.Attempts]; exists {
			dur = now.Sub(att.StartTime).Seconds()
			if dur > 0 {
				c.completedMapDurations = append(c.completedMapDurations, dur)
				c.recordWorkerPerfLocked(args.WorkerID, dur)
			}
		}
		task.Status = StatusCompleted
		task.WorkerAddr = args.WorkerAddr
		task.WinningAttempt = args.Attempts
		task.ActiveAttempts = make(map[int]*AttemptState)
		reply.Accepted = true
		log.Printf("[coordinator] COMPLETE map #%d attempt=%d from worker=%s (addr=%s, dur=%.2fs)",
			task.ID, args.Attempts, args.WorkerID, args.WorkerAddr, dur)
		return c.saveStateLocked()

	case TaskTypeReduce:
		task, ok := c.ReduceTasks[args.TaskID]
		if !ok {
			return fmt.Errorf("unknown Reduce task %d", args.TaskID)
		}
		if task.Status == StatusCompleted {
			if task.WinningAttempt == args.Attempts {
				reply.Accepted = true
			} else {
				log.Printf("[coordinator] IGNORE stale reduce #%d attempt=%d from worker=%s (winner=attempt %d)",
					task.ID, args.Attempts, args.WorkerID, task.WinningAttempt)
			}
			return nil
		}
		if task.Status != StatusInProgress {
			return nil
		}
		if args.Attempts < task.MinValidAttempt || args.Attempts > task.Attempts {
			log.Printf("[coordinator] IGNORE invalid reduce #%d attempt=%d from worker=%s",
				task.ID, args.Attempts, args.WorkerID)
			return nil
		}

		outName := fmt.Sprintf("mr-out-%d", task.ID)
		if err := writeFileAtomic(c.cfg.OutputDir, outName, func(w io.Writer) error {
			_, err := w.Write(args.Output)
			return err
		}); err != nil {
			return fmt.Errorf("commit %s: %w", outName, err)
		}

		var dur float64
		if att, exists := task.ActiveAttempts[args.Attempts]; exists {
			dur = now.Sub(att.StartTime).Seconds()
			if dur > 0 {
				c.completedReduceDurations = append(c.completedReduceDurations, dur)
				c.recordWorkerPerfLocked(args.WorkerID, dur)
			}
		}
		task.Status = StatusCompleted
		task.WinningAttempt = args.Attempts
		task.ActiveAttempts = make(map[int]*AttemptState)
		reply.Accepted = true
		if c.allDoneLocked() && c.completedAt.IsZero() {
			c.completedAt = now
		}
		log.Printf("[coordinator] COMPLETE reduce #%d attempt=%d from worker=%s -> %s (dur=%.2fs)",
			task.ID, args.Attempts, args.WorkerID, outName, dur)
		return c.saveStateLocked()

	default:
		return fmt.Errorf("unknown task type %q", args.TaskType)
	}
}

// ReportFetchFailed handles a Reduce worker reporting that a Map worker's
// intermediate files are unreachable (e.g., the Map worker crashed after finishing Map).
func (c *Coordinator) ReportFetchFailed(args *ReportFetchFailedArgs, reply *ReportFetchFailedReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	*reply = ReportFetchFailedReply{Acknowledged: true}

	changed := false

	// Reset only completed Map tasks whose intermediate files were hosted on FailedAddr.
	var resetMaps []int
	if mt, ok := c.MapTasks[args.MapID]; ok {
		if mt.Status == StatusCompleted && mt.WorkerAddr == args.FailedAddr &&
			(args.Attempt == 0 || mt.WinningAttempt == args.Attempt) {
			for id := 0; id < len(c.MapTasks); id++ {
				t := c.MapTasks[id]
				if t.Status == StatusCompleted && t.WorkerAddr == args.FailedAddr {
					t.Status = StatusInit
					t.WorkerAddr = ""
					t.WinningAttempt = 0
					t.StartTime = time.Time{}
					t.ActiveAttempts = make(map[int]*AttemptState)
					t.SpeculativeCount = 0
					t.MinValidAttempt = t.Attempts + 1
					resetMaps = append(resetMaps, id)
					changed = true
				}
			}
		}
	}
	if len(resetMaps) > 0 {
		log.Printf("[coordinator] LOST map worker %s (reported by reduce #%d on worker=%s) -> reset map(s) %v",
			args.FailedAddr, args.ReduceID, args.WorkerID, resetMaps)
	}

	// Release the calling Reduce task if it is still in progress and matches the failed attempt.
	if rt, ok := c.ReduceTasks[args.ReduceID]; ok && rt.Status == StatusInProgress {
		if args.ReduceAttempt == 0 || rt.ActiveAttempts[args.ReduceAttempt] != nil {
			delete(rt.ActiveAttempts, args.ReduceAttempt)
			if len(rt.ActiveAttempts) == 0 || args.ReduceAttempt == 0 {
				rt.Status = StatusInit
				rt.StartTime = time.Time{}
				rt.ActiveAttempts = make(map[int]*AttemptState)
				rt.SpeculativeCount = 0
				rt.MinValidAttempt = rt.Attempts + 1
				changed = true
			}
		}
	}

	if changed {
		return c.saveStateLocked()
	}
	return nil
}

// ReportProgress receives periodic progress updates from workers for straggler detection.
func (c *Coordinator) ReportProgress(args *ReportProgressArgs, reply *ReportProgressReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	*reply = ReportProgressReply{OK: true}

	progress := args.Progress
	if progress < 0 {
		progress = 0
	}
	if progress > 1 {
		progress = 1
	}

	var active map[int]*AttemptState
	switch args.TaskType {
	case TaskTypeMap:
		if t, ok := c.MapTasks[args.TaskID]; ok && t.Status == StatusInProgress {
			active = t.ActiveAttempts
		}
	case TaskTypeReduce:
		if t, ok := c.ReduceTasks[args.TaskID]; ok && t.Status == StatusInProgress {
			active = t.ActiveAttempts
		}
	}

	if active != nil {
		if att, ok := active[args.Attempts]; ok {
			if progress >= att.Progress {
				att.Progress = progress
			}
			att.LastProgressAt = time.Now()
		}
	}
	return nil
}

// --- LATE-inspired straggler mitigation helpers (Lab 2.3) ---

func (c *Coordinator) recordWorkerPerfLocked(workerID string, durSec float64) {
	if workerID == "" || durSec <= 0 {
		return
	}
	p, ok := c.workerStats[workerID]
	if !ok {
		p = &workerPerf{}
		c.workerStats[workerID] = p
	}
	p.Completed++
	p.TotalSec += durSec
}

func (c *Coordinator) isSlowWorkerLocked(workerID string) bool {
	if workerID == "" {
		return false
	}
	me, ok := c.workerStats[workerID]
	if !ok || me.Completed == 0 {
		return false
	}
	var totalCompleted int
	var totalSec float64
	for _, p := range c.workerStats {
		totalCompleted += p.Completed
		totalSec += p.TotalSec
	}
	if totalCompleted < 2 || totalSec <= 0 {
		return false
	}
	clusterAvg := totalSec / float64(totalCompleted)
	myAvg := me.TotalSec / float64(me.Completed)
	return myAvg > 2.0*clusterAvg
}

func medianFloat64(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2.0
}

func estimateTTE(att *AttemptState, now time.Time) (elapsedSec, tteSec float64) {
	elapsedSec = now.Sub(att.StartTime).Seconds()
	if elapsedSec <= 0 {
		return 0, 0
	}
	if att.Progress >= 0.999 {
		return elapsedSec, 0
	}
	if att.Progress > 0.01 {
		rate := att.Progress / elapsedSec
		return elapsedSec, (1.0 - att.Progress) / rate
	}
	// Virtually zero progress so far -> treat as severely stalled.
	return elapsedSec, elapsedSec * 10.0
}

func workerAlreadyRunning(active map[int]*AttemptState, workerID string) bool {
	if workerID == "" {
		return false
	}
	for _, att := range active {
		if att.WorkerID == workerID {
			return true
		}
	}
	return false
}

func (c *Coordinator) evaluateStraggler(
	active map[int]*AttemptState,
	speculativeCount int,
	workerID string,
	completedDurs []float64,
	peerMaxProgress float64,
	now time.Time,
) (bool, float64) {
	if speculativeCount > 0 || len(active) != 1 {
		return false, 0
	}
	if workerAlreadyRunning(active, workerID) {
		return false, 0
	}

	var att *AttemptState
	for _, a := range active {
		att = a
	}
	minElapsed := c.cfg.SpeculativeMinElapsed.Seconds()
	elapsed, tte := estimateTTE(att, now)
	if elapsed < minElapsed {
		return false, 0
	}

	// Don't speculate a task that is about to finish anyway.
	if att.Progress >= 0.9 {
		return false, 0
	}

	// Case A: We have historical completed durations in this phase.
	if len(completedDurs) > 0 {
		medDur := medianFloat64(completedDurs)
		// Task has already taken > 2x median duration AND its remaining time exceeds median duration.
		if elapsed >= 2.0*medDur && tte >= medDur {
			return true, tte
		}
	}

	// Case B: No completed tasks yet (or comparing active peers directly).
	// If another peer is much further along, flag this task as a straggler.
	if peerMaxProgress >= 0.5 && att.Progress <= 0.5*peerMaxProgress && tte >= minElapsed {
		return true, tte
	}

	return false, 0
}

func (c *Coordinator) pickSpeculativeMapLocked(workerID string, now time.Time) *MapTask {
	maxProg := 0.0
	for id := 0; id < len(c.MapTasks); id++ {
		t := c.MapTasks[id]
		if t.Status != StatusInProgress {
			continue
		}
		for _, a := range t.ActiveAttempts {
			if a.Progress > maxProg {
				maxProg = a.Progress
			}
		}
	}

	var best *MapTask
	bestTTE := 0.0
	for id := 0; id < len(c.MapTasks); id++ {
		t := c.MapTasks[id]
		if t.Status != StatusInProgress {
			continue
		}
		ok, tte := c.evaluateStraggler(t.ActiveAttempts, t.SpeculativeCount, workerID, c.completedMapDurations, maxProg, now)
		if ok && tte > bestTTE {
			best = t
			bestTTE = tte
		}
	}
	return best
}

func (c *Coordinator) pickSpeculativeReduceLocked(workerID string, now time.Time) *ReduceTask {
	maxProg := 0.0
	for id := 0; id < len(c.ReduceTasks); id++ {
		t := c.ReduceTasks[id]
		if t.Status != StatusInProgress {
			continue
		}
		for _, a := range t.ActiveAttempts {
			if a.Progress > maxProg {
				maxProg = a.Progress
			}
		}
	}

	var best *ReduceTask
	bestTTE := 0.0
	for id := 0; id < len(c.ReduceTasks); id++ {
		t := c.ReduceTasks[id]
		if t.Status != StatusInProgress {
			continue
		}
		ok, tte := c.evaluateStraggler(t.ActiveAttempts, t.SpeculativeCount, workerID, c.completedReduceDurations, maxProg, now)
		if ok && tte > bestTTE {
			best = t
			bestTTE = tte
		}
	}
	return best
}

// --- Network Server & Input File Serving (Lab 2.1) ---

func (c *Coordinator) startServer() error {
	rpcSrv := rpc.NewServer()
	if err := rpcSrv.RegisterName("Coordinator", c); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle(rpc.DefaultRPCPath, rpcSrv)
	mux.Handle(rpc.DefaultDebugPath, rpcSrv)
	mux.HandleFunc("/inputs/", c.handleInputFile)

	l, err := net.Listen("tcp", c.cfg.ListenAddr)
	if err != nil {
		return err
	}
	c.listener = l
	c.httpSrv = &http.Server{Handler: mux}

	go func() {
		_ = c.httpSrv.Serve(l)
	}()
	return nil
}

// handleInputFile serves GET /inputs/{mapID} so remote Map workers can fetch splits
// without a shared filesystem.
func (c *Coordinator) handleInputFile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	idStr := strings.TrimPrefix(r.URL.Path, "/inputs/")
	mapID, err := strconv.Atoi(idStr)
	if err != nil {
		http.Error(w, "invalid map id", http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	task, ok := c.MapTasks[mapID]
	var filename string
	if ok {
		filename = task.Filename
	}
	c.mu.Unlock()

	if !ok {
		http.Error(w, "map task not found", http.StatusNotFound)
		return
	}
	http.ServeFile(w, r, filename)
}

// --- Coordinator Persistence (Lab 2.2) ---

func (c *Coordinator) saveStateLocked() error {
	if c.cfg.StateFile == "" {
		return nil
	}
	snap := coordinatorSnapshot{
		NReduce:                 c.cfg.NReduce,
		MapTasks:                c.MapTasks,
		ReduceTasks:             c.ReduceTasks,
		CompletedMapDurations:   c.completedMapDurations,
		CompletedReduceDuration: c.completedReduceDurations,
		WorkerStats:             c.workerStats,
		FirstTaskAt:             c.firstTaskAt,
		CompletedAt:             c.completedAt,
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(c.cfg.StateFile)
	base := filepath.Base(c.cfg.StateFile)
	return writeFileAtomic(dir, base, func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	})
}

func (c *Coordinator) loadState() error {
	data, err := os.ReadFile(c.cfg.StateFile)
	if err != nil {
		return err
	}
	var snap coordinatorSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	if snap.NReduce != c.cfg.NReduce || len(snap.MapTasks) != len(c.MapTasks) {
		return fmt.Errorf("state snapshot dimensions (maps=%d, nReduce=%d) do not match current job (maps=%d, nReduce=%d)",
			len(snap.MapTasks), snap.NReduce, len(c.MapTasks), c.cfg.NReduce)
	}

	now := time.Now()
	c.MapTasks = snap.MapTasks
	c.ReduceTasks = snap.ReduceTasks
	c.completedMapDurations = snap.CompletedMapDurations
	c.completedReduceDurations = snap.CompletedReduceDuration
	c.firstTaskAt = snap.FirstTaskAt
	c.completedAt = snap.CompletedAt
	if snap.WorkerStats != nil {
		c.workerStats = snap.WorkerStats
	}

	mapsDone, reducesDone := 0, 0
	// Reset in-progress timers so healthy workers running tasks assigned by the
	// previous Coordinator have a full timeout window to reconnect and report.
	for _, t := range c.MapTasks {
		if t.ActiveAttempts == nil {
			t.ActiveAttempts = make(map[int]*AttemptState)
		}
		if t.MinValidAttempt <= 0 {
			t.MinValidAttempt = 1
		}
		if t.Status == StatusCompleted {
			mapsDone++
		}
		if t.Status == StatusInProgress {
			t.StartTime = now
			for _, att := range t.ActiveAttempts {
				att.StartTime = now
				att.LastProgressAt = now
			}
		}
	}
	for _, t := range c.ReduceTasks {
		if t.ActiveAttempts == nil {
			t.ActiveAttempts = make(map[int]*AttemptState)
		}
		if t.MinValidAttempt <= 0 {
			t.MinValidAttempt = 1
		}
		if t.Status == StatusCompleted {
			reducesDone++
		}
		if t.Status == StatusInProgress {
			t.StartTime = now
			for _, att := range t.ActiveAttempts {
				att.StartTime = now
				att.LastProgressAt = now
			}
		}
	}
	log.Printf("[coordinator] RECOVERED state from %s (maps done=%d/%d, reduces done=%d/%d)",
		c.cfg.StateFile, mapsDone, len(c.MapTasks), reducesDone, len(c.ReduceTasks))
	return nil
}

// writeFileAtomic creates a temp file in dir, runs write, fsyncs, and renames it to target.
func writeFileAtomic(dir, filename string, write func(io.Writer) error) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".mrdist-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := write(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, filename)); err != nil {
		return err
	}
	cleanup = false
	return nil
}
