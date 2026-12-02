package mrdist

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
)

func wcMap(filename, contents string) []KeyValue {
	words := strings.FieldsFunc(contents, func(r rune) bool { return !unicode.IsLetter(r) })
	kva := make([]KeyValue, 0, len(words))
	for _, w := range words {
		kva = append(kva, KeyValue{Key: w, Value: "1"})
	}
	return kva
}

func wcReduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}

func createSampleInputs(t *testing.T, dir string) ([]string, string) {
	t.Helper()
	samples := []string{
		"distributed systems map reduce worker coordinator network",
		"map tasks partition intermediate keys across remote workers",
		"reduce workers fetch remote intermediate files over tcp http",
		"coordinator restarts recover state and handle straggler workers cleanly",
	}
	files := make([]string, 0, len(samples))
	counts := make(map[string]int)
	for i, text := range samples {
		p := filepath.Join(dir, fmt.Sprintf("split-%d.txt", i))
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatalf("write input %d: %v", i, err)
		}
		files = append(files, p)
		for _, kv := range wcMap(p, text) {
			counts[kv.Key]++
		}
	}

	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var expected strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&expected, "%s %d\n", k, counts[k])
	}
	return files, expected.String()
}

func collectSortedOutputs(t *testing.T, outDir string, nReduce int) string {
	t.Helper()
	var lines []string
	for r := 0; r < nReduce; r++ {
		data, err := os.ReadFile(filepath.Join(outDir, fmt.Sprintf("mr-out-%d", r)))
		if err != nil {
			t.Fatalf("read mr-out-%d: %v", r, err)
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if line != "" {
				lines = append(lines, line)
			}
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n") + "\n"
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve tcp port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// TestDistributedWordCountNoDuplicateWork verifies Lab 2.1 end-to-end without
// any shared filesystem and confirms zero duplicate executions when all workers are healthy.
func TestDistributedWordCountNoDuplicateWork(t *testing.T) {
	base := t.TempDir()
	inDir := filepath.Join(base, "inputs")
	outDir := filepath.Join(base, "coord-out")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files, expected := createSampleInputs(t, inDir)

	const nReduce = 3
	coord, err := MakeCoordinator(files, CoordinatorConfig{
		ListenAddr: "127.0.0.1:0",
		NReduce:    nReduce,
		OutputDir:  outDir,
	})
	if err != nil {
		t.Fatalf("MakeCoordinator: %v", err)
	}
	defer coord.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wDir := filepath.Join(base, fmt.Sprintf("worker-%d", i))
		wg.Add(1)
		go func(id int, dir string) {
			defer wg.Done()
			errCh <- Worker(WorkerConfig{
				WorkerID:         fmt.Sprintf("w-%d", id),
				CoordAddr:        coord.Addr(),
				ListenAddr:       "127.0.0.1:0",
				WorkDir:          dir,
				RetryTimeout:     5 * time.Second,
				ProgressInterval: 100 * time.Millisecond,
			}, wcMap, wcReduce)
		}(i, wDir)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("worker returned error: %v", err)
		}
	}
	if !coord.Done() {
		t.Fatal("coordinator should be Done")
	}

	got := collectSortedOutputs(t, outDir, nReduce)
	if got != expected {
		t.Fatalf("output mismatch:\ngot:\n%s\nwant:\n%s", got, expected)
	}

	// Verify intermediate files were NOT stored in coordinator's OutputDir.
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "mr-map-") {
			t.Fatalf("unexpected intermediate file %s in coordinator output dir", e.Name())
		}
	}

	// Verify no task was executed more than once when no worker failed or slowed down.
	coord.mu.Lock()
	defer coord.mu.Unlock()
	for id, mt := range coord.MapTasks {
		if mt.Attempts != 1 || mt.SpeculativeCount != 0 {
			t.Fatalf("map %d executed %d times (spec=%d), want 1 (spec=0)", id, mt.Attempts, mt.SpeculativeCount)
		}
	}
	for id, rt := range coord.ReduceTasks {
		if rt.Attempts != 1 || rt.SpeculativeCount != 0 {
			t.Fatalf("reduce %d executed %d times (spec=%d), want 1 (spec=0)", id, rt.Attempts, rt.SpeculativeCount)
		}
	}
}

// TestLostCompletedMapWorkerRecovery verifies Lab 2.1: when a worker that completed
// Map tasks crashes before Reduce tasks fetch its intermediate files, only its
// lost Map tasks are re-executed and the job still completes accurately.
func TestLostCompletedMapWorkerRecovery(t *testing.T) {
	base := t.TempDir()
	inDir := filepath.Join(base, "inputs")
	outDir := filepath.Join(base, "coord-out")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files, expected := createSampleInputs(t, inDir)

	const nReduce = 3
	coord, err := MakeCoordinator(files, CoordinatorConfig{
		ListenAddr:         "127.0.0.1:0",
		NReduce:            nReduce,
		OutputDir:          outDir,
		DisableSpeculative: true,
	})
	if err != nil {
		t.Fatalf("MakeCoordinator: %v", err)
	}
	defer coord.Close()

	// Start w-dead first so it claims Map 0 (sleeping 80ms inside mapf), while
	// healthy workers w-2 and w-3 start immediately after to claim Maps 1..3
	// (holding Map 3 on allowLastMap). Once w-dead finishes Map 0, it enters
	// ActionWait with 0 in-progress tasks; then we crash w-dead and release Map 3.
	stopW1 := make(chan struct{})
	allowLastMap := make(chan struct{})
	var releaseLastOnce sync.Once
	releaseLast := func() { releaseLastOnce.Do(func() { close(allowLastMap) }) }
	defer releaseLast()

	w1Started := make(chan struct{})
	var w1StartOnce sync.Once
	w1Done := make(chan error, 1)
	go func() {
		w1Done <- Worker(WorkerConfig{
			WorkerID:     "w-dead",
			CoordAddr:    coord.Addr(),
			ListenAddr:   "127.0.0.1:0",
			WorkDir:      filepath.Join(base, "w1"),
			RetryTimeout: 5 * time.Second,
			StopCh:       stopW1,
		}, func(fn, contents string) []KeyValue {
			w1StartOnce.Do(func() { close(w1Started) })
			sleepOrStop(stopW1, 80*time.Millisecond)
			return wcMap(fn, contents)
		}, wcReduce)
	}()

	select {
	case <-w1Started:
	case <-time.After(5 * time.Second):
		close(stopW1)
		t.Fatal("w-dead never started Map 0")
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for i := 2; i <= 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			errCh <- Worker(WorkerConfig{
				WorkerID:     fmt.Sprintf("w-%d", id),
				CoordAddr:    coord.Addr(),
				ListenAddr:   "127.0.0.1:0",
				WorkDir:      filepath.Join(base, fmt.Sprintf("w%d", id)),
				RetryTimeout: 5 * time.Second,
			}, func(fn, contents string) []KeyValue {
				if strings.HasSuffix(fn, "split-3.txt") {
					<-allowLastMap
				}
				return wcMap(fn, contents)
			}, wcReduce)
		}(i)
	}

	// Wait until Maps 0..2 are completed (Map 0 on w-dead, Maps 1..2 on healthy workers)
	// and Map 3 is in-progress on a healthy worker.
	var w1Addr string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		coord.mu.Lock()
		for id := 0; id < len(files); id++ {
			mt := coord.MapTasks[id]
			if id == 3 {
				if mt.Status != StatusInProgress {
					ready = false
				}
				for _, att := range mt.ActiveAttempts {
					if att.WorkerID == "w-dead" {
						ready = false
					}
				}
			} else if mt.Status != StatusCompleted {
				ready = false
			}
		}
		if ready {
			w1Addr = coord.MapTasks[0].WorkerAddr
		}
		coord.mu.Unlock()
		if ready && w1Addr != "" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if w1Addr == "" {
		close(stopW1)
		t.Fatal("timed out waiting for barrier state before crashing w-dead")
	}

	// Record which completed Maps live on w-dead vs healthy workers before crashing w-dead.
	lostMaps := make(map[int]bool)
	coord.mu.Lock()
	for id, mt := range coord.MapTasks {
		if mt.Status == StatusCompleted && mt.WorkerAddr == w1Addr {
			lostMaps[id] = true
		}
	}
	coord.mu.Unlock()
	if len(lostMaps) == 0 {
		close(stopW1)
		t.Fatal("expected at least one completed Map hosted on w-dead")
	}

	// Crash w-dead before Reduce phase begins, then release split-3 on the healthy worker.
	close(stopW1)
	<-w1Done
	releaseLast()

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("healthy worker failed: %v", err)
		}
	}
	if !coord.Done() {
		t.Fatal("coordinator should be Done after recovery")
	}

	got := collectSortedOutputs(t, outDir, nReduce)
	if got != expected {
		t.Fatalf("output mismatch after lost-map recovery:\ngot:\n%s\nwant:\n%s", got, expected)
	}

	// Verify ONLY lost Maps hosted on w-dead were re-executed (Attempts >= 2);
	// healthy workers' Maps were executed exactly once.
	coord.mu.Lock()
	defer coord.mu.Unlock()
	for id, mt := range coord.MapTasks {
		if lostMaps[id] {
			if mt.Attempts < 2 {
				t.Fatalf("lost map %d should have been re-executed, got attempts=%d", id, mt.Attempts)
			}
		} else if mt.Attempts != 1 {
			t.Fatalf("healthy map %d should not have been re-executed, got attempts=%d", id, mt.Attempts)
		}
	}
}

// TestCoordinatorCrashRestartAndReconnect verifies Lab 2.2:
// Coordinator persists state to disk, crashes mid-job, restarts on the same address,
// workers retry instead of exiting, and in-progress results assigned by the old
// Coordinator are accepted by the restarted Coordinator.
func TestCoordinatorCrashRestartAndReconnect(t *testing.T) {
	base := t.TempDir()
	inDir := filepath.Join(base, "inputs")
	outDir := filepath.Join(base, "coord-out")
	stateFile := filepath.Join(base, "state", "coord.json")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files, expected := createSampleInputs(t, inDir)

	addr := freeTCPAddr(t)
	const nReduce = 3
	coord1, err := MakeCoordinator(files, CoordinatorConfig{
		ListenAddr:         addr,
		NReduce:            nReduce,
		OutputDir:          outDir,
		StateFile:          stateFile,
		DisableSpeculative: true,
	})
	if err != nil {
		t.Fatalf("MakeCoordinator #1: %v", err)
	}

	// Signal when Map #1 starts so we can crash Coordinator #1 while Map #1 is in-flight
	// and Map #0 is already completed.
	map1Started := make(chan struct{})
	releaseMap1 := make(chan struct{})
	var onceStart sync.Once

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			errCh <- Worker(WorkerConfig{
				WorkerID:      fmt.Sprintf("w-%d", id),
				CoordAddr:     addr,
				ListenAddr:    "127.0.0.1:0",
				WorkDir:       filepath.Join(base, fmt.Sprintf("w%d", id)),
				RetryTimeout:  8 * time.Second,
				RetryInterval: 50 * time.Millisecond,
			}, func(fn, contents string) []KeyValue {
				if strings.HasSuffix(fn, "split-1.txt") {
					onceStart.Do(func() { close(map1Started) })
					<-releaseMap1
				}
				return wcMap(fn, contents)
			}, wcReduce)
		}(i)
	}

	// Wait until split-0 is completed AND split-1 is in-progress.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseMap1) }) }
	defer release()

	select {
	case <-map1Started:
	case <-time.After(5 * time.Second):
		_ = coord1.Close()
		t.Fatal("timed out waiting for split-1 to start")
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitDeadline) {
		coord1.mu.Lock()
		done0 := coord1.MapTasks[0].Status == StatusCompleted
		coord1.mu.Unlock()
		if done0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Crash Coordinator #1!
	if err := coord1.Close(); err != nil {
		t.Fatalf("close coord1: %v", err)
	}

	// Let split-1 finish while Coordinator is DOWN so it must retry ReportTask!
	release()
	time.Sleep(350 * time.Millisecond)

	// Restart Coordinator #2 from persisted StateFile on the same address.
	coord2, err := MakeCoordinator(files, CoordinatorConfig{
		ListenAddr:         addr,
		NReduce:            nReduce,
		OutputDir:          outDir,
		StateFile:          stateFile,
		DisableSpeculative: true,
	})
	if err != nil {
		t.Fatalf("MakeCoordinator #2 (restart): %v", err)
	}
	defer coord2.Close()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("worker failed across coordinator restart: %v", err)
		}
	}
	if !coord2.Done() {
		t.Fatal("restarted coordinator should be Done")
	}

	got := collectSortedOutputs(t, outDir, nReduce)
	if got != expected {
		t.Fatalf("output mismatch after coordinator restart:\ngot:\n%s\nwant:\n%s", got, expected)
	}

	// Confirm split-0 (completed before crash) and split-1 (assigned before crash)
	// were NOT re-executed after restart.
	coord2.mu.Lock()
	defer coord2.mu.Unlock()
	if coord2.MapTasks[0].Attempts != 1 {
		t.Fatalf("split-0 should have resumed as completed (attempts=1), got %d", coord2.MapTasks[0].Attempts)
	}
	if coord2.MapTasks[1].Attempts != 1 {
		t.Fatalf("split-1 result from old coordinator should have been accepted (attempts=1), got %d", coord2.MapTasks[1].Attempts)
	}
}

// TestWorkerDetectsUnreachableCoordinator verifies Lab 2.2:
// A worker does NOT mistake an unreachable coordinator for "job done" (nil return).
func TestWorkerDetectsUnreachableCoordinator(t *testing.T) {
	deadAddr := freeTCPAddr(t)
	err := Worker(WorkerConfig{
		WorkerID:      "w-orphan",
		CoordAddr:     deadAddr,
		ListenAddr:    "127.0.0.1:0",
		WorkDir:       t.TempDir(),
		DialTimeout:   100 * time.Millisecond,
		RetryTimeout:  300 * time.Millisecond,
		RetryInterval: 50 * time.Millisecond,
	}, wcMap, wcReduce)
	if err == nil {
		t.Fatal("expected error when coordinator is unreachable, got nil (mistook for job done)")
	}
}

// TestLATEStragglerMitigation verifies Lab 2.3:
// When one worker is artificially slowed down (6s vs ~20ms), LATE speculative execution
// launches a backup on an idle fast worker and finishes far faster than the 10s timeout.
func TestLATEStragglerMitigation(t *testing.T) {
	base := t.TempDir()
	inDir := filepath.Join(base, "inputs")
	outDir := filepath.Join(base, "coord-out")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files, expected := createSampleInputs(t, inDir)

	const nReduce = 2
	coord, err := MakeCoordinator(files, CoordinatorConfig{
		ListenAddr:            "127.0.0.1:0",
		NReduce:               nReduce,
		OutputDir:             outDir,
		TaskTimeout:           10 * time.Second,
		SpeculativeMinElapsed: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("MakeCoordinator: %v", err)
	}
	defer coord.Close()

	start := time.Now()
	slowStop := make(chan struct{})
	slowDone := make(chan error, 1)

	// Worker-0 is intentionally slow via TaskDelay (simulates a 6s straggler).
	go func() {
		slowDone <- Worker(WorkerConfig{
			WorkerID:         "w-slow",
			CoordAddr:        coord.Addr(),
			ListenAddr:       "127.0.0.1:0",
			WorkDir:          filepath.Join(base, "w-slow"),
			RetryTimeout:     5 * time.Second,
			ProgressInterval: 50 * time.Millisecond,
			TaskDelay:        6 * time.Second,
			StopCh:           slowStop,
		}, wcMap, wcReduce)
	}()

	// Fast workers 1 & 2 run at normal speed.
	var fastWG sync.WaitGroup
	errCh := make(chan error, 2)
	for i := 1; i <= 2; i++ {
		fastWG.Add(1)
		go func(id int) {
			defer fastWG.Done()
			errCh <- Worker(WorkerConfig{
				WorkerID:         fmt.Sprintf("w-fast-%d", id),
				CoordAddr:        coord.Addr(),
				ListenAddr:       "127.0.0.1:0",
				WorkDir:          filepath.Join(base, fmt.Sprintf("w-fast-%d", id)),
				RetryTimeout:     5 * time.Second,
				ProgressInterval: 50 * time.Millisecond,
			}, wcMap, wcReduce)
		}(i)
	}

	fastWG.Wait()
	elapsed := time.Since(start)
	close(slowStop)
	<-slowDone
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("fast worker failed: %v", err)
		}
	}
	if !coord.Done() {
		t.Fatal("coordinator should be Done")
	}

	// Must finish well under the 6s slow task and 10s timeout!
	if elapsed >= 4*time.Second {
		t.Fatalf("LATE straggler mitigation took too long: %v (expected < 4s)", elapsed)
	}

	got := collectSortedOutputs(t, outDir, nReduce)
	if got != expected {
		t.Fatalf("output mismatch with LATE speculation:\ngot:\n%s\nwant:\n%s", got, expected)
	}

	stats := coord.Stats()
	if stats.JobElapsed <= 0 || stats.JobElapsed >= 4*time.Second {
		t.Fatalf("unexpected JobElapsed: %v", stats.JobElapsed)
	}
	if stats.MapSpeculative < 1 {
		t.Fatalf("expected at least 1 speculative map execution, got %+v", stats)
	}
}

func TestRequestTaskActionAndType(t *testing.T) {
	base := t.TempDir()
	files, _ := createSampleInputs(t, base)
	coord, err := MakeCoordinator(files[:1], CoordinatorConfig{
		ListenAddr:         "127.0.0.1:0",
		NReduce:            1,
		OutputDir:          filepath.Join(base, "out"),
		DisableSpeculative: true,
	})
	if err != nil {
		t.Fatalf("MakeCoordinator: %v", err)
	}
	defer coord.Close()

	// Map assigned
	reply := RequestTaskReply{}
	if err := coord.RequestTask(&RequestTaskArgs{WorkerID: "w1", WorkerAddr: "127.0.0.1:1001"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Action != ActionAssign || reply.TaskType != TaskTypeMap || reply.TaskID != 0 {
		t.Fatalf("expected map assignment, got %+v", reply)
	}

	// Wait while Map is in progress
	reply = RequestTaskReply{TaskType: TaskTypeMap, Filename: "stale.txt", Attempts: 99}
	if err := coord.RequestTask(&RequestTaskArgs{WorkerID: "w2", WorkerAddr: "127.0.0.1:1002"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Action != ActionWait || reply.TaskType != "" || reply.Filename != "" || reply.Attempts != 0 {
		t.Fatalf("expected ActionWait with cleared task fields, got %+v", reply)
	}

	// Complete Map -> Reduce assigned
	var rep ReportTaskReply
	if err := coord.ReportTask(&ReportTaskArgs{
		WorkerID:   "w1",
		WorkerAddr: "127.0.0.1:1001",
		TaskType:   TaskTypeMap,
		TaskID:     0,
		Attempts:   1,
	}, &rep); err != nil || !rep.Accepted {
		t.Fatalf("ReportTask map failed: accepted=%v err=%v", rep.Accepted, err)
	}

	reply = RequestTaskReply{}
	if err := coord.RequestTask(&RequestTaskArgs{WorkerID: "w1", WorkerAddr: "127.0.0.1:1001"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Action != ActionAssign || reply.TaskType != TaskTypeReduce || reply.TaskID != 0 {
		t.Fatalf("expected reduce assignment, got %+v", reply)
	}

	// Wait while Reduce is in progress
	reply = RequestTaskReply{}
	if err := coord.RequestTask(&RequestTaskArgs{WorkerID: "w2", WorkerAddr: "127.0.0.1:1002"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Action != ActionWait || reply.TaskType != "" {
		t.Fatalf("expected ActionWait while reduce runs, got %+v", reply)
	}

	// Complete Reduce -> Exit
	if err := coord.ReportTask(&ReportTaskArgs{
		WorkerID: "w1",
		TaskType: TaskTypeReduce,
		TaskID:   0,
		Attempts: 1,
		Output:   []byte("k 1\n"),
	}, &rep); err != nil || !rep.Accepted {
		t.Fatalf("ReportTask reduce failed: accepted=%v err=%v", rep.Accepted, err)
	}

	reply = RequestTaskReply{}
	if err := coord.RequestTask(&RequestTaskArgs{WorkerID: "w2", WorkerAddr: "127.0.0.1:1002"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Action != ActionExit || reply.TaskType != "" {
		t.Fatalf("expected ActionExit after all tasks complete, got %+v", reply)
	}
}
