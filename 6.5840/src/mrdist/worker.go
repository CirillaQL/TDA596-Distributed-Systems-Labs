package mrdist

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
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
	defaultDialTimeout      = 3 * time.Second
	defaultRPCTimeout       = 5 * time.Second
	defaultHTTPTimeout      = 5 * time.Second
	defaultRetryTimeout     = 30 * time.Second
	defaultRetryInterval    = 200 * time.Millisecond
	defaultProgressInterval = 250 * time.Millisecond
	defaultWaitSleep        = 200 * time.Millisecond
)

var ErrWorkerStopped = errors.New("worker stopped")

type WorkerConfig struct {
	WorkerID         string          // Unique identifier for this worker (defaults to host-pid)
	CoordAddr        string          // Coordinator TCP address, e.g. "10.0.1.10:1234"
	ListenAddr       string          // Local TCP address for this worker's file server, e.g. ":8001" or ":0"
	AdvertiseAddr    string          // Reachable host:port reported to Coordinator (defaults to bound ListenAddr)
	WorkDir          string          // Local directory for storing this worker's intermediate files
	DialTimeout      time.Duration   // TCP dial timeout when contacting Coordinator
	RPCTimeout       time.Duration   // Per-RPC deadline
	HTTPTimeout      time.Duration   // Per-HTTP file fetch timeout
	RetryTimeout     time.Duration   // How long to retry when Coordinator is unreachable (Lab 2.2)
	RetryInterval    time.Duration   // Initial backoff interval for Coordinator retries
	ProgressInterval time.Duration   // Interval for ReportProgress updates (Lab 2.3)
	TaskDelay        time.Duration   // Optional artificial per-task delay to simulate a slow worker (Lab 2.3)
	StopCh           <-chan struct{} // Optional signal channel to stop worker cleanly (or simulate crash in tests)
}

func ihash(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func intermediateFilename(mapID, attempt, reduceID int) string {
	return fmt.Sprintf("mr-map-%d-%d-%d", mapID, attempt, reduceID)
}

type progressTracker struct {
	mu  sync.Mutex
	val float64
}

func (p *progressTracker) Set(v float64) {
	if v < 0 {
		v = 0
	}
	if v > 1 {
		v = 1
	}
	p.mu.Lock()
	if v > p.val {
		p.val = v
	}
	p.mu.Unlock()
}

func (p *progressTracker) Get() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.val
}

// Worker starts a local HTTP server for serving its own intermediate files,
// then runs the RPC task loop against the remote Coordinator.
func Worker(
	cfg WorkerConfig,
	mapf func(string, string) []KeyValue,
	reducef func(string, []string) string,
) error {
	if cfg.CoordAddr == "" {
		cfg.CoordAddr = DefaultCoordAddr
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":0"
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = "."
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = defaultHTTPTimeout
	}
	if cfg.RetryTimeout <= 0 {
		cfg.RetryTimeout = defaultRetryTimeout
	}
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = defaultRetryInterval
	}
	if cfg.ProgressInterval <= 0 {
		cfg.ProgressInterval = defaultProgressInterval
	}

	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return fmt.Errorf("create work dir %s: %w", cfg.WorkDir, err)
	}

	fileSrv, boundAddr, err := startWorkerFileServer(cfg.ListenAddr, cfg.WorkDir)
	if err != nil {
		return fmt.Errorf("start worker file server: %w", err)
	}
	defer fileSrv.Close()

	// If StopCh is closed (e.g. simulated crash in tests), immediately shut down the file server.
	stopWatchDone := make(chan struct{})
	defer close(stopWatchDone)
	if cfg.StopCh != nil {
		go func() {
			select {
			case <-cfg.StopCh:
				_ = fileSrv.Close()
			case <-stopWatchDone:
			}
		}()
	}

	advertiseAddr := cfg.AdvertiseAddr
	if advertiseAddr == "" {
		advertiseAddr = boundAddr
	}
	workerID := cfg.WorkerID
	if workerID == "" {
		host, _ := os.Hostname()
		workerID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	cfg.WorkerID = workerID

	workerStart := time.Now()
	log.Printf("[worker %s] started (coord=%s, fileServer=%s, workdir=%s, delay=%v)",
		workerID, cfg.CoordAddr, advertiseAddr, cfg.WorkDir, cfg.TaskDelay)

	reqArgs := RequestTaskArgs{
		WorkerID:   workerID,
		WorkerAddr: advertiseAddr,
	}

	for {
		if isStopped(cfg.StopCh) {
			return ErrWorkerStopped
		}

		task := RequestTaskReply{}
		if err := callRPCWithRetry(cfg, "Coordinator.RequestTask", &reqArgs, &task); err != nil {
			if errors.Is(err, ErrWorkerStopped) {
				return err
			}
			log.Printf("[worker %s] RequestTask failed after retries: %v", workerID, err)
			return err
		}

		switch task.Action {
		case ActionAssign:
			switch task.TaskType {
			case TaskTypeMap:
				taskStart := time.Now()
				log.Printf("[worker %s] START map #%d (%s) attempt=%d", workerID, task.TaskID, filepath.Base(task.Filename), task.Attempts)
				tracker := &progressTracker{}
				stopProgress := startProgressReporter(cfg, workerID, task, tracker)
				err := runMapTask(cfg, task, mapf, tracker)
				stopProgress()
				if err != nil {
					if errors.Is(err, ErrWorkerStopped) {
						return err
					}
					log.Printf("[worker %s] map #%d (attempt %d) failed: %v", workerID, task.TaskID, task.Attempts, err)
					removeLocalMapAttemptFiles(cfg.WorkDir, task.TaskID, task.Attempts, task.NReduce)
					if !sleepOrStop(cfg.StopCh, defaultWaitSleep) {
						return ErrWorkerStopped
					}
					continue
				}

				report := ReportTaskArgs{
					WorkerID:   workerID,
					WorkerAddr: advertiseAddr,
					TaskType:   TaskTypeMap,
					TaskID:     task.TaskID,
					Attempts:   task.Attempts,
				}
				reply := ReportTaskReply{}
				if err := callRPCWithRetry(cfg, "Coordinator.ReportTask", &report, &reply); err != nil {
					if errors.Is(err, ErrWorkerStopped) {
						return err
					}
					log.Printf("[worker %s] ReportTask(map #%d) failed after retries: %v", workerID, task.TaskID, err)
					return err
				}
				if !reply.Accepted {
					log.Printf("[worker %s] map #%d attempt=%d rejected (stale), cleaning local temp files (dur=%v)",
						workerID, task.TaskID, task.Attempts, time.Since(taskStart).Round(time.Millisecond))
					removeLocalMapAttemptFiles(cfg.WorkDir, task.TaskID, task.Attempts, task.NReduce)
				} else {
					log.Printf("[worker %s] DONE map #%d attempt=%d (dur=%v)",
						workerID, task.TaskID, task.Attempts, time.Since(taskStart).Round(time.Millisecond))
				}

			case TaskTypeReduce:
				taskStart := time.Now()
				log.Printf("[worker %s] START reduce #%d attempt=%d", workerID, task.TaskID, task.Attempts)
				tracker := &progressTracker{}
				stopProgress := startProgressReporter(cfg, workerID, task, tracker)
				output, err := runReduceTask(cfg, workerID, task, reducef, tracker)
				stopProgress()
				if err != nil {
					if errors.Is(err, ErrWorkerStopped) {
						return err
					}
					log.Printf("[worker %s] reduce #%d (attempt %d) failed: %v", workerID, task.TaskID, task.Attempts, err)
					if !sleepOrStop(cfg.StopCh, defaultWaitSleep) {
						return ErrWorkerStopped
					}
					continue
				}

				report := ReportTaskArgs{
					WorkerID:   workerID,
					WorkerAddr: advertiseAddr,
					TaskType:   TaskTypeReduce,
					TaskID:     task.TaskID,
					Attempts:   task.Attempts,
					Output:     output,
				}
				reply := ReportTaskReply{}
				if err := callRPCWithRetry(cfg, "Coordinator.ReportTask", &report, &reply); err != nil {
					if errors.Is(err, ErrWorkerStopped) {
						return err
					}
					log.Printf("[worker %s] ReportTask(reduce #%d) failed after retries: %v", workerID, task.TaskID, err)
					return err
				}
				log.Printf("[worker %s] DONE reduce #%d attempt=%d accepted=%v (dur=%v)",
					workerID, task.TaskID, task.Attempts, reply.Accepted, time.Since(taskStart).Round(time.Millisecond))

			default:
				return fmt.Errorf("unknown task type %q", task.TaskType)
			}

		case ActionWait:
			if !sleepOrStop(cfg.StopCh, defaultWaitSleep) {
				return ErrWorkerStopped
			}

		case ActionExit:
			log.Printf("[worker %s] received exit, shutting down (total runtime=%v)",
				workerID, time.Since(workerStart).Round(time.Millisecond))
			return nil

		default:
			return fmt.Errorf("unknown task action %q", task.Action)
		}
	}
}

func startProgressReporter(
	cfg WorkerConfig,
	workerID string,
	task RequestTaskReply,
	tracker *progressTracker,
) func() {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(cfg.ProgressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-cfg.StopCh:
				return
			case <-ticker.C:
				args := ReportProgressArgs{
					WorkerID: workerID,
					TaskType: task.TaskType,
					TaskID:   task.TaskID,
					Attempts: task.Attempts,
					Progress: tracker.Get(),
				}
				reply := ReportProgressReply{}
				_ = callRPC(cfg.CoordAddr, cfg.DialTimeout, cfg.RPCTimeout, "Coordinator.ReportProgress", &args, &reply)
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
	}
}

func runMapTask(
	cfg WorkerConfig,
	task RequestTaskReply,
	mapf func(string, string) []KeyValue,
	tracker *progressTracker,
) error {
	if task.NReduce <= 0 {
		return fmt.Errorf("invalid reduce count %d", task.NReduce)
	}

	content, err := fetchCoordinatorInputWithRetry(cfg, task.TaskID)
	if err != nil {
		return err
	}
	tracker.Set(0.2)

	if cfg.TaskDelay > 0 {
		log.Printf("[worker %s] simulating slow map #%d (delay=%v)", cfg.WorkerID, task.TaskID, cfg.TaskDelay)
		if !sleepOrStop(cfg.StopCh, cfg.TaskDelay) {
			return ErrWorkerStopped
		}
	}

	if isStopped(cfg.StopCh) {
		return ErrWorkerStopped
	}
	kvs := mapf(task.Filename, string(content))
	tracker.Set(0.45)

	buckets := make([][]KeyValue, task.NReduce)
	for i, kv := range kvs {
		bucket := ihash(kv.Key) % task.NReduce
		buckets[bucket] = append(buckets[bucket], kv)
		if len(kvs) > 0 && (i+1)%256 == 0 {
			tracker.Set(0.45 + 0.25*float64(i+1)/float64(len(kvs)))
		}
	}
	tracker.Set(0.7)

	for reduceID, pairs := range buckets {
		if isStopped(cfg.StopCh) {
			return ErrWorkerStopped
		}
		name := intermediateFilename(task.TaskID, task.Attempts, reduceID)
		if err := writeFileAtomic(cfg.WorkDir, name, func(w io.Writer) error {
			enc := json.NewEncoder(w)
			for _, kv := range pairs {
				if err := enc.Encode(&kv); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		tracker.Set(0.7 + 0.3*float64(reduceID+1)/float64(task.NReduce))
	}
	return nil
}

func runReduceTask(
	cfg WorkerConfig,
	workerID string,
	task RequestTaskReply,
	reducef func(string, []string) string,
	tracker *progressTracker,
) ([]byte, error) {
	if len(task.MapLocations) != task.NMap {
		return nil, fmt.Errorf("expected %d map locations, got %d", task.NMap, len(task.MapLocations))
	}

	client := &http.Client{Timeout: cfg.HTTPTimeout}
	var pairs []KeyValue

	for i, loc := range task.MapLocations {
		if isStopped(cfg.StopCh) {
			return nil, ErrWorkerStopped
		}
		fetched, err := fetchIntermediateFromWorker(client, cfg.StopCh, loc, task.TaskID)
		if err != nil {
			if errors.Is(err, ErrWorkerStopped) {
				return nil, err
			}
			// Notify coordinator that this Map worker's intermediate output is unreachable
			// so only lost Map tasks are re-executed (Lab 2.1).
			failArgs := ReportFetchFailedArgs{
				WorkerID:      workerID,
				ReduceID:      task.TaskID,
				ReduceAttempt: task.Attempts,
				MapID:         loc.MapID,
				FailedAddr:    loc.WorkerAddr,
				Attempt:       loc.Attempt,
			}
			failReply := ReportFetchFailedReply{}
			_ = callRPCWithRetry(cfg, "Coordinator.ReportFetchFailed", &failArgs, &failReply)
			return nil, fmt.Errorf("fetch map %d from %s: %w", loc.MapID, loc.WorkerAddr, err)
		}
		pairs = append(pairs, fetched...)
		tracker.Set(0.4 * float64(i+1) / float64(len(task.MapLocations)))
	}

	if cfg.TaskDelay > 0 {
		log.Printf("[worker %s] simulating slow reduce #%d (delay=%v)", workerID, task.TaskID, cfg.TaskDelay)
		if !sleepOrStop(cfg.StopCh, cfg.TaskDelay) {
			return nil, ErrWorkerStopped
		}
	}

	sort.Slice(pairs, func(i, j int) bool { return pairs[i].Key < pairs[j].Key })
	tracker.Set(0.5)

	var buf bytes.Buffer
	for i := 0; i < len(pairs); {
		if isStopped(cfg.StopCh) {
			return nil, ErrWorkerStopped
		}
		j := i + 1
		for j < len(pairs) && pairs[j].Key == pairs[i].Key {
			j++
		}
		values := make([]string, 0, j-i)
		for _, kv := range pairs[i:j] {
			values = append(values, kv.Value)
		}
		result := reducef(pairs[i].Key, values)
		if _, err := fmt.Fprintf(&buf, "%v %v\n", pairs[i].Key, result); err != nil {
			return nil, err
		}
		i = j
		if len(pairs) > 0 {
			tracker.Set(0.5 + 0.5*float64(i)/float64(len(pairs)))
		}
	}
	tracker.Set(1.0)
	return buf.Bytes(), nil
}

func fetchCoordinatorInputWithRetry(cfg WorkerConfig, mapID int) ([]byte, error) {
	url := fmt.Sprintf("http://%s/inputs/%d", cfg.CoordAddr, mapID)
	client := &http.Client{Timeout: cfg.HTTPTimeout}
	deadline := time.Now().Add(cfg.RetryTimeout)
	backoff := cfg.RetryInterval

	for {
		if isStopped(cfg.StopCh) {
			return nil, ErrWorkerStopped
		}
		data, retryable, err := httpGetBytes(client, cfg.StopCh, url)
		if err == nil {
			return data, nil
		}
		if !retryable || time.Now().After(deadline) {
			return nil, fmt.Errorf("fetch input %d from coordinator %s: %w", mapID, cfg.CoordAddr, err)
		}
		if !sleepOrStop(cfg.StopCh, backoff) {
			return nil, ErrWorkerStopped
		}
		if backoff < time.Second {
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}
	}
}

func fetchIntermediateFromWorker(
	client *http.Client,
	stopCh <-chan struct{},
	loc MapLocation,
	reduceID int,
) ([]KeyValue, error) {
	if loc.WorkerAddr == "" {
		return nil, errors.New("empty map worker address")
	}
	url := fmt.Sprintf("http://%s/intermediate/%d/%d/%d", loc.WorkerAddr, loc.MapID, loc.Attempt, reduceID)
	data, _, err := httpGetBytes(client, stopCh, url)
	if err != nil {
		return nil, err
	}

	var kvs []KeyValue
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var kv KeyValue
		err := dec.Decode(&kv)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode intermediate JSON: %w", err)
		}
		kvs = append(kvs, kv)
	}
	return kvs, nil
}

func httpGetBytes(client *http.Client, stopCh <-chan struct{}, url string) ([]byte, bool, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if stopCh != nil {
		go func() {
			select {
			case <-stopCh:
				cancel()
			case <-ctx.Done():
			}
		}()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		if isStopped(stopCh) {
			return nil, false, ErrWorkerStopped
		}
		return nil, true, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		retryable := resp.StatusCode >= 500
		return nil, retryable, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		if isStopped(stopCh) {
			return nil, false, ErrWorkerStopped
		}
		return nil, true, err
	}
	return data, false, nil
}

func removeLocalMapAttemptFiles(workDir string, mapID, attempt, nReduce int) {
	for reduceID := 0; reduceID < nReduce; reduceID++ {
		_ = os.Remove(filepath.Join(workDir, intermediateFilename(mapID, attempt, reduceID)))
	}
}

func startWorkerFileServer(listenAddr, workDir string) (*http.Server, string, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("/intermediate/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/intermediate/"), "/")
		if len(parts) != 3 {
			http.Error(w, "invalid intermediate path", http.StatusBadRequest)
			return
		}
		mapID, err1 := strconv.Atoi(parts[0])
		attempt, err2 := strconv.Atoi(parts[1])
		reduceID, err3 := strconv.Atoi(parts[2])
		if err1 != nil || err2 != nil || err3 != nil || mapID < 0 || attempt <= 0 || reduceID < 0 {
			http.Error(w, "invalid intermediate identifiers", http.StatusBadRequest)
			return
		}

		fullPath := filepath.Join(workDir, intermediateFilename(mapID, attempt, reduceID))
		if _, err := os.Stat(fullPath); err != nil {
			http.Error(w, "intermediate file not found", http.StatusNotFound)
			return
		}
		http.ServeFile(w, r, fullPath)
	})

	l, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, "", err
	}
	srv := &http.Server{Handler: mux}
	go func() {
		_ = srv.Serve(l)
	}()
	return srv, l.Addr().String(), nil
}

// callRPCWithRetry retries transport errors while the Coordinator may be restarting (Lab 2.2),
// without mistaking Coordinator unavailability for job completion.
func callRPCWithRetry(
	cfg WorkerConfig,
	rpcname string,
	args interface{},
	reply interface{},
) error {
	deadline := time.Now().Add(cfg.RetryTimeout)
	backoff := cfg.RetryInterval
	loggedDisconnect := false

	for {
		if isStopped(cfg.StopCh) {
			return ErrWorkerStopped
		}
		err := callRPC(cfg.CoordAddr, cfg.DialTimeout, cfg.RPCTimeout, rpcname, args, reply)
		if err == nil {
			if loggedDisconnect {
				log.Printf("[worker %s] reconnected to coordinator %s (%s succeeded)", cfg.WorkerID, cfg.CoordAddr, rpcname)
			}
			return nil
		}
		// Application-level errors returned by a reachable Coordinator should not be retried.
		if _, isServerErr := err.(rpc.ServerError); isServerErr {
			return err
		}
		if !loggedDisconnect {
			log.Printf("[worker %s] coordinator %s unreachable on %s, retrying for up to %v (%v)",
				cfg.WorkerID, cfg.CoordAddr, rpcname, cfg.RetryTimeout, err)
			loggedDisconnect = true
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("coordinator %s unreachable after %v: %w", cfg.CoordAddr, cfg.RetryTimeout, err)
		}
		if !sleepOrStop(cfg.StopCh, backoff) {
			return ErrWorkerStopped
		}
		if backoff < time.Second {
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}
	}
}

// callRPC dials the Coordinator over TCP with explicit dial and call deadlines.
func callRPC(
	coordAddr string,
	dialTimeout time.Duration,
	rpcTimeout time.Duration,
	rpcname string,
	args interface{},
	reply interface{},
) error {
	conn, err := net.DialTimeout("tcp", coordAddr, dialTimeout)
	if err != nil {
		return err
	}
	if rpcTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(rpcTimeout))
	}

	if _, err := io.WriteString(conn, "CONNECT "+rpc.DefaultRPCPath+" HTTP/1.0\n\n"); err != nil {
		conn.Close()
		return err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "CONNECT"})
	if err != nil {
		conn.Close()
		return err
	}
	if resp.Status != "200 Connected to Go RPC" {
		conn.Close()
		return fmt.Errorf("unexpected HTTP RPC response: %s", resp.Status)
	}

	client := rpc.NewClient(conn)
	defer client.Close()
	return client.Call(rpcname, args, reply)
}

func isStopped(stopCh <-chan struct{}) bool {
	if stopCh == nil {
		return false
	}
	select {
	case <-stopCh:
		return true
	default:
		return false
	}
}

func sleepOrStop(stopCh <-chan struct{}, d time.Duration) bool {
	if stopCh == nil {
		time.Sleep(d)
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-stopCh:
		return false
	case <-t.C:
		return true
	}
}
