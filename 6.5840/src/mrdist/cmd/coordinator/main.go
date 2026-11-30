package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"6.5840/mrdist"
)

func main() {
	listenAddr := flag.String("listen", ":1234", "TCP address to listen on (e.g. 0.0.0.0:1234)")
	nReduce := flag.Int("nreduce", 10, "number of reduce tasks")
	outputDir := flag.String("out", ".", "directory to store final mr-out-X files")
	stateFile := flag.String("state", "", "optional coordinator state snapshot file path")
	taskTimeout := flag.Duration("timeout", 10*time.Second, "task reassignment timeout")
	disableSpec := flag.Bool("no-speculative", false, "disable LATE speculative execution")
	flag.Parse()

	files := flag.Args()
	if len(files) < 1 {
		fmt.Fprintf(os.Stderr, "Usage: coordinator [flags] inputfiles...\n")
		flag.PrintDefaults()
		os.Exit(1)
	}

	coord, err := mrdist.MakeCoordinator(files, mrdist.CoordinatorConfig{
		ListenAddr:         *listenAddr,
		NReduce:            *nReduce,
		OutputDir:          *outputDir,
		StateFile:          *stateFile,
		TaskTimeout:        *taskTimeout,
		DisableSpeculative: *disableSpec,
	})
	if err != nil {
		log.Fatalf("start coordinator: %v", err)
	}
	defer coord.Close()

	log.Printf("[coordinator] listening on %s (maps=%d, nReduce=%d, timeout=%v, speculative=%v, out=%s, state=%q)",
		coord.Addr(), len(files), *nReduce, *taskTimeout, !*disableSpec, *outputDir, *stateFile)
	for !coord.Done() {
		time.Sleep(100 * time.Millisecond)
	}

	stats := coord.Stats()
	log.Printf("[coordinator] ALL TASKS DONE | jobElapsed=%v | wallElapsed=%v | maps=%d (attempts=%d, speculative=%d) | reduces=%d (attempts=%d, speculative=%d)",
		stats.JobElapsed.Round(time.Millisecond),
		stats.WallElapsed.Round(time.Millisecond),
		stats.MapTasks, stats.MapAttempts, stats.MapSpeculative,
		stats.ReduceTasks, stats.ReduceAttempts, stats.ReduceSpeculative)

	// Keep the RPC endpoint alive briefly so idle/polling workers receive TaskTypeExit cleanly.
	time.Sleep(time.Second)
}
