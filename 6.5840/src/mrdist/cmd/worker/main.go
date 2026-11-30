package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"plugin"
	"time"

	"6.5840/mrdist"
)

func main() {
	coordAddr := flag.String("coord", mrdist.DefaultCoordAddr, "coordinator TCP address (host:port)")
	listenAddr := flag.String("listen", ":0", "local TCP address for worker file server")
	advertiseAddr := flag.String("advertise", "", "reachable host:port advertised to coordinator")
	workDir := flag.String("workdir", ".", "local directory for intermediate files")
	workerID := flag.String("id", "", "optional worker ID")
	retryTimeout := flag.Duration("retry-timeout", 30*time.Second, "max duration to retry contacting an unreachable coordinator")
	taskDelay := flag.Duration("delay", 0, "optional artificial per-task delay to simulate a slow worker (e.g. 8s)")
	flag.Parse()

	if flag.NArg() != 1 {
		fmt.Fprintf(os.Stderr, "Usage: worker [flags] xxx.so\n")
		flag.PrintDefaults()
		os.Exit(1)
	}

	mapf, reducef := loadPlugin(flag.Arg(0))

	err := mrdist.Worker(mrdist.WorkerConfig{
		WorkerID:      *workerID,
		CoordAddr:     *coordAddr,
		ListenAddr:    *listenAddr,
		AdvertiseAddr: *advertiseAddr,
		WorkDir:       *workDir,
		RetryTimeout:  *retryTimeout,
		TaskDelay:     *taskDelay,
	}, mapf, reducef)
	if err != nil {
		log.Fatalf("worker exited with error: %v", err)
	}
}

func loadPlugin(filename string) (func(string, string) []mrdist.KeyValue, func(string, []string) string) {
	p, err := plugin.Open(filename)
	if err != nil {
		log.Fatalf("cannot load plugin %v: %v", filename, err)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		log.Fatalf("cannot find Map in %v: %v", filename, err)
	}
	mapf := xmapf.(func(string, string) []mrdist.KeyValue)

	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		log.Fatalf("cannot find Reduce in %v: %v", filename, err)
	}
	reducef := xreducef.(func(string, []string) string)

	return mapf, reducef
}
