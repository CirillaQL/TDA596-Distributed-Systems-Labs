package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/cli"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/node"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/routing"
	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/transport"
	"github.com/spf13/cobra"
)

func main() {
	var (
		kBucket int
		alpha   int
		opt     bool
	)

	rootCmd, _ := cli.NewRootCommand(
		"chord-kademlia",
		"Chord ownership with Kademlia routing client (Phase 3)",
		func(_ *cobra.Command, cfg *cli.Config) error {
			return run(cfg, routing.KademliaOptions{
				K:                     kBucket,
				Alpha:                 alpha,
				OptimizeShortlist:     opt,
				OptimizeSuccessorSkip: opt,
			})
		},
	)

	rootCmd.Flags().IntVarP(&kBucket, "kbucket", "k", 8, "Kademlia k-bucket size")
	rootCmd.Flags().IntVar(&alpha, "alpha", 3, "Kademlia lookup concurrency parameter")
	rootCmd.Flags().BoolVar(&opt, "opt", false, "Enable shortlist ring-proximity and successor-skip optimizations")

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(cfg *cli.Config, kOpts routing.KademliaOptions) error {
	nodeID, err := cfg.ResolveID()
	if err != nil {
		return err
	}

	n, err := node.New(node.Config{
		Address:            cfg.AdvertiseAddr(),
		ID:                 nodeID,
		JoinAddress:        cfg.JoinAddr(),
		NumSuccessors:      cfg.NumSuccessors,
		StabilizeInterval:  cfg.StabilizeInterval(),
		FixFingersInterval: cfg.FixFingersInterval(),
		CheckPredInterval:  cfg.CheckPredecessorInterval(),
	}, func(view routing.RingView, client transport.Client) routing.Router {
		return routing.NewKademliaRouter(view, client, kOpts)
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := n.Start(ctx); err != nil {
		return err
	}
	defer n.Stop()

	done := make(chan error, 1)
	go func() {
		done <- n.RunCommandLoop(ctx, os.Stdin, os.Stdout)
	}()

	select {
	case <-ctx.Done():
		return nil
	case err := <-done:
		return err
	}
}
