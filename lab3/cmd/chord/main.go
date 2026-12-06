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
	rootCmd, _ := cli.NewRootCommand(
		"chord",
		"Chord distributed file storage client (Phase 1 + Phase 2)",
		run,
	)

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(_ *cobra.Command, cfg *cli.Config) error {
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
		return routing.NewFingerRouter(view, client)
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
