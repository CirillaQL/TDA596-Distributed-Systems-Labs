package main

import (
	"fmt"
	"os"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/cli"
	"github.com/spf13/cobra"
)

func main() {
	rootCmd, _ := cli.NewRootCommand(
		"chord-kademlia",
		"Chord ownership with Kademlia routing client (Phase 3)",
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

	mode := "create"
	if cfg.IsJoin() {
		mode = fmt.Sprintf("join (%s)", cfg.JoinAddr())
	}

	fmt.Printf(
		"Chord-Kademlia client initialized: addr=%s id=%040x mode=%s ts=%dms tff=%dms tcp=%dms r=%d\n",
		cfg.AdvertiseAddr(),
		nodeID,
		mode,
		cfg.TimeStabilize,
		cfg.TimeFixFingers,
		cfg.TimeCheckPredecessor,
		cfg.NumSuccessors,
	)
	return nil
}
