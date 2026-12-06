package cli

import (
	"crypto/sha1"
	"math/big"
	"testing"

	"github.com/spf13/cobra"
)

func executeWithArgs(t *testing.T, args ...string) (*Config, error) {
	t.Helper()
	var captured *Config
	cmd, _ := NewRootCommand("chord", "Chord client", func(_ *cobra.Command, cfg *Config) error {
		captured = cfg
		return nil
	})
	cmd.SetArgs(args)
	err := cmd.Execute()
	return captured, err
}

func TestNewRootCommand_ValidCreateRing(t *testing.T) {
	cfg, err := executeWithArgs(
		t,
		"-a", "128.8.126.63",
		"-p", "4170",
		"--ts", "1000",
		"--tff", "300",
		"--tcp", "1000",
		"-r", "4",
	)
	if err != nil {
		t.Fatalf("expected valid create command, got error: %v", err)
	}
	if cfg.IsJoin() {
		t.Fatalf("expected IsJoin=false for create command")
	}
	if got := cfg.AdvertiseAddr(); got != "128.8.126.63:4170" {
		t.Fatalf("unexpected AdvertiseAddr: got %q, want %q", got, "128.8.126.63:4170")
	}

	gotID, err := cfg.ResolveID()
	if err != nil {
		t.Fatalf("unexpected ResolveID error: %v", err)
	}
	sum := sha1.Sum([]byte("128.8.126.63:4170"))
	wantID := new(big.Int).SetBytes(sum[:])
	if gotID.Cmp(wantID) != 0 {
		t.Fatalf("unexpected SHA-1 ID: got %x, want %x", gotID, wantID)
	}
}

func TestNewRootCommand_ValidJoinRingWithIDOverride(t *testing.T) {
	override := "0123456789abcdef0123456789abcdef01234567"
	cfg, err := executeWithArgs(
		t,
		"-a", "128.8.126.63",
		"-p", "4171",
		"--ja", "128.8.126.63",
		"--jp", "4170",
		"--ts", "1000",
		"--tff", "300",
		"--tcp", "1000",
		"-r", "4",
		"-i", override,
	)
	if err != nil {
		t.Fatalf("expected valid join command, got error: %v", err)
	}
	if !cfg.IsJoin() {
		t.Fatalf("expected IsJoin=true")
	}
	if got := cfg.JoinAddr(); got != "128.8.126.63:4170" {
		t.Fatalf("unexpected JoinAddr: got %q", got)
	}

	gotID, err := cfg.ResolveID()
	if err != nil {
		t.Fatalf("unexpected ResolveID error: %v", err)
	}
	wantID, _ := new(big.Int).SetString(override, 16)
	if gotID.Cmp(wantID) != 0 {
		t.Fatalf("unexpected override ID: got %x, want %x", gotID, wantID)
	}
}

func TestNewRootCommand_ValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "missing required -a",
			args: []string{"-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "invalid IP for -a",
			args: []string{"-a", "not-an-ip", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "port out of range",
			args: []string{"-a", "127.0.0.1", "-p", "70000", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--ja without --jp",
			args: []string{"-a", "127.0.0.1", "-p", "4171", "--ja", "127.0.0.1", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--jp without --ja",
			args: []string{"-a", "127.0.0.1", "-p", "4171", "--jp", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--ja empty with --jp",
			args: []string{"-a", "127.0.0.1", "-p", "4171", "--ja", "", "--jp", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--ts below range",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "0", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--ts above range",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "60001", "--tff", "300", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--tff above range",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "60001", "--tcp", "1000", "-r", "4"},
		},
		{
			name: "--tcp below range",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "0", "-r", "4"},
		},
		{
			name: "-r below range",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "0"},
		},
		{
			name: "-r above range",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "33"},
		},
		{
			name: "invalid non-hex -i",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4", "-i", "zzzz"},
		},
		{
			name: "too long -i (>160 bits)",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4", "-i", "0123456789abcdef0123456789abcdef012345678"},
		},
		{
			name: "unexpected positional arg",
			args: []string{"-a", "127.0.0.1", "-p", "4170", "--ts", "1000", "--tff", "300", "--tcp", "1000", "-r", "4", "extra"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := executeWithArgs(t, tc.args...); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
