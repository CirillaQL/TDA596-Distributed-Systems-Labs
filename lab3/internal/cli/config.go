package cli

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

const (
	MinPort        = 1
	MaxPort        = 65535
	MinIntervalMs  = 1
	MaxIntervalMs  = 60000
	MinSuccessors  = 1
	MaxSuccessors  = 32
	MaxIDHexLength = 40 // 160-bit SHA-1 identifier in hex
)

// Config holds the parsed and validated Chord client CLI arguments.
type Config struct {
	Address              string // -a: IP address to bind and advertise
	Port                 int    // -p: TCP port to bind and listen on
	JoinAddress          string // --ja: IP address of existing Chord node to join
	JoinPort             int    // --jp: Port of existing Chord node to join
	TimeStabilize        int    // --ts: interval in ms for stabilize [1, 60000]
	TimeFixFingers       int    // --tff: interval in ms for fix_fingers [1, 60000]
	TimeCheckPredecessor int    // --tcp: interval in ms for check_predecessor [1, 60000]
	NumSuccessors        int    // -r: number of successors to maintain [1, 32]
	IDOverride           string // -i: optional hex identifier overriding SHA-1("<ip>:<port>")

	joinAddrSet bool
	joinPortSet bool
}

// AdvertiseAddr returns the "<ip>:<port>" address advertised to peers.
func (c *Config) AdvertiseAddr() string {
	return net.JoinHostPort(c.Address, strconv.Itoa(c.Port))
}

// JoinAddr returns the "<ip>:<port>" of the bootstrap node, or empty string when creating a new ring.
func (c *Config) JoinAddr() string {
	if !c.IsJoin() {
		return ""
	}
	return net.JoinHostPort(c.JoinAddress, strconv.Itoa(c.JoinPort))
}

// IsJoin reports whether the client is configured to join an existing ring.
func (c *Config) IsJoin() bool {
	return c.JoinAddress != "" && c.JoinPort > 0
}

// StabilizeInterval returns the stabilize period as time.Duration.
func (c *Config) StabilizeInterval() time.Duration {
	return time.Duration(c.TimeStabilize) * time.Millisecond
}

// FixFingersInterval returns the fix_fingers period as time.Duration.
func (c *Config) FixFingersInterval() time.Duration {
	return time.Duration(c.TimeFixFingers) * time.Millisecond
}

// CheckPredecessorInterval returns the check_predecessor period as time.Duration.
func (c *Config) CheckPredecessorInterval() time.Duration {
	return time.Duration(c.TimeCheckPredecessor) * time.Millisecond
}

// ResolveID returns the node's 160-bit identifier: either the parsed -i override
// or the SHA-1 hash of "<ip>:<port>".
func (c *Config) ResolveID() (*big.Int, error) {
	if c.IDOverride != "" {
		return parseHexID(c.IDOverride)
	}
	sum := sha1.Sum([]byte(c.AdvertiseAddr()))
	return new(big.Int).SetBytes(sum[:]), nil
}

// Validate checks all CLI arguments against Lab 3 constraints.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Address) == "" {
		return errors.New("required flag -a (IP address) must be specified")
	}
	if net.ParseIP(c.Address) == nil {
		return fmt.Errorf("invalid IP address for -a: %q", c.Address)
	}

	if c.Port < MinPort || c.Port > MaxPort {
		return fmt.Errorf("invalid port for -p: %d (must be in [%d, %d])", c.Port, MinPort, MaxPort)
	}

	hasJA := c.joinAddrSet || c.JoinAddress != ""
	hasJP := c.joinPortSet || c.JoinPort != 0
	if hasJA != hasJP {
		return errors.New("flags --ja and --jp must be specified together")
	}
	if hasJA && hasJP {
		if net.ParseIP(c.JoinAddress) == nil {
			return fmt.Errorf("invalid IP address for --ja: %q", c.JoinAddress)
		}
		if c.JoinPort < MinPort || c.JoinPort > MaxPort {
			return fmt.Errorf("invalid port for --jp: %d (must be in [%d, %d])", c.JoinPort, MinPort, MaxPort)
		}
	}

	if c.TimeStabilize < MinIntervalMs || c.TimeStabilize > MaxIntervalMs {
		return fmt.Errorf("invalid value for --ts: %d (must be in [%d, %d])", c.TimeStabilize, MinIntervalMs, MaxIntervalMs)
	}
	if c.TimeFixFingers < MinIntervalMs || c.TimeFixFingers > MaxIntervalMs {
		return fmt.Errorf("invalid value for --tff: %d (must be in [%d, %d])", c.TimeFixFingers, MinIntervalMs, MaxIntervalMs)
	}
	if c.TimeCheckPredecessor < MinIntervalMs || c.TimeCheckPredecessor > MaxIntervalMs {
		return fmt.Errorf("invalid value for --tcp: %d (must be in [%d, %d])", c.TimeCheckPredecessor, MinIntervalMs, MaxIntervalMs)
	}
	if c.NumSuccessors < MinSuccessors || c.NumSuccessors > MaxSuccessors {
		return fmt.Errorf("invalid value for -r: %d (must be in [%d, %d])", c.NumSuccessors, MinSuccessors, MaxSuccessors)
	}

	if c.IDOverride != "" {
		if _, err := parseHexID(c.IDOverride); err != nil {
			return fmt.Errorf("invalid identifier for -i: %w", err)
		}
	}

	return nil
}

func parseHexID(raw string) (*big.Int, error) {
	cleaned := strings.TrimSpace(raw)
	cleaned = strings.TrimPrefix(cleaned, "0x")
	cleaned = strings.TrimPrefix(cleaned, "0X")
	if cleaned == "" {
		return nil, errors.New("identifier must not be empty")
	}
	if len(cleaned) > MaxIDHexLength {
		return nil, fmt.Errorf("%q exceeds 160-bit (%d hex chars) limit", raw, MaxIDHexLength)
	}
	for _, r := range cleaned {
		isHex := (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')
		if !isHex {
			return nil, fmt.Errorf("%q is not a valid hexadecimal identifier", raw)
		}
	}
	id, ok := new(big.Int).SetString(cleaned, 16)
	if !ok {
		return nil, fmt.Errorf("failed to parse hexadecimal identifier %q", raw)
	}
	return id, nil
}

// NewRootCommand creates a Cobra root command pre-configured with all standard Lab 3 flags and validation.
func NewRootCommand(use, short string, runFn func(cmd *cobra.Command, cfg *Config) error) (*cobra.Command, *Config) {
	cfg := &Config{}

	cmd := &cobra.Command{
		Use:           use,
		Short:         short,
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		PreRunE: func(cmd *cobra.Command, args []string) error {
			cfg.joinAddrSet = cmd.Flags().Changed("ja")
			cfg.joinPortSet = cmd.Flags().Changed("jp")
			return cfg.Validate()
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if runFn == nil {
				return nil
			}
			return runFn(cmd, cfg)
		},
	}

	flags := cmd.Flags()
	flags.StringVarP(&cfg.Address, "address", "a", "", "IP address to bind to and advertise to other nodes (required)")
	flags.IntVarP(&cfg.Port, "port", "p", 0, "TCP port to bind to and listen on [1, 65535] (required)")
	flags.StringVar(&cfg.JoinAddress, "ja", "", "IP address of an existing Chord node to join (requires --jp)")
	flags.IntVar(&cfg.JoinPort, "jp", 0, "Port of an existing Chord node to join [1, 65535] (requires --ja)")
	flags.IntVar(&cfg.TimeStabilize, "ts", 0, "Time in milliseconds between stabilize invocations [1, 60000] (required)")
	flags.IntVar(&cfg.TimeFixFingers, "tff", 0, "Time in milliseconds between fix_fingers invocations [1, 60000] (required)")
	flags.IntVar(&cfg.TimeCheckPredecessor, "tcp", 0, "Time in milliseconds between check_predecessor invocations [1, 60000] (required)")
	flags.IntVarP(&cfg.NumSuccessors, "successors", "r", 0, "Number of successors maintained by the node [1, 32] (required)")
	flags.StringVarP(&cfg.IDOverride, "id", "i", "", "Optional hex identifier overriding SHA-1(\"<ip>:<port>\")")

	_ = cmd.MarkFlagRequired("address")
	_ = cmd.MarkFlagRequired("port")
	_ = cmd.MarkFlagRequired("ts")
	_ = cmd.MarkFlagRequired("tff")
	_ = cmd.MarkFlagRequired("tcp")
	_ = cmd.MarkFlagRequired("successors")
	cmd.MarkFlagsRequiredTogether("ja", "jp")

	return cmd, cfg
}
