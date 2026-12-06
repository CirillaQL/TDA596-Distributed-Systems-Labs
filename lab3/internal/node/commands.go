package node

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
)

// FormatState formats local node info, stored files, successor list, and routing table.
func (n *Node) FormatState() string {
	self := n.Self()
	pred := n.Predecessor()
	succs := n.Successors()
	files := n.store.List()

	var sb strings.Builder
	ip, port := self.HostPort()
	fmt.Fprintf(&sb, "Self: ID=%s IP=%s Port=%s\n", ring.FormatID(self.ID), ip, port)
	if pred == nil {
		fmt.Fprintf(&sb, "Predecessor: <nil>\n")
	} else {
		pip, pport := pred.HostPort()
		fmt.Fprintf(&sb, "Predecessor: ID=%s IP=%s Port=%s\n", ring.FormatID(pred.ID), pip, pport)
	}

	fmt.Fprintf(&sb, "Stored Files (%d):\n", len(files))
	for _, f := range files {
		role := "primary"
		if pred != nil && !pred.Equal(self) && !ring.Between(f.Key, pred.ID, self.ID, true) {
			role = "replica"
		}
		fmt.Fprintf(&sb, "  %s (Key=%s, v%d, %s)\n", f.Name, ring.FormatID(f.Key), f.Version, role)
	}

	fmt.Fprintf(&sb, "Successors (%d):\n", len(succs))
	for i, s := range succs {
		sip, sport := s.HostPort()
		fmt.Fprintf(&sb, "  Successor[%d]: ID=%s IP=%s Port=%s\n", i, ring.FormatID(s.ID), sip, sport)
	}

	fmt.Fprintf(&sb, "Routing Table:\n")
	sb.WriteString(n.router.FormatRoutingState())
	return sb.String()
}

// RunCommandLoop processes Lookup, StoreFile, and PrintState commands from in to out.
func (n *Node) RunCommandLoop(ctx context.Context, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		n.HandleCommand(ctx, line, out)
	}
	return scanner.Err()
}

func (n *Node) HandleCommand(ctx context.Context, line string, out io.Writer) {
	parts := strings.SplitN(strings.TrimSpace(line), " ", 2)
	cmd := strings.ToLower(parts[0])
	arg := ""
	if len(parts) == 2 {
		arg = strings.TrimSpace(parts[1])
		arg = strings.Trim(arg, "\"'")
	}

	switch cmd {
	case "lookup":
		if arg == "" {
			fmt.Fprintln(out, "Usage: Lookup <filename>")
			return
		}
		res, entry, err := n.LookupFile(ctx, arg)
		if err != nil {
			if !res.Owner.IsZero() {
				ip, port := res.Owner.HostPort()
				fmt.Fprintf(out, "Owner: ID=%s IP=%s Port=%s\nError: %v\n", ring.FormatID(res.Owner.ID), ip, port, err)
				return
			}
			fmt.Fprintf(out, "Error: %v\n", err)
			return
		}
		ip, port := res.Owner.HostPort()
		fmt.Fprintf(out, "ID=%s IP=%s Port=%s\n%s\n", ring.FormatID(res.Owner.ID), ip, port, entry.Content)

	case "storefile":
		if arg == "" {
			fmt.Fprintln(out, "Usage: StoreFile <filepath>")
			return
		}
		owner, entry, err := n.StoreLocalFile(ctx, arg)
		if err != nil {
			fmt.Fprintf(out, "Error: %v\n", err)
			return
		}
		ip, port := owner.HostPort()
		fmt.Fprintf(out, "Stored %s on ID=%s IP=%s Port=%s\n", entry.Name, ring.FormatID(owner.ID), ip, port)

	case "printstate":
		fmt.Fprint(out, n.FormatState())

	default:
		fmt.Fprintf(out, "Unknown command: %s (supported: Lookup, StoreFile, PrintState)\n", parts[0])
	}
}
