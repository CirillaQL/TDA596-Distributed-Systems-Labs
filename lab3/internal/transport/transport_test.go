package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"
)

type echoReq struct {
	Text string
	ID   *big.Int
}

type echoResp struct {
	Reply string
	ID    *big.Int
}

func TestTCPTransport_RoundTripAndMetrics(t *testing.T) {
	srv := NewTCPTransport(Options{})
	srv.Register("Echo", TypedHandler(func(_ context.Context, req echoReq) (echoResp, error) {
		return echoResp{Reply: "echo:" + req.Text, ID: req.ID}, nil
	}))
	srv.Register("Fail", TypedHandler(func(_ context.Context, _ struct{}) (struct{}, error) {
		return struct{}{}, errors.New("boom")
	}))
	srv.Register("Panic", func(_ context.Context, _ json.RawMessage) (any, error) {
		panic("unexpected crash")
	})

	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Close()

	cli := NewTCPTransport(Options{})
	bigID, _ := new(big.Int).SetString("fedcba9876543210fedcba9876543210fedcba98", 16)

	var resp echoResp
	err := cli.Call(context.Background(), srv.ListenAddr(), "Echo", echoReq{Text: "hello", ID: bigID}, &resp)
	if err != nil {
		t.Fatalf("Call Echo failed: %v", err)
	}
	if resp.Reply != "echo:hello" || resp.ID.Cmp(bigID) != 0 {
		t.Fatalf("unexpected reply: %+v", resp)
	}

	if err := cli.Call(context.Background(), srv.ListenAddr(), "Fail", nil, nil); err == nil || err.Error() != "boom" {
		t.Fatalf("expected boom error, got %v", err)
	}

	if err := cli.Call(context.Background(), srv.ListenAddr(), "Unknown", nil, nil); err == nil {
		t.Fatalf("expected unknown method error")
	}

	if err := cli.Call(context.Background(), srv.ListenAddr(), "Panic", nil, nil); err == nil {
		t.Fatalf("expected panic recovery error")
	}

	cliStats := cli.Stats()
	if cliStats.SentCalls != 4 || cliStats.FailedCalls != 3 || cliStats.BytesSent <= 0 || cliStats.BytesReceived <= 0 {
		t.Fatalf("unexpected client stats: %+v", cliStats)
	}
	if srv.Stats().ReceivedCalls != 4 {
		t.Fatalf("unexpected server ReceivedCalls: %d", srv.Stats().ReceivedCalls)
	}
}

func TestTCPTransport_TimeoutCancelAndSimulatedRTT(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer ln.Close()

	// Hanging peer accepts connections but never sends a reply.
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err == nil {
			defer conn.Close()
			time.Sleep(500 * time.Millisecond)
		}
	}()

	cli := NewTCPTransport(Options{
		DialTimeout: 200 * time.Millisecond,
		CallTimeout: 100 * time.Millisecond,
	})
	start := time.Now()
	if err := cli.Call(context.Background(), ln.Addr().String(), "Slow", nil, nil); err == nil {
		t.Fatalf("expected timeout error from hanging peer")
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
	_ = ln.Close()
	<-done

	// Verify SimulatedRTT respects context cancellation.
	delayedCli := NewTCPTransport(Options{SimulatedRTT: 2 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start = time.Now()
	if err := delayedCli.Call(ctx, "127.0.0.1:1", "Ping", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("context cancel during SimulatedRTT took too long: %v", elapsed)
	}
}

func TestTCPTransport_ConcurrentCallsRaceFree(t *testing.T) {
	srv := NewTCPTransport(Options{})
	srv.Register("Add", TypedHandler(func(_ context.Context, req int) (int, error) {
		return req + 1, nil
	}))
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Close()

	cli := NewTCPTransport(Options{})
	const workers = 16
	const callsPerWorker = 20

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		base := w * 100
		go func() {
			defer wg.Done()
			for i := 0; i < callsPerWorker; i++ {
				var out int
				if err := cli.Call(context.Background(), srv.ListenAddr(), "Add", base+i, &out); err != nil {
					t.Errorf("Call failed: %v", err)
					return
				}
				if out != base+i+1 {
					t.Errorf("got %d, want %d", out, base+i+1)
					return
				}
			}
		}()
	}
	wg.Wait()

	if got := srv.Stats().ReceivedCalls; got != workers*callsPerWorker {
		t.Fatalf("ReceivedCalls = %d, want %d", got, workers*callsPerWorker)
	}
}

func TestTCPTransport_DeadPeerFailsFast(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	cli := NewTCPTransport(Options{DialTimeout: 300 * time.Millisecond})
	err = cli.Call(context.Background(), deadAddr, "Ping", nil, nil)
	if err == nil {
		t.Fatalf("expected connection refused error for dead peer %s", deadAddr)
	}
	_ = fmt.Sprintf("%v", err)
}
