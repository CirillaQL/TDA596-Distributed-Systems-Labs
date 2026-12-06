package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	DefaultDialTimeout    = 1 * time.Second
	DefaultCallTimeout    = 3 * time.Second
	DefaultHandlerTimeout = 3 * time.Second
	maxMessageBytes       = 64 << 20
)

var ErrTransportClosed = errors.New("transport: closed")

// Client defines the synchronous RPC invocation interface.
type Client interface {
	Call(ctx context.Context, address, method string, req, reply any) error
}

// HandlerFunc processes a single decoded RPC method payload.
type HandlerFunc func(ctx context.Context, payload json.RawMessage) (any, error)

// TypedHandler adapts a strongly typed RPC handler into a HandlerFunc.
func TypedHandler[Req, Resp any](fn func(ctx context.Context, req Req) (Resp, error)) HandlerFunc {
	return func(ctx context.Context, payload json.RawMessage) (any, error) {
		var req Req
		if len(payload) > 0 {
			if err := json.Unmarshal(payload, &req); err != nil {
				return nil, fmt.Errorf("invalid payload: %w", err)
			}
		}
		return fn(ctx, req)
	}
}

type Options struct {
	DialTimeout    time.Duration
	CallTimeout    time.Duration
	HandlerTimeout time.Duration
	SimulatedRTT   time.Duration
}

type Stats struct {
	SentCalls     int64
	FailedCalls   int64
	ReceivedCalls int64
	BytesSent     int64
	BytesReceived int64
}

type rpcRequest struct {
	Method  string          `json:"method"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type rpcResponse struct {
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   string          `json:"error,omitempty"`
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// TCPTransport provides short-lived TCP+JSON RPC client and server capabilities.
type TCPTransport struct {
	opts Options

	mu       sync.RWMutex
	handlers map[string]HandlerFunc
	listener net.Listener
	ctx      context.Context
	cancel   context.CancelFunc
	closed   bool

	wg sync.WaitGroup

	sentCalls     atomic.Int64
	failedCalls   atomic.Int64
	receivedCalls atomic.Int64
	bytesSent     atomic.Int64
	bytesReceived atomic.Int64
	simulatedRTT  atomic.Int64
}

var _ Client = (*TCPTransport)(nil)

func NewTCPTransport(opts Options) *TCPTransport {
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = DefaultDialTimeout
	}
	if opts.CallTimeout <= 0 {
		opts.CallTimeout = DefaultCallTimeout
	}
	if opts.HandlerTimeout <= 0 {
		opts.HandlerTimeout = DefaultHandlerTimeout
	}
	t := &TCPTransport{
		opts:     opts,
		handlers: make(map[string]HandlerFunc),
	}
	t.simulatedRTT.Store(int64(opts.SimulatedRTT))
	return t
}

func (t *TCPTransport) SetSimulatedRTT(d time.Duration) {
	t.simulatedRTT.Store(int64(d))
}

func (t *TCPTransport) Register(method string, handler HandlerFunc) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handlers[method] = handler
}

// Start binds TCP on address (falling back to :port on EADDRNOTAVAIL for cloud NAT) and serves RPCs.
func (t *TCPTransport) Start(address string) error {
	ln, err := listenWithFallback(address)
	if err != nil {
		return err
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = ln.Close()
		return ErrTransportClosed
	}
	if t.listener != nil {
		t.mu.Unlock()
		_ = ln.Close()
		return errors.New("transport: already started")
	}
	t.listener = ln
	t.ctx, t.cancel = context.WithCancel(context.Background())
	t.mu.Unlock()

	t.wg.Add(1)
	go t.acceptLoop(ln)
	return nil
}

func listenWithFallback(address string) (net.Listener, error) {
	ln, err := net.Listen("tcp", address)
	if err == nil {
		return ln, nil
	}
	if errors.Is(err, syscall.EADDRNOTAVAIL) {
		if _, port, splitErr := net.SplitHostPort(address); splitErr == nil {
			return net.Listen("tcp", net.JoinHostPort("", port))
		}
	}
	return nil, err
}

func (t *TCPTransport) ListenAddr() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.listener == nil {
		return ""
	}
	return t.listener.Addr().String()
}

func (t *TCPTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	ln := t.listener
	cancel := t.cancel
	t.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var closeErr error
	if ln != nil {
		closeErr = ln.Close()
	}
	t.wg.Wait()
	return closeErr
}

// Call sends a synchronous JSON-RPC over a short-lived TCP connection with strict timeouts.
func (t *TCPTransport) Call(ctx context.Context, address, method string, req, reply any) error {
	if ctx == nil {
		ctx = context.Background()
	}

	t.sentCalls.Add(1)

	if simRTT := time.Duration(t.simulatedRTT.Load()); simRTT > 0 {
		timer := time.NewTimer(simRTT)
		select {
		case <-ctx.Done():
			timer.Stop()
			t.failedCalls.Add(1)
			return ctx.Err()
		case <-timer.C:
		}
	}

	deadline := time.Now().Add(t.opts.CallTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}

	dialTimeout := t.opts.DialTimeout
	if remaining := time.Until(deadline); remaining < dialTimeout {
		dialTimeout = remaining
	}
	if dialTimeout <= 0 {
		t.failedCalls.Add(1)
		return context.DeadlineExceeded
	}

	dialer := &net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		t.failedCalls.Add(1)
		return err
	}
	defer conn.Close()

	_ = conn.SetDeadline(deadline)
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	var payload json.RawMessage
	if req != nil {
		b, err := json.Marshal(req)
		if err != nil {
			t.failedCalls.Add(1)
			return err
		}
		payload = b
	}

	wireReq, err := json.Marshal(rpcRequest{
		Method:  method,
		Payload: payload,
	})
	if err != nil {
		t.failedCalls.Add(1)
		return err
	}
	wireReq = append(wireReq, '\n')

	if _, err := conn.Write(wireReq); err != nil {
		t.failedCalls.Add(1)
		return err
	}
	t.bytesSent.Add(int64(len(wireReq)))

	cr := &countingReader{r: io.LimitReader(conn, maxMessageBytes)}
	var resp rpcResponse
	if err := json.NewDecoder(cr).Decode(&resp); err != nil {
		t.bytesReceived.Add(cr.n)
		t.failedCalls.Add(1)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	t.bytesReceived.Add(cr.n)

	if resp.Error != "" {
		t.failedCalls.Add(1)
		return errors.New(resp.Error)
	}
	if reply != nil && len(resp.Payload) > 0 {
		if err := json.Unmarshal(resp.Payload, reply); err != nil {
			t.failedCalls.Add(1)
			return err
		}
	}
	return nil
}

func (t *TCPTransport) Stats() Stats {
	return Stats{
		SentCalls:     t.sentCalls.Load(),
		FailedCalls:   t.failedCalls.Load(),
		ReceivedCalls: t.receivedCalls.Load(),
		BytesSent:     t.bytesSent.Load(),
		BytesReceived: t.bytesReceived.Load(),
	}
}

func (t *TCPTransport) ResetStats() {
	t.sentCalls.Store(0)
	t.failedCalls.Store(0)
	t.receivedCalls.Store(0)
	t.bytesSent.Store(0)
	t.bytesReceived.Store(0)
}

func (t *TCPTransport) acceptLoop(ln net.Listener) {
	defer t.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			t.mu.RLock()
			closed := t.closed
			t.mu.RUnlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		t.wg.Add(1)
		go t.handleConn(conn)
	}
}

func (t *TCPTransport) handleConn(conn net.Conn) {
	defer t.wg.Done()
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(t.opts.HandlerTimeout))

	cr := &countingReader{r: io.LimitReader(conn, maxMessageBytes)}
	var req rpcRequest
	if err := json.NewDecoder(cr).Decode(&req); err != nil {
		t.bytesReceived.Add(cr.n)
		t.writeResponse(conn, rpcResponse{Error: fmt.Sprintf("decode request: %v", err)})
		return
	}
	t.bytesReceived.Add(cr.n)
	t.receivedCalls.Add(1)

	t.mu.RLock()
	handler, ok := t.handlers[req.Method]
	baseCtx := t.ctx
	t.mu.RUnlock()

	if !ok {
		t.writeResponse(conn, rpcResponse{Error: fmt.Sprintf("unknown method: %s", req.Method)})
		return
	}

	ctx, cancel := context.WithTimeout(baseCtx, t.opts.HandlerTimeout)
	defer cancel()

	result, err := t.invokeSafe(ctx, handler, req.Payload)
	if err != nil {
		t.writeResponse(conn, rpcResponse{Error: err.Error()})
		return
	}

	var payload json.RawMessage
	if result != nil {
		b, err := json.Marshal(result)
		if err != nil {
			t.writeResponse(conn, rpcResponse{Error: fmt.Sprintf("encode reply: %v", err)})
			return
		}
		payload = b
	}
	t.writeResponse(conn, rpcResponse{Payload: payload})
}

func (t *TCPTransport) invokeSafe(ctx context.Context, handler HandlerFunc, payload json.RawMessage) (res any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return handler(ctx, payload)
}

func (t *TCPTransport) writeResponse(conn net.Conn, resp rpcResponse) {
	wireResp, err := json.Marshal(resp)
	if err != nil {
		return
	}
	wireResp = append(wireResp, '\n')
	if _, err := conn.Write(wireResp); err == nil {
		t.bytesSent.Add(int64(len(wireResp)))
	}
}
