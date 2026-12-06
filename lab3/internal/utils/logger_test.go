package utils

import (
	"bytes"
	"os"
	"strings"
	"sync"
	"testing"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestGlobalLogger_LevelsAndConcurrency(t *testing.T) {
	defer func() {
		SetLogOutput(os.Stderr)
		_ = InitLogger("info")
	}()

	buf := &syncBuffer{}
	SetLogOutput(buf)

	if err := InitLogger("invalid-level"); err == nil {
		t.Fatalf("expected error for invalid log level")
	}
	if err := InitLogger("warn"); err != nil {
		t.Fatalf("InitLogger(warn) failed: %v", err)
	}

	Infof("ignored info message")
	Warnf("visible warn message")

	out := buf.String()
	if strings.Contains(out, "ignored info message") {
		t.Fatalf("info log should be filtered at warn level: %s", out)
	}
	if !strings.Contains(out, "visible warn message") {
		t.Fatalf("warn log missing from output: %s", out)
	}

	if err := InitLogger("debug"); err != nil {
		t.Fatalf("InitLogger(debug) failed: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		id := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			WithField("worker", id).Debugf("msg-%d", id)
		}()
	}
	wg.Wait()

	if !strings.Contains(buf.String(), "msg-7") {
		t.Fatalf("expected concurrent debug logs in output")
	}
}
