package proxy_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/albertocavalcante/dap-go/daptest"
	"github.com/albertocavalcante/dap-go/proxy"
	"github.com/albertocavalcante/dap-go/server"
)

func TestTailBuffer(t *testing.T) {
	tb := proxy.NewTailBuffer(8)
	n, err := tb.Write([]byte("hello"))
	if err != nil || n != 5 {
		t.Fatalf("Write = (%d, %v), want (5, nil)", n, err)
	}
	if got := tb.String(); got != "hello" {
		t.Fatalf("String = %q, want %q", got, "hello")
	}

	_, _ = tb.Write([]byte(" world!"))
	if got := tb.String(); got != "o world!" {
		t.Fatalf("String after overflow = %q, want %q", got, "o world!")
	}

	_, _ = tb.Write([]byte("0123456789abcdef"))
	if got := tb.String(); got != "89abcdef" {
		t.Fatalf("String after >max write = %q, want %q", got, "89abcdef")
	}

	// Bytes returns an independent copy.
	snap := tb.Bytes()
	snap[0] = 'X'
	if got := tb.String(); got != "89abcdef" {
		t.Fatalf("mutating Bytes() corrupted buffer: got %q", got)
	}

	// Zero-max buffer discards writes cleanly.
	zero := proxy.NewTailBuffer(0)
	n, err = zero.Write([]byte("ignored"))
	if err != nil || n != 7 || zero.String() != "" {
		t.Fatalf("zero TailBuffer = (%d, %v, %q)", n, err, zero.String())
	}
}

func TestTailBufferConcurrent(t *testing.T) {
	tb := proxy.NewTailBuffer(32)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				_, _ = tb.Write([]byte("chunk-data\n"))
				_ = tb.Bytes()
				_ = tb.String()
			}
		}()
	}
	wg.Wait()
	if len(tb.Bytes()) > 32 {
		t.Fatalf("TailBuffer exceeded max cap: len=%d", len(tb.Bytes()))
	}
}

func TestBridgeForwardOutputUTF8Boundary(t *testing.T) {
	clientSide, proxyClientSide := net.Pipe()
	proxyBackendSide, backendSide := net.Pipe()
	ctx := t.Context()

	backendDone := make(chan error, 1)
	go func() {
		backendDone <- server.ServeConn(ctx, backendSide, echoHandler{})
	}()

	b := proxy.New(proxyClientSide, proxyBackendSide)
	bridgeDone := make(chan error, 1)
	go func() {
		bridgeDone <- b.RunConns(ctx, proxyClientSide, proxyBackendSide)
	}()

	// Construct payload where 4-byte 🚀 and 2-byte é straddle a 5-byte chunk boundary.
	payload := "aaaa🚀ébbbb🚀écccc\n"
	tail := proxy.NewTailBuffer(64)
	fwdDone := make(chan error, 1)
	go func() {
		fwdDone <- b.ForwardOutput(
			strings.NewReader(payload),
			"stderr",
			proxy.WithForwardChunkSize(5),
			proxy.WithForwardObserver(tail),
		)
	}()

	c := daptest.NewClient(clientSide)
	c.Initialize(t)

	var got strings.Builder
	for got.Len() < len(payload) {
		ev := c.ExpectOutput(t)
		if ev.Body.Category != "stderr" {
			t.Fatalf("unexpected category %q", ev.Body.Category)
		}
		got.WriteString(ev.Body.Output)
	}
	if err := <-fwdDone; err != nil {
		t.Fatalf("ForwardOutput = %v", err)
	}

	if got.String() != payload {
		t.Fatalf("forwarded output = %q, want %q", got.String(), payload)
	}
	if strings.ContainsRune(got.String(), '\uFFFD') {
		t.Fatalf("UTF-8 rune corrupted across chunk boundary: %q", got.String())
	}
	if tail.String() != payload {
		t.Fatalf("observer tail = %q, want %q", tail.String(), payload)
	}

	c.Disconnect(t, false)
	_ = clientSide.Close()
	select {
	case err := <-backendDone:
		if err != nil {
			t.Fatalf("backend error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("backend did not exit")
	}
	select {
	case err := <-bridgeDone:
		if err != nil {
			t.Fatalf("bridge error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bridge did not exit")
	}
}

func TestBridgeForwardOutputFallbackAndTrailingBytes(t *testing.T) {
	b := proxy.New(io.Discard, io.Discard)
	// Nil reader is a safe no-op.
	if err := b.ForwardOutput(nil, "stderr"); err != nil {
		t.Fatalf("ForwardOutput(nil) = %v", err)
	}

	// Saturate pre-initialize startup queue so subsequent chunks hit fallback.
	for range 300 {
		if err := b.SendClientOutput("stderr", "fill\n"); err != nil {
			break
		}
	}

	tail := proxy.NewTailBuffer(32)
	var fallback bytes.Buffer
	// Include a truncated 4-byte UTF-8 sequence at EOF to confirm EOF flush.
	input := append([]byte("overflow-tail-"), 0xF0, 0x9F)
	if err := b.ForwardOutput(
		bytes.NewReader(input),
		"stderr",
		proxy.WithForwardChunkSize(4),
		proxy.WithForwardObserver(tail),
		proxy.WithForwardFallback(&fallback),
	); err != nil {
		t.Fatalf("ForwardOutput = %v", err)
	}

	if !bytes.Equal(fallback.Bytes(), input) {
		t.Fatalf("fallback = %x, want %x", fallback.Bytes(), input)
	}
	if !bytes.Equal(tail.Bytes(), input) {
		t.Fatalf("tail = %x, want %x", tail.Bytes(), input)
	}
}

func TestBridgeForwardOutputReturnsReadError(t *testing.T) {
	for _, want := range []error{io.ErrUnexpectedEOF, io.ErrClosedPipe} {
		b := proxy.New(io.Discard, io.Discard)
		tail := proxy.NewTailBuffer(32)
		r := io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(want))
		if err := b.ForwardOutput(r, "stderr", proxy.WithForwardObserver(tail)); !errors.Is(err, want) {
			t.Errorf("ForwardOutput = %v, want %v", err, want)
		}
		if tail.String() != "partial" {
			t.Errorf("forwarded %q before the error, want %q", tail.String(), "partial")
		}
	}
}
