package proxy_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/albertocavalcante/dap-go/daptest"
	"github.com/albertocavalcante/dap-go/proxy"
	"github.com/albertocavalcante/dap-go/server"
	"github.com/google/go-dap"
)

type echoHandler struct {
	server.UnimplementedHandler
}

func (echoHandler) Initialize(_ context.Context, _ *server.Session, _ *dap.InitializeRequest) (*dap.InitializeResponse, error) {
	return &dap.InitializeResponse{Body: dap.Capabilities{SupportsConfigurationDoneRequest: true}}, nil
}

func TestBridgeStartupBufferingAndCleanTeardown(t *testing.T) {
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

	// Emit output BEFORE initialize: must be buffered until InitializeResponse is forwarded.
	if err := b.SendClientOutput("console", "early startup msg\n"); err != nil {
		t.Fatalf("pre-init SendClientOutput: %v", err)
	}

	c := daptest.NewClient(clientSide)
	resp := c.Initialize(t)
	if !resp.Body.SupportsConfigurationDoneRequest {
		t.Fatal("expected proxied capabilities")
	}

	// Buffered startup output arrives right after InitializeResponse with monotonic seq.
	early := c.ExpectOutput(t)
	if early.Body.Output != "early startup msg\n" {
		t.Fatalf("early output = %q, want %q", early.Body.Output, "early startup msg\n")
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.SendClientOutput("console", "daemon warning\n")
	}()
	ev := c.ExpectOutput(t)
	if err := <-errCh; err != nil {
		t.Fatalf("SendClientOutput: %v", err)
	}
	if ev.Body.Category != "console" || ev.Body.Output != "daemon warning\n" {
		t.Fatalf("unexpected OutputEvent: %+v", ev.Body)
	}

	c.Disconnect(t, false)
	_ = clientSide.Close()

	// Assert BOTH bridge and backend exit cleanly BEFORE any cancel.
	select {
	case err := <-backendDone:
		if err != nil {
			t.Fatalf("backend exited with error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("backend did not exit after disconnect")
	}
	select {
	case err := <-bridgeDone:
		if err != nil {
			t.Fatalf("bridge exited with error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bridge did not exit after disconnect")
	}
}

func TestBridgeReverseRequestCorrelationAndCustomEvents(t *testing.T) {
	clientSide, proxyClientSide := net.Pipe()
	proxyBackendSide, backendSide := net.Pipe()

	b := proxy.New(proxyClientSide, proxyBackendSide)
	bridgeDone := make(chan error, 1)
	go func() {
		bridgeDone <- b.RunConns(t.Context(), proxyClientSide, proxyBackendSide)
	}()

	writeFrame := func(w io.Writer, obj map[string]any) {
		t.Helper()
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Errorf("marshal: %v", err)
			return
		}
		if _, err := fmt.Fprintf(w, "Content-Length: %d\r\n\r\n%s", len(raw), raw); err != nil {
			t.Errorf("writeFrame: %v", err)
		}
	}
	readFrame := func(r *bufio.Reader) map[string]any {
		t.Helper()
		var contentLen int
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				t.Fatalf("read header: %v", err)
			}
			if line == "\r\n" || line == "\n" {
				break
			}
			_, _ = fmt.Sscanf(line, "Content-Length: %d", &contentLen)
		}
		buf := make([]byte, contentLen)
		if _, err := io.ReadFull(r, buf); err != nil {
			t.Fatalf("read body: %v", err)
		}
		var out map[string]any
		if err := json.Unmarshal(buf, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return out
	}

	clientR := bufio.NewReader(clientSide)
	backendR := bufio.NewReader(backendSide)

	const (
		keySeq        = "seq"
		keyType       = "type"
		keyCommand    = "command"
		cmdInitialize = "initialize"
	)
	// 1. Client -> backend initialize.
	go writeFrame(clientSide, map[string]any{keySeq: 1, keyType: "request", keyCommand: cmdInitialize})
	req := readFrame(backendR)
	if req[keyCommand] != cmdInitialize {
		t.Fatalf("backend got %+v", req)
	}
	go writeFrame(backendSide, map[string]any{keySeq: 1, keyType: "response", "request_seq": 1, keyCommand: cmdInitialize, "success": true})
	_ = readFrame(clientR)

	// 2. Inject an out-of-band OutputEvent so backend seq diverges from client seq.
	go func() { _ = b.SendClientOutput("console", "shift seq\n") }()
	_ = readFrame(clientR)

	// 3. Backend sends a custom event with extra fields (unknown to go-dap).
	go writeFrame(backendSide, map[string]any{
		keySeq:  2,
		keyType: "event",
		"event": "customVendorEvent",
		"body":  map[string]any{"extraField": "preserved"},
	})
	customEv := readFrame(clientR)
	if customEv["event"] != "customVendorEvent" {
		t.Fatalf("custom event lost: %+v", customEv)
	}

	// 4. Backend sends reverse request runInTerminal with original seq=3 -> client sees seq=4.
	go writeFrame(backendSide, map[string]any{
		keySeq:     3,
		keyType:    "request",
		keyCommand: "runInTerminal",
	})
	revReq := readFrame(clientR)
	clientSeenSeq := int(revReq[keySeq].(float64))
	if clientSeenSeq == 3 {
		t.Fatalf("expected rewritten seq != 3, got %d", clientSeenSeq)
	}

	// Client replies with request_seq = clientSeenSeq -> backend MUST receive request_seq = 3!
	go writeFrame(clientSide, map[string]any{
		keySeq:        2,
		keyType:       "response",
		"request_seq": clientSeenSeq,
		keyCommand:    "runInTerminal",
		"success":     true,
	})
	revResp := readFrame(backendR)
	if got := int(revResp["request_seq"].(float64)); got != 3 {
		t.Fatalf("backend reverse response request_seq = %d, want original 3", got)
	}

	_ = clientSide.Close()
	_ = backendSide.Close()
	select {
	case err := <-bridgeDone:
		if err != nil {
			t.Fatalf("bridge error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bridge did not exit cleanly")
	}
}

func TestBridgeStartupQueueFull(t *testing.T) {
	b := proxy.New(&bytes.Buffer{}, &bytes.Buffer{})
	var gotErr error
	for i := range 300 {
		err := b.SendClientOutput("console", fmt.Sprintf("line %d\n", i))
		if err != nil {
			gotErr = err
			break
		}
	}
	if !errors.Is(gotErr, proxy.ErrStartupQueueFull) {
		t.Fatalf("expected ErrStartupQueueFull, got %v", gotErr)
	}
}

type blockingUnclosableReader struct {
	unblock <-chan struct{}
}

func (r blockingUnclosableReader) Read(_ []byte) (int, error) {
	<-r.unblock
	return 0, io.EOF
}

func TestBridgeRunUnclosableReaderCancelsPromptly(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	b := proxy.New(io.Discard, io.Discard)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- b.Run(ctx, blockingUnclosableReader{unblock: unblock}, blockingUnclosableReader{unblock: unblock})
	}()

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run blocked on unclosable readers after ctx cancel")
	}
}

func TestTransformBeforeSequenceTranslation(t *testing.T) {
	client, front := net.Pipe()
	back, backend := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = backend.Close() }()
	for _, conn := range []net.Conn{client, backend} {
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	replace := func(from, to string) proxy.Transform {
		return func(raw json.RawMessage) (json.RawMessage, error) {
			if !bytes.Contains(raw, []byte(from)) {
				return nil, fmt.Errorf("missing %q before translation in %s", from, raw)
			}
			return bytes.Replace(raw, []byte(from), []byte(to), 1), nil
		}
	}
	b := proxy.NewWithTransforms(front, back,
		replace(`"request_seq":1,"success":true`, `"request_seq":1,"success":false`),
		replace(`"seq":42,"command":"vendor"`, `"seq":42,"command":"translated"`))
	done := make(chan error, 1)
	go func() { done <- b.RunConns(t.Context(), front, back) }()
	if err := dap.WriteBaseMessage(backend, []byte(`{"type":"request","seq":42,"command":"vendor"}`)); err != nil {
		t.Fatal(err)
	}
	request, err := dap.ReadBaseMessage(bufio.NewReader(client))
	if err != nil || string(request) != `{"command":"translated","seq":1,"type":"request"}` {
		t.Fatalf("forwarded request = %s, err = %v", request, err)
	}
	if err := dap.WriteBaseMessage(client, []byte(`{"type":"response","request_seq":1,"success":true,"seq":9,"command":"translated"}`)); err != nil {
		t.Fatal(err)
	}
	response, err := dap.ReadBaseMessage(bufio.NewReader(backend))
	if err != nil || string(response) != `{"command":"translated","request_seq":42,"seq":9,"success":false,"type":"response"}` {
		t.Fatalf("forwarded response = %s, err = %v", response, err)
	}
	_ = client.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTransformErrorDoesNotForwardFrame(t *testing.T) {
	want := fmt.Errorf("callback rejected message: %w", io.EOF)
	reject := func(json.RawMessage) (json.RawMessage, error) { return nil, want }
	for _, fromClient := range []bool{true, false} {
		client, front := net.Pipe()
		back, backend := net.Pipe()
		sender, receiver := client, backend
		var outgoing, incoming proxy.Transform
		if fromClient {
			outgoing = reject
		} else {
			incoming = reject
			sender, receiver = backend, client
		}
		b := proxy.NewWithTransforms(front, back, outgoing, incoming)
		done := make(chan error, 1)
		go func() { done <- b.RunConns(t.Context(), front, back) }()
		if err := receiver.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := dap.WriteBaseMessage(sender, []byte(`{"type":"event","event":"custom","seq":1}`)); err != nil {
			t.Fatal(err)
		}
		if n, err := receiver.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("rejected frame: read %d bytes, err = %v", n, err)
		}
		if err := <-done; !errors.Is(err, want) {
			t.Fatalf("RunConns = %v, want %v", err, want)
		}
		_ = client.Close()
		_ = backend.Close()
	}
}

func TestInvalidTransformOutput(t *testing.T) {
	for _, invalid := range [][]byte{nil, []byte(" null"), []byte("{"), make([]byte, 16*1024*1024+1)} {
		client, front := net.Pipe()
		back, backend := net.Pipe()
		b := proxy.NewWithTransforms(front, back,
			func(json.RawMessage) (json.RawMessage, error) { return invalid, nil }, nil)
		done := make(chan error, 1)
		go func() { done <- b.RunConns(t.Context(), front, back) }()
		if err := dap.WriteBaseMessage(client, []byte(`{"type":"request","seq":1,"command":"initialize"}`)); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected invalid transform output to stop the session")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("bridge did not shut down")
		}
		_ = client.Close()
		_ = backend.Close()
	}
}
