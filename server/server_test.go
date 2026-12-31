package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/albertocavalcante/dap-go/daptest"
	"github.com/albertocavalcante/dap-go/server"
	"github.com/google/go-dap"
)

type stubHandler struct {
	server.UnimplementedHandler
	initialized bool
}

func (h *stubHandler) Initialize(_ context.Context, sess *server.Session, _ *dap.InitializeRequest) (*dap.InitializeResponse, error) {
	h.initialized = true
	sess.Defer(func() {
		_ = sess.SendInitialized()
	})
	return &dap.InitializeResponse{
		Body: dap.Capabilities{
			SupportsConfigurationDoneRequest: true,
			SupportsEvaluateForHovers:        true,
		},
	}, nil
}

func (h *stubHandler) Evaluate(_ context.Context, sess *server.Session, req *dap.EvaluateRequest) (*dap.EvaluateResponse, error) {
	switch req.Arguments.Expression {
	case "missing":
		return nil, server.SilentError(server.ErrEvalFailed, "undefined: missing")
	case "defer-then-fail":
		sess.Defer(func() {
			_ = sess.SendOutput("console", "stale-deferred\n")
		})
		return nil, server.UserError(server.ErrEvalFailed, "boom with {braces}")
	case "typed-nil":
		return nil, nil
	}
	return &dap.EvaluateResponse{
		Body: dap.EvaluateResponseBody{
			Result: "42",
			Type:   "int",
		},
	}, nil
}

func (h *stubHandler) HandleRequest(_ context.Context, _ *server.Session, req dap.RequestMessage) (dap.ResponseMessage, error) {
	if _, ok := req.(*dap.CompletionsRequest); ok {
		return &dap.CompletionsResponse{
			Body: dap.CompletionsResponseBody{
				Targets: []dap.CompletionItem{{Label: "hello"}},
			},
		}, nil
	}
	return nil, server.MethodNotSupported(req.GetRequest().Command)
}

func TestLifecycleTransitions(t *testing.T) {
	if _, err := server.Transition(server.StateCreated, "launch"); err == nil {
		t.Fatal("expected error for launch before initialize")
	}
	s, err := server.Transition(server.StateCreated, "initialize")
	if err != nil || s != server.StateInitialized {
		t.Fatalf("initialize transition = (%v, %v), want (initialized, nil)", s, err)
	}
	if _, err := server.Transition(s, "initialize"); err == nil {
		t.Fatal("expected error for duplicate initialize")
	}
	s, err = server.Transition(s, "configurationDone")
	if err != nil || s != server.StateConfigured {
		t.Fatalf("configurationDone transition = (%v, %v), want (configured, nil)", s, err)
	}
	s, err = server.Transition(s, "disconnect")
	if err != nil || s != server.StateClosed {
		t.Fatalf("disconnect transition = (%v, %v), want (closed, nil)", s, err)
	}
	if _, err := server.Transition(s, "threads"); err == nil {
		t.Fatal("expected error on closed session")
	}
}

func TestServerOverPipeAndErrorPaths(t *testing.T) {
	c := daptest.StartPipe(t, &stubHandler{})

	initResp := c.Initialize(t)
	if !initResp.Body.SupportsConfigurationDoneRequest {
		t.Fatal("expected SupportsConfigurationDoneRequest=true")
	}
	c.ExpectInitialized(t)
	c.ConfigurationDone(t)

	ev := c.Evaluate(t, "answer", 0, "repl")
	if ev.Body.Result != "42" {
		t.Fatalf("Evaluate = %q, want 42", ev.Body.Result)
	}

	// Hover miss -> ShowUser=false.
	c.EvaluateError(t, "missing", 0, "hover", false)

	// Deferred callbacks must be discarded when handler returns an error,
	// and braces in error text must be preserved via Variables["message"].
	er := c.EvaluateError(t, "defer-then-fail", 0, "repl", true)
	if er.Body.Error.Format != "{message}" || er.Body.Error.Variables["message"] != "boom with {braces}" {
		t.Fatalf("unexpected ErrorMessage template: %+v", er.Body.Error)
	}

	// Next request must NOT flush the stale deferred OutputEvent from the failed request.
	ev2 := c.Evaluate(t, "answer", 0, "repl")
	if ev2.Body.Result != "42" {
		t.Fatalf("Evaluate after failed defer = %q, want 42", ev2.Body.Result)
	}

	// Typed nil response must return controlled ErrorResponse instead of panicking.
	c.EvaluateError(t, "typed-nil", 0, "repl", true)

	// FallbackHandler receives commands outside the typed Handler methods.
	compSeq := c.Send(t, &dap.CompletionsRequest{Request: dap.Request{Command: "completions"}})
	compResp := daptest.ExpectType[*dap.CompletionsResponse](t, c)
	if compResp.RequestSeq != compSeq || len(compResp.Body.Targets) != 1 || compResp.Body.Targets[0].Label != "hello" {
		t.Fatalf("unexpected CompletionsResponse: %+v", compResp)
	}

	// Unknown command should produce a correlated ErrorResponse without dropping the session.
	// Write a raw custom request directly on the connection via a second test helper below.
	pauseSeq := c.Send(t, &dap.PauseRequest{Request: dap.Request{Command: "pause"}})
	c.ExpectErrorFor(t, pauseSeq, "pause", false)

	c.Disconnect(t, true)
}

func TestUnknownCustomCommandDoesNotDropSession(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- server.ServeConn(t.Context(), serverConn, &stubHandler{})
	}()

	c := daptest.NewClient(clientConn)
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
		if err := <-done; err != nil {
			t.Errorf("server error: %v", err)
		}
	})

	c.Initialize(t)
	c.ExpectInitialized(t)

	// Send an unknown custom command that go-dap cannot decode.
	raw, _ := json.Marshal(map[string]any{
		"seq":     99,
		"type":    "request",
		"command": "customExtensionCommand",
	})
	frame := fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(raw), raw)
	if _, err := io.WriteString(clientConn, frame); err != nil {
		t.Fatalf("write custom frame: %v", err)
	}
	c.ExpectErrorFor(t, 99, "customExtensionCommand", false)

	// Session must remain alive after the unknown command.
	c.ConfigurationDone(t)
	c.Disconnect(t, false)
}

func TestServeStreamsReturnsPromptlyOnCancel(t *testing.T) {
	pr, pw := io.Pipe()
	defer func() {
		_ = pw.Close()
		_ = pr.Close()
	}()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- server.ServeStreams(ctx, pr, io.Discard, &stubHandler{})
	}()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeStreams returned unexpected error on cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeStreams did not return promptly after context cancel")
	}
}

func TestListenAndServeTCPClosesListenerAfterAccept(t *testing.T) {
	ctx := context.Background()
	addrCh := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- server.ListenAndServe(
			ctx,
			"127.0.0.1:0",
			func() server.Handler { return &stubHandler{} },
			func(addr net.Addr) { addrCh <- addr.String() },
		)
	}()

	addr := <-addrCh
	c := daptest.Dial(t, addr)
	c.Initialize(t)
	c.ExpectInitialized(t)

	// Second connection must be refused promptly because listener closed right after Accept.
	var d net.Dialer
	d.Timeout = 500 * time.Millisecond
	if second, err := d.DialContext(t.Context(), "tcp", addr); err == nil {
		_ = second.Close()
		t.Fatalf("expected second connection to %s to be refused", addr)
	}

	c.Disconnect(t, false)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServe returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServe did not exit cleanly")
	}
	_ = strings.TrimSpace(addr)
}

type closingStubHandler struct {
	stubHandler
	id           int
	closeStarted chan struct{}
	allowClose   chan struct{}
	closeDone    chan struct{}
	closed       atomic.Bool
}

func (h *closingStubHandler) Close() error {
	if h.closeStarted != nil {
		close(h.closeStarted)
	}
	if h.allowClose != nil {
		<-h.allowClose
	}
	h.closed.Store(true)
	if h.closeDone != nil {
		close(h.closeDone)
	}
	return nil
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

func dialAndInitialize(t *testing.T, addr string) *daptest.Client {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var d net.Dialer
		d.Timeout = time.Second
		conn, err := d.DialContext(t.Context(), "tcp", addr)
		if err != nil {
			t.Fatalf("dial %s: %v", addr, err)
		}
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		req := &dap.InitializeRequest{
			Request: dap.Request{
				ProtocolMessage: dap.ProtocolMessage{Seq: 1, Type: "request"},
				Command:         "initialize",
			},
			Arguments: dap.InitializeRequestArguments{
				AdapterID:       "daptest",
				LinesStartAt1:   true,
				ColumnsStartAt1: true,
				PathFormat:      "path",
			},
		}
		if err := dap.WriteProtocolMessage(conn, req); err == nil {
			br := bufio.NewReader(conn)
			msg, readErr := dap.ReadProtocolMessage(br)
			if readErr == nil {
				initResp, ok := msg.(*dap.InitializeResponse)
				if !ok {
					_ = conn.Close()
					t.Fatalf("first message = %T, want *dap.InitializeResponse", msg)
				}
				if !initResp.Body.SupportsConfigurationDoneRequest {
					_ = conn.Close()
					t.Fatal("expected SupportsConfigurationDoneRequest=true")
				}
				_ = conn.SetDeadline(time.Time{})
				bc := &bufferedConn{Conn: conn, r: br}
				t.Cleanup(func() { _ = conn.Close() })
				return daptest.NewClient(bc)
			}
		}
		_ = conn.Close()
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to admit and initialize client", addr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertRejectedOrClosed(t *testing.T, addr string, payload []byte) {
	t.Helper()
	var d net.Dialer
	d.Timeout = time.Second
	conn, err := d.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if len(payload) > 0 {
		_, _ = conn.Write(payload)
	}
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if err == nil {
		t.Fatalf("expected connection to be closed promptly, but read %d bytes: %q", n, buf[:n])
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("connection to %s hung until read timeout instead of being closed promptly", addr)
	}
}

func TestValidateLoopbackAddr(t *testing.T) {
	allowed := []string{
		"127.0.0.1:0",
		"127.0.0.1:4711",
		"127.0.0.2:4711",
		"[::1]:4711",
		"[::1]:0",
		"localhost:4711",
		"LOCALHOST:0",
		"[::ffff:127.0.0.1]:4711",
	}
	for _, addr := range allowed {
		if err := server.ValidateLoopbackAddr(addr); err != nil {
			t.Errorf("ValidateLoopbackAddr(%q) = %v, want nil", addr, err)
		}
	}

	rejected := []string{
		"",
		":4711",
		"0.0.0.0:4711",
		"[::]:4711",
		"192.168.1.5:4711",
		"[2001:db8::1]:4711",
		"example.com:4711",
		"127.0.0.1",
		"::1:4711",
		"[::ffff:0.0.0.0]:4711",
	}
	for _, addr := range rejected {
		if err := server.ValidateLoopbackAddr(addr); err == nil {
			t.Errorf("ValidateLoopbackAddr(%q) = nil, want error", addr)
		}
	}
}

func TestListenAndServeMultiLoopbackEnforcement(t *testing.T) {
	factory := func() server.Handler { return &stubHandler{} }

	for _, addr := range []string{"0.0.0.0:0", ":0", "[::]:0", "192.168.1.5:4711"} {
		if err := server.ListenAndServeMulti(t.Context(), addr, factory); err == nil {
			t.Errorf("ListenAndServeMulti(%q) without WithAllowRemote = nil, want error", addr)
		}
	}

	// ServeListenerMulti must also refuse a non-loopback TCP listener by default.
	var lc net.ListenConfig
	nonLoopLn, err := lc.Listen(t.Context(), "tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen 0.0.0.0:0: %v", err)
	}
	if err := server.ServeListenerMulti(t.Context(), nonLoopLn, factory); err == nil {
		t.Fatal("ServeListenerMulti on 0.0.0.0:0 without WithAllowRemote = nil, want error")
	}

	// Explicitly opting into WithAllowRemote(true) allows binding 0.0.0.0:0.
	ctx, cancel := context.WithCancel(t.Context())
	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- server.ListenAndServeMulti(
			ctx,
			"0.0.0.0:0",
			factory,
			server.WithAllowRemote(true),
			server.WithOnListen(func(addr net.Addr) { addrCh <- addr }),
		)
	}()

	boundAddr := <-addrCh
	_, port, err := net.SplitHostPort(boundAddr.String())
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", boundAddr, err)
	}

	c := daptest.Dial(t, net.JoinHostPort("127.0.0.1", port))
	c.Initialize(t)
	c.ExpectInitialized(t)
	c.Disconnect(t, false)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServeMulti returned error on cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServeMulti did not shut down promptly")
	}
}

func TestListenAndServeMultiRejectsNonDAPPreamble(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{name: "http-get", payload: []byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")},
		{name: "http-post", payload: []byte("POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello")},
		{name: "http-head", payload: []byte("HEAD / HTTP/1.1\r\n\r\n")},
		{name: "http-connect", payload: []byte("CONNECT example.com:443 HTTP/1.1\r\n\r\n")},
		{name: "short-http-probe", payload: []byte("GET /")},
		{name: "tls-client-hello", payload: []byte{0x16, 0x03, 0x01, 0x00, 0x05}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var factoryCalls atomic.Int32
			addrCh := make(chan string, 1)
			done := make(chan error, 1)

			go func() {
				done <- server.ListenAndServeMulti(
					ctx,
					"127.0.0.1:0",
					func() server.Handler {
						factoryCalls.Add(1)
						return &stubHandler{}
					},
					// Long handshake timeout proves rejection is immediate rather than timeout-driven.
					server.WithHandshakeTimeout(10*time.Second),
					server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
				)
			}()

			addr := <-addrCh
			assertRejectedOrClosed(t, addr, tc.payload)

			if got := factoryCalls.Load(); got != 0 {
				t.Fatalf("factory called %d times for non-DAP preamble, want 0", got)
			}

			// Listener must remain healthy and serve a valid DAP session afterwards.
			c := dialAndInitialize(t, addr)
			c.ExpectInitialized(t)
			c.Disconnect(t, false)

			if got := factoryCalls.Load(); got != 1 {
				t.Fatalf("factory called %d times after valid session, want 1", got)
			}

			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("ListenAndServeMulti returned error: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("ListenAndServeMulti did not exit cleanly")
			}
		})
	}
}

func TestListenAndServeMultiRejectsConcurrentSecondClient(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var factoryCalls atomic.Int32
	addrCh := make(chan string, 1)
	done := make(chan error, 1)

	go func() {
		done <- server.ListenAndServeMulti(
			ctx,
			"127.0.0.1:0",
			func() server.Handler {
				factoryCalls.Add(1)
				return &stubHandler{}
			},
			server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
		)
	}()

	addr := <-addrCh
	c1 := daptest.Dial(t, addr)
	c1.Initialize(t)
	c1.ExpectInitialized(t)

	// Second concurrent client must be closed promptly without hanging or disrupting c1.
	assertRejectedOrClosed(t, addr, nil)
	assertRejectedOrClosed(t, addr, []byte("Content-Length: 2\r\n\r\n{}"))

	// First session must continue working normally.
	c1.ConfigurationDone(t)
	ev := c1.Evaluate(t, "answer", 0, "repl")
	if ev.Body.Result != "42" {
		t.Fatalf("Evaluate = %q, want 42", ev.Body.Result)
	}
	c1.Disconnect(t, false)

	if got := factoryCalls.Load(); got != 1 {
		t.Fatalf("factory called %d times, want 1", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServeMulti returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServeMulti did not exit cleanly")
	}
}

func TestListenAndServeMultiSequentialReconnectAndTeardownBarrier(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	h1 := &closingStubHandler{
		id:           1,
		closeStarted: make(chan struct{}),
		allowClose:   make(chan struct{}),
		closeDone:    make(chan struct{}),
	}
	h2 := &closingStubHandler{
		id:        2,
		closeDone: make(chan struct{}),
	}

	var calls atomic.Int32
	addrCh := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- server.ListenAndServeMulti(
			ctx,
			"127.0.0.1:0",
			func() server.Handler {
				switch calls.Add(1) {
				case 1:
					return h1
				default:
					return h2
				}
			},
			server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
		)
	}()

	addr := <-addrCh

	// First session runs and disconnects cleanly.
	c1 := daptest.Dial(t, addr)
	c1.Initialize(t)
	c1.ExpectInitialized(t)
	c1.Disconnect(t, false)

	// Wait until handler #1 is inside its Close() teardown barrier.
	select {
	case <-h1.closeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("handler #1 Close was not invoked on disconnect")
	}

	// While teardown barrier is still active, a new client must be rejected promptly.
	assertRejectedOrClosed(t, addr, nil)
	if got := calls.Load(); got != 1 {
		t.Fatalf("factory called %d times during teardown barrier, want 1", got)
	}

	// Release handler #1 teardown and wait for completion.
	close(h1.allowClose)
	select {
	case <-h1.closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler #1 Close did not finish")
	}

	// Second sequential client connects to a fresh handler from factory().
	c2 := dialAndInitialize(t, addr)
	c2.ExpectInitialized(t)
	c2.ConfigurationDone(t)
	ev := c2.Evaluate(t, "answer", 0, "repl")
	if ev.Body.Result != "42" {
		t.Fatalf("second session Evaluate = %q, want 42", ev.Body.Result)
	}
	c2.Disconnect(t, false)

	select {
	case <-h2.closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler #2 Close did not run")
	}

	if got := calls.Load(); got != 2 {
		t.Fatalf("factory called %d times, want 2", got)
	}
	if !h1.initialized || !h2.initialized {
		t.Fatalf("expected both handlers initialized: h1=%v h2=%v", h1.initialized, h2.initialized)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServeMulti returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServeMulti did not exit cleanly")
	}
}

func TestListenAndServeMultiHandshakeTimeoutRecovers(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var factoryCalls atomic.Int32
	addrCh := make(chan string, 1)
	done := make(chan error, 1)

	const handshakeTimeout = 120 * time.Millisecond
	go func() {
		done <- server.ListenAndServeMulti(
			ctx,
			"127.0.0.1:0",
			func() server.Handler {
				factoryCalls.Add(1)
				return &stubHandler{}
			},
			server.WithHandshakeTimeout(handshakeTimeout),
			server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
		)
	}()

	addr := <-addrCh

	// Idle client stalls without sending any bytes and must be closed by handshake timeout.
	assertRejectedOrClosed(t, addr, nil)
	if got := factoryCalls.Load(); got != 0 {
		t.Fatalf("factory called %d times for idle stalled client, want 0", got)
	}

	// Client sends valid preamble + header but stalls mid-body; must also time out cleanly.
	// Wait briefly until admitted so this specifically exercises mid-body timeout rather than active-slot rejection.
	stalledBodyPayload := []byte("Content-Length: 100\r\n\r\n{\"seq\":1")
	bodyDeadline := time.Now().Add(2 * time.Second)
	for factoryCalls.Load() == 0 {
		assertRejectedOrClosed(t, addr, stalledBodyPayload)
		if factoryCalls.Load() > 0 {
			break
		}
		if time.Now().After(bodyDeadline) {
			t.Fatal("mid-body stalled client was never admitted to factory")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Next client sends Initialize promptly, then stays idle longer than handshakeTimeout;
	// the handshake deadline must have been cleared after the first DAP message.
	c := dialAndInitialize(t, addr)
	c.ExpectInitialized(t)

	time.Sleep(250 * time.Millisecond)
	c.ConfigurationDone(t)
	c.Disconnect(t, false)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServeMulti returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServeMulti did not exit cleanly")
	}
}

func TestListenAndServeMultiCleanShutdownOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	h := &closingStubHandler{id: 1}
	addrCh := make(chan string, 1)
	done := make(chan error, 1)

	go func() {
		done <- server.ListenAndServeMulti(
			ctx,
			"127.0.0.1:0",
			func() server.Handler { return h },
			server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
		)
	}()

	addr := <-addrCh
	var d net.Dialer
	d.Timeout = time.Second
	conn, err := d.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	c := daptest.NewClient(conn)
	c.Initialize(t)
	c.ExpectInitialized(t)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServeMulti returned error on cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServeMulti did not shut down promptly on ctx cancel")
	}

	if !h.closed.Load() {
		t.Fatal("expected active handler Close to complete before ListenAndServeMulti returned")
	}

	// Active connection must be closed.
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("expected active client connection to be closed after ctx cancel")
	}

	// Listener must be closed and refuse new connections.
	d.Timeout = 300 * time.Millisecond
	if second, err := d.DialContext(t.Context(), "tcp", addr); err == nil {
		_ = second.Close()
		t.Fatalf("expected listener %s to be closed after ctx cancel", addr)
	}
}

func TestBoundedHeaderLineRejection(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- server.ServeConn(t.Context(), serverConn, &stubHandler{})
	}()

	oversizedHeader := "X-Junk: " + strings.Repeat("a", 5000) + "\r\n\r\n"
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		_, _ = io.WriteString(clientConn, oversizedHeader)
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error for oversized DAP header line, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeConn did not reject oversized header line promptly")
	}
	_ = clientConn.Close()
	<-writeDone
}

type waitingHandler struct {
	disconnect context.Context
	stubHandler
	started  chan struct{}
	finished chan struct{}
}

func (h *waitingHandler) Attach(_ context.Context, sess *server.Session, _ *dap.AttachRequest) (*dap.AttachResponse, error) {
	h.disconnect = sess.DisconnectContext()
	close(h.started)
	defer close(h.finished)
	sess.Defer(func() { _ = sess.SendInitialized() })
	<-sess.StartupContext().Done()
	return nil, server.SilentError(server.ErrInvalidState, "setup canceled")
}

const (
	disconnectCommand = "disconnect"
	evaluateCommand   = "evaluate"
)

func TestDisconnectInterruptsSetup(t *testing.T) {
	for _, tc := range []struct {
		name      string
		queued    int
		eof       bool
		saturated bool
	}{
		{"immediate", 0, false, false},
		{"intervening request", 1, false, false},
		{"pipelined requests before disconnect", 4, false, false},
		{"saturated queue", 65, false, true},
		{"input closed", 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &waitingHandler{started: make(chan struct{}), finished: make(chan struct{})}
			c := daptest.StartPipe(t, h)
			c.Initialize(t)
			c.ExpectInitialized(t)
			start := c.Send(t, &dap.AttachRequest{Request: dap.Request{Command: "attach"}})
			select {
			case <-h.started:
			case <-time.After(2 * time.Second):
				t.Fatal("attach did not start")
			}
			for range tc.queued {
				c.Send(t, &dap.EvaluateRequest{Request: dap.Request{Command: evaluateCommand}})
			}
			if tc.eof {
				_ = c.Close()
			} else if !tc.saturated {
				c.Send(t, &dap.DisconnectRequest{Request: dap.Request{Command: disconnectCommand}})
			}
			select {
			case <-h.finished:
			case <-time.After(2 * time.Second):
				t.Fatal("startup still blocked")
			}
			// Queue pressure only interrupts setup. The session remains live.
			if got, want := h.disconnect.Err() != nil, !tc.saturated; got != want {
				t.Fatalf("disconnect cancellation = %v, want %v", got, want)
			}
			if tc.eof {
				return
			}
			c.ExpectErrorFor(t, start, "attach", false)
			for range tc.queued {
				daptest.ExpectType[*dap.EvaluateResponse](t, c)
			}
			if tc.saturated {
				c.Send(t, &dap.DisconnectRequest{Request: dap.Request{Command: disconnectCommand}})
			}
			if !daptest.ExpectType[*dap.DisconnectResponse](t, c).Success {
				t.Fatal("disconnect failed")
			}
		})
	}
}

type slowHealthyAttachHandler struct {
	stubHandler
	started chan struct{}
	delay   time.Duration
}

func (h *slowHealthyAttachHandler) Attach(_ context.Context, sess *server.Session, _ *dap.AttachRequest) (*dap.AttachResponse, error) {
	close(h.started)
	select {
	case <-sess.StartupContext().Done():
		return nil, server.SilentError(server.ErrInvalidState, "unexpected startup cancellation")
	case <-time.After(h.delay):
		return &dap.AttachResponse{}, nil
	}
}

func TestPipelinedRequestsDoNotCancelHealthySetup(t *testing.T) {
	// Exceed the 500ms queue-stall budget while ordinary requests are pipelined.
	h := &slowHealthyAttachHandler{started: make(chan struct{}), delay: 650 * time.Millisecond}
	c := daptest.StartPipe(t, h)
	c.Initialize(t)
	c.ExpectInitialized(t)

	attachSeq := c.Send(t, &dap.AttachRequest{Request: dap.Request{Command: "attach"}})
	select {
	case <-h.started:
	case <-time.After(2 * time.Second):
		t.Fatal("attach did not start")
	}

	const pipelined = 4
	evalSeqs := make([]int, pipelined)
	for i := range pipelined {
		evalSeqs[i] = c.Send(t, &dap.EvaluateRequest{Request: dap.Request{Command: evaluateCommand}})
	}

	attachResp := daptest.ExpectType[*dap.AttachResponse](t, c)
	if !attachResp.Success || attachResp.RequestSeq != attachSeq {
		t.Fatalf("attach response = %+v, want success for seq %d", attachResp, attachSeq)
	}
	for _, wantSeq := range evalSeqs {
		resp := daptest.ExpectType[*dap.EvaluateResponse](t, c)
		if !resp.Success || resp.RequestSeq != wantSeq {
			t.Fatalf("evaluate response = %+v, want success for seq %d", resp, wantSeq)
		}
	}
	c.Send(t, &dap.DisconnectRequest{Request: dap.Request{Command: disconnectCommand}})
	if !daptest.ExpectType[*dap.DisconnectResponse](t, c).Success {
		t.Fatal("disconnect failed")
	}
}

func TestServeListenerSuccessAndHandlerCleanup(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	h := &closingStubHandler{id: 1}
	addrCh := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- server.ServeListener(
			t.Context(),
			ln,
			func() server.Handler { return h },
			server.WithHandshakeTimeout(150*time.Millisecond),
			server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
		)
	}()

	addr := <-addrCh
	c := daptest.Dial(t, addr)
	c.Initialize(t)
	c.ExpectInitialized(t)
	// First frame clears handshake timeout so staying idle past it succeeds.
	time.Sleep(220 * time.Millisecond)
	c.ConfigurationDone(t)
	c.Disconnect(t, false)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeListener returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeListener did not return after disconnect")
	}
	if !h.closed.Load() {
		t.Fatal("expected handler Close to run before ServeListener returned")
	}
}

func TestServeListenerMalformedFramesReturnError(t *testing.T) {
	cases := []struct {
		name    string
		payload string
	}{
		{"non_dap_preamble", "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"},
		{"invalid_content_length", "Content-Length: nope\r\n\r\n"},
		{"oversized_header", "Content-Length: 10\r\nX-Junk: " + strings.Repeat("a", 5000) + "\r\n\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			addrCh := make(chan string, 1)
			done := make(chan error, 1)
			var factoryCalls atomic.Int32
			h := &closingStubHandler{id: 1}

			go func() {
				done <- server.ListenAndServeOnce(
					t.Context(),
					"127.0.0.1:0",
					func() server.Handler {
						factoryCalls.Add(1)
						return h
					},
					server.WithHandshakeTimeout(time.Second),
					server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
				)
			}()

			addr := <-addrCh
			var d net.Dialer
			d.Timeout = time.Second
			conn, err := d.DialContext(t.Context(), "tcp", addr)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			_, _ = io.WriteString(conn, tc.payload)
			_ = conn.Close()

			select {
			case err := <-done:
				if err == nil {
					t.Fatalf("expected non-nil error for %s, got nil", tc.name)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("ListenAndServeOnce did not return for %s", tc.name)
			}

			if tc.name == "non_dap_preamble" && factoryCalls.Load() != 0 {
				t.Fatalf("factory called %d times for non-DAP preamble, want 0", factoryCalls.Load())
			}
			if factoryCalls.Load() > 0 && !h.closed.Load() {
				t.Fatal("expected handler Close to run on malformed frame error")
			}
		})
	}
}

func TestServeListenerHandshakeTimeoutAndCancel(t *testing.T) {
	t.Run("handshake_timeout", func(t *testing.T) {
		addrCh := make(chan string, 1)
		done := make(chan error, 1)
		go func() {
			done <- server.ListenAndServeOnce(
				t.Context(),
				"127.0.0.1:0",
				func() server.Handler { return &stubHandler{} },
				server.WithHandshakeTimeout(100*time.Millisecond),
				server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
			)
		}()

		addr := <-addrCh
		var d net.Dialer
		d.Timeout = time.Second
		conn, err := d.DialContext(t.Context(), "tcp", addr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.Close() }()

		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected handshake timeout error, got nil")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ListenAndServeOnce did not time out idle client")
		}
	})

	t.Run("cancel_before_accept", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		addrCh := make(chan string, 1)
		done := make(chan error, 1)
		go func() {
			done <- server.ListenAndServeOnce(
				ctx,
				"127.0.0.1:0",
				func() server.Handler { return &stubHandler{} },
				server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
			)
		}()
		<-addrCh
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("expected nil on clean cancel, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ListenAndServeOnce did not exit on cancel")
		}
	})

	t.Run("cancel_during_active_session", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		h := &closingStubHandler{id: 1}
		addrCh := make(chan string, 1)
		done := make(chan error, 1)
		go func() {
			done <- server.ListenAndServeOnce(
				ctx,
				"127.0.0.1:0",
				func() server.Handler { return h },
				server.WithOnListen(func(addr net.Addr) { addrCh <- addr.String() }),
			)
		}()

		addr := <-addrCh
		c := daptest.Dial(t, addr)
		c.Initialize(t)
		c.ExpectInitialized(t)
		cancel()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("expected nil on active-session cancel, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ListenAndServeOnce did not exit on active-session cancel")
		}
		if !h.closed.Load() {
			t.Fatal("expected handler Close to complete on cancel")
		}
	})

	t.Run("rejects_non_loopback", func(t *testing.T) {
		if err := server.ListenAndServeOnce(t.Context(), "0.0.0.0:0", func() server.Handler { return &stubHandler{} }); err == nil {
			t.Fatal("expected non-loopback address to be rejected")
		}
	})
}

type checkingHandler struct{ stubHandler }

func (*checkingHandler) Attach(_ context.Context, sess *server.Session, _ *dap.AttachRequest) (*dap.AttachResponse, error) {
	if err := sess.DisconnectContext().Err(); err != nil {
		return nil, err
	}
	if err := sess.StartupContext().Err(); err != nil {
		return nil, err
	}
	return &dap.AttachResponse{}, nil
}

func TestInvalidDisconnectDoesNotCancelStartup(t *testing.T) {
	client, backend := net.Pipe()
	defer func() { _ = client.Close() }()
	if err := client.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.ServeConn(t.Context(), backend, &checkingHandler{}) }()
	reader := bufio.NewReader(client)
	send := func(body string) dap.Message {
		t.Helper()
		if _, err := fmt.Fprintf(client, "Content-Length: %d\r\n\r\n%s", len(body), body); err != nil {
			t.Fatal(err)
		}
		msg, err := dap.ReadProtocolMessage(reader)
		if err != nil {
			t.Fatal(err)
		}
		return msg
	}
	send(`{"type":"request","command":"initialize","seq":1}`)
	if _, err := dap.ReadProtocolMessage(reader); err != nil {
		t.Fatal(err)
	}
	if _, ok := send(`{"type":"request","command":"disconnect","seq":2,"arguments":{"restart":"bad"}}`).(*dap.ErrorResponse); !ok {
		t.Fatal("expected invalid arguments")
	}
	if _, ok := send(`{"type":"request","command":"attach","seq":3}`).(*dap.AttachResponse); !ok {
		t.Fatal("invalid disconnect interrupted setup")
	}
	send(`{"type":"request","command":"disconnect","seq":4}`)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type waitingEvalHandler struct {
	stubHandler
	started chan struct{}
}

func (h *waitingEvalHandler) Evaluate(_ context.Context, sess *server.Session, _ *dap.EvaluateRequest) (*dap.EvaluateResponse, error) {
	close(h.started)
	select {
	case <-sess.DisconnectContext().Done():
		return nil, server.SilentError(server.ErrInvalidState, "session ending")
	case <-time.After(2 * time.Second):
		return &dap.EvaluateResponse{}, nil
	}
}

func TestDisconnectInterruptsActiveRequest(t *testing.T) {
	h := &waitingEvalHandler{started: make(chan struct{})}
	c := daptest.StartPipe(t, h)
	c.Initialize(t)
	c.ExpectInitialized(t)
	seq := c.Send(t, &dap.EvaluateRequest{Request: dap.Request{Command: evaluateCommand}})
	select {
	case <-h.started:
	case <-time.After(2 * time.Second):
		t.Fatal("evaluate did not start")
	}
	c.Send(t, &dap.DisconnectRequest{Request: dap.Request{Command: disconnectCommand}})
	c.ExpectErrorFor(t, seq, "evaluate", false)
	if !daptest.ExpectType[*dap.DisconnectResponse](t, c).Success {
		t.Fatal("disconnect failed")
	}
}

type typedOptionalHandler struct {
	server.UnimplementedHandler
	fallbackCalls int
}

func (h *typedOptionalHandler) Initialize(_ context.Context, _ *server.Session, _ *dap.InitializeRequest) (*dap.InitializeResponse, error) {
	return &dap.InitializeResponse{
		Body: dap.Capabilities{
			SupportsExceptionInfoRequest: true,
			SupportsLoadedSourcesRequest: true,
		},
	}, nil
}

func (h *typedOptionalHandler) ExceptionInfo(_ context.Context, _ *server.Session, req *dap.ExceptionInfoRequest) (*dap.ExceptionInfoResponse, error) {
	return &dap.ExceptionInfoResponse{
		Body: dap.ExceptionInfoResponseBody{
			ExceptionId: fmt.Sprintf("thread-%d-boom", req.Arguments.ThreadId),
			Description: "starlark runtime error",
			BreakMode:   "always",
		},
	}, nil
}

func (h *typedOptionalHandler) LoadedSources(_ context.Context, _ *server.Session, _ *dap.LoadedSourcesRequest) (*dap.LoadedSourcesResponse, error) {
	return &dap.LoadedSourcesResponse{
		Body: dap.LoadedSourcesResponseBody{
			Sources: []dap.Source{{Name: "defs.bzl", Path: "/ws/defs.bzl"}},
		},
	}, nil
}

func (h *typedOptionalHandler) HandleRequest(_ context.Context, _ *server.Session, req dap.RequestMessage) (dap.ResponseMessage, error) {
	h.fallbackCalls++
	return nil, server.MethodNotSupported(req.GetRequest().Command)
}

const (
	cmdExceptionInfo = "exceptionInfo"
	cmdLoadedSources = "loadedSources"
)

func TestOptionalTypedHandlers(t *testing.T) {
	h := &typedOptionalHandler{}
	c := daptest.StartPipe(t, h)
	c.Initialize(t)

	excSeq := c.Send(t, &dap.ExceptionInfoRequest{
		Request:   dap.Request{Command: cmdExceptionInfo},
		Arguments: dap.ExceptionInfoArguments{ThreadId: 7},
	})
	excResp := daptest.ExpectType[*dap.ExceptionInfoResponse](t, c)
	if excResp.RequestSeq != excSeq || !excResp.Success || excResp.Body.ExceptionId != "thread-7-boom" {
		t.Fatalf("unexpected ExceptionInfoResponse: %+v", excResp)
	}

	srcSeq := c.Send(t, &dap.LoadedSourcesRequest{
		Request: dap.Request{Command: cmdLoadedSources},
	})
	srcResp := daptest.ExpectType[*dap.LoadedSourcesResponse](t, c)
	if srcResp.RequestSeq != srcSeq || !srcResp.Success || len(srcResp.Body.Sources) != 1 || srcResp.Body.Sources[0].Path != "/ws/defs.bzl" {
		t.Fatalf("unexpected LoadedSourcesResponse: %+v", srcResp)
	}

	if h.fallbackCalls != 0 {
		t.Fatalf("FallbackHandler called %d times, want 0 when typed optional interfaces are implemented", h.fallbackCalls)
	}

	c.Disconnect(t, false)
}

type fallbackOnlyOptionalHandler struct {
	server.UnimplementedHandler
}

func (fallbackOnlyOptionalHandler) Initialize(_ context.Context, _ *server.Session, _ *dap.InitializeRequest) (*dap.InitializeResponse, error) {
	return &dap.InitializeResponse{}, nil
}

func (fallbackOnlyOptionalHandler) HandleRequest(_ context.Context, _ *server.Session, req dap.RequestMessage) (dap.ResponseMessage, error) {
	switch req.(type) {
	case *dap.ExceptionInfoRequest:
		return &dap.ExceptionInfoResponse{
			Body: dap.ExceptionInfoResponseBody{ExceptionId: "via-fallback"},
		}, nil
	case *dap.LoadedSourcesRequest:
		return &dap.LoadedSourcesResponse{
			Body: dap.LoadedSourcesResponseBody{Sources: []dap.Source{{Name: "fallback.bzl"}}},
		}, nil
	default:
		return nil, server.MethodNotSupported(req.GetRequest().Command)
	}
}

func TestOptionalTypedHandlersPreserveFallbackAndDefault(t *testing.T) {
	t.Run("falls back to FallbackHandler", func(t *testing.T) {
		c := daptest.StartPipe(t, fallbackOnlyOptionalHandler{})
		c.Initialize(t)

		excSeq := c.Send(t, &dap.ExceptionInfoRequest{
			Request:   dap.Request{Command: cmdExceptionInfo},
			Arguments: dap.ExceptionInfoArguments{ThreadId: 1},
		})
		excResp := daptest.ExpectType[*dap.ExceptionInfoResponse](t, c)
		if excResp.RequestSeq != excSeq || excResp.Body.ExceptionId != "via-fallback" {
			t.Fatalf("unexpected fallback ExceptionInfoResponse: %+v", excResp)
		}

		srcSeq := c.Send(t, &dap.LoadedSourcesRequest{
			Request: dap.Request{Command: cmdLoadedSources},
		})
		srcResp := daptest.ExpectType[*dap.LoadedSourcesResponse](t, c)
		if srcResp.RequestSeq != srcSeq || len(srcResp.Body.Sources) != 1 || srcResp.Body.Sources[0].Name != "fallback.bzl" {
			t.Fatalf("unexpected fallback LoadedSourcesResponse: %+v", srcResp)
		}
		c.Disconnect(t, false)
	})

	t.Run("returns MethodNotSupported when unimplemented", func(t *testing.T) {
		c := daptest.StartPipe(t, &minimalInitHandler{})
		c.Initialize(t)

		excSeq := c.Send(t, &dap.ExceptionInfoRequest{
			Request:   dap.Request{Command: cmdExceptionInfo},
			Arguments: dap.ExceptionInfoArguments{ThreadId: 1},
		})
		c.ExpectErrorFor(t, excSeq, cmdExceptionInfo, false)

		srcSeq := c.Send(t, &dap.LoadedSourcesRequest{
			Request: dap.Request{Command: cmdLoadedSources},
		})
		c.ExpectErrorFor(t, srcSeq, cmdLoadedSources, false)

		c.Disconnect(t, false)
	})
}

type minimalInitHandler struct {
	server.UnimplementedHandler
}

func (minimalInitHandler) Initialize(_ context.Context, _ *server.Session, _ *dap.InitializeRequest) (*dap.InitializeResponse, error) {
	return &dap.InitializeResponse{}, nil
}
