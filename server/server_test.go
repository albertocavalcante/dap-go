package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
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
