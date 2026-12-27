package server_test

import (
	"context"
	"net"
	"testing"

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

func (h *stubHandler) Evaluate(_ context.Context, _ *server.Session, req *dap.EvaluateRequest) (*dap.EvaluateResponse, error) {
	if req.Arguments.Expression == "missing" {
		return nil, server.SilentError(server.ErrEvalFailed, "undefined: missing")
	}
	return &dap.EvaluateResponse{
		Body: dap.EvaluateResponseBody{
			Result: "42",
			Type:   "int",
		},
	}, nil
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

func TestServerOverPipe(t *testing.T) {
	c := daptest.StartPipe(t, &stubHandler{})

	initResp := c.Initialize(t)
	if !initResp.Body.SupportsConfigurationDoneRequest {
		t.Fatal("expected SupportsConfigurationDoneRequest=true")
	}

	// Drain the async InitializedEvent (may arrive before or after configDone).
	msg := c.ReadMessage(t)
	if _, ok := msg.(*dap.InitializedEvent); !ok {
		t.Fatalf("expected InitializedEvent, got %T", msg)
	}

	c.ConfigurationDone(t)

	ev := c.Evaluate(t, "answer", 0, "repl")
	if ev.Body.Result != "42" {
		t.Fatalf("Evaluate = %q, want 42", ev.Body.Result)
	}

	// Hover miss should return ShowUser=false.
	c.EvaluateError(t, "missing", 0, "hover", false)

	// Unimplemented request returns ShowUser=false MethodNotSupported.
	c.Send(t, &dap.PauseRequest{Request: dap.Request{Command: "pause"}})
	c.ExpectError(t, false)

	c.Disconnect(t, true)
}

func TestListenAndServeTCP(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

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
	c.Disconnect(t, false)

	if err := <-done; err != nil {
		t.Fatalf("ListenAndServe returned error: %v", err)
	}
}
