package proxy_test

import (
	"context"
	"net"
	"testing"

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

func TestBridgeForwardsAndInjectsOutput(t *testing.T) {
	clientSide, proxyClientSide := net.Pipe()
	proxyBackendSide, backendSide := net.Pipe()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	backendDone := make(chan error, 1)
	go func() {
		backendDone <- server.ServeConn(ctx, backendSide, echoHandler{})
	}()

	b := proxy.New(proxyClientSide, proxyBackendSide)
	bridgeDone := make(chan error, 1)
	go func() {
		bridgeDone <- b.Run(ctx, proxyClientSide, proxyBackendSide)
	}()

	c := daptest.NewClient(clientSide)
	t.Cleanup(func() {
		cancel()
		_ = clientSide.Close()
		_ = proxyClientSide.Close()
		_ = proxyBackendSide.Close()
		_ = backendSide.Close()
		if err := <-bridgeDone; err != nil && ctx.Err() == nil {
			t.Errorf("bridge exited with error: %v", err)
		}
		if err := <-backendDone; err != nil && ctx.Err() == nil {
			t.Errorf("backend exited with error: %v", err)
		}
	})

	resp := c.Initialize(t)
	if !resp.Body.SupportsConfigurationDoneRequest {
		t.Fatal("expected proxied capabilities")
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
}
