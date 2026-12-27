// Package daptest provides a synchronous in-process Debug Adapter Protocol
// (DAP) test client modeled on Delve's service/dap/daptest, usable by any Go
// DAP server under `go test -race`.
package daptest

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"testing"

	"github.com/albertocavalcante/dap-go/server"
	"github.com/google/go-dap"
)

// Client is a synchronous DAP test client speaking over a connection or pipe.
type Client struct {
	conn          io.ReadWriteCloser
	reader        *bufio.Reader
	seq           int
	lastServerSeq int
}

// NewClient wraps an existing ReadWriteCloser (e.g. net.Conn or net.Pipe).
func NewClient(conn io.ReadWriteCloser) *Client {
	return &Client{
		conn:   conn,
		reader: bufio.NewReader(conn),
		seq:    1,
	}
}

// Dial connects to a TCP DAP server listening at addr.
func Dial(t *testing.T, addr string) *Client {
	t.Helper()
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("daptest.Dial(%q): %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return NewClient(conn)
}

// StartPipe starts h in a background goroutine over an in-memory net.Pipe and
// returns a connected Client. Cleanup closes the pipe and waits for the server
// goroutine to exit cleanly.
func StartPipe(t *testing.T, h server.Handler) *Client {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() {
		done <- server.ServeConn(ctx, serverConn, h)
	}()

	t.Cleanup(func() {
		cancel()
		_ = clientConn.Close()
		_ = serverConn.Close()
		if err := <-done; err != nil {
			t.Errorf("dap server exited with error: %v", err)
		}
	})

	return NewClient(clientConn)
}

// Close closes the underlying connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// Send stamps Type="request" and a monotonic Seq on req and writes it.
func (c *Client) Send(t *testing.T, req dap.RequestMessage) int {
	t.Helper()
	r := req.GetRequest()
	r.Type = "request"
	r.Seq = c.seq
	c.seq++
	if err := dap.WriteProtocolMessage(c.conn, req); err != nil {
		t.Fatalf("daptest.Send(%s): %v", r.Command, err)
	}
	return r.Seq
}

// ReadMessage reads the next DAP message and checks seq invariants.
func (c *Client) ReadMessage(t *testing.T) dap.Message {
	t.Helper()
	msg, err := dap.ReadProtocolMessage(c.reader)
	if err != nil {
		t.Fatalf("daptest.ReadMessage: %v", err)
	}
	if msg.GetSeq() <= 0 {
		t.Fatalf("daptest: received message with non-positive seq %d: %#v", msg.GetSeq(), msg)
	}
	if msg.GetSeq() <= c.lastServerSeq {
		t.Fatalf("daptest: non-monotonic server seq %d after %d: %#v", msg.GetSeq(), c.lastServerSeq, msg)
	}
	c.lastServerSeq = msg.GetSeq()
	return msg
}

// Initialize sends an initialize request and returns the InitializeResponse.
func (c *Client) Initialize(t *testing.T) *dap.InitializeResponse {
	t.Helper()
	c.Send(t, &dap.InitializeRequest{
		Request: dap.Request{Command: "initialize"},
		Arguments: dap.InitializeRequestArguments{
			AdapterID:       "daptest",
			LinesStartAt1:   true,
			ColumnsStartAt1: true,
			PathFormat:      "path",
		},
	})
	return ExpectType[*dap.InitializeResponse](t, c)
}

// Launch sends a launch request with raw JSON arguments map.
func (c *Client) Launch(t *testing.T, args map[string]any) *dap.LaunchResponse {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal launch args: %v", err)
	}
	c.Send(t, &dap.LaunchRequest{
		Request:   dap.Request{Command: "launch"},
		Arguments: raw,
	})
	return ExpectType[*dap.LaunchResponse](t, c)
}

// ConfigurationDone sends a configurationDone request.
func (c *Client) ConfigurationDone(t *testing.T) *dap.ConfigurationDoneResponse {
	t.Helper()
	c.Send(t, &dap.ConfigurationDoneRequest{
		Request: dap.Request{Command: "configurationDone"},
	})
	return ExpectType[*dap.ConfigurationDoneResponse](t, c)
}

// SetBreakpoints sends a setBreakpoints request for sourcePath.
func (c *Client) SetBreakpoints(t *testing.T, sourcePath string, bps ...dap.SourceBreakpoint) *dap.SetBreakpointsResponse {
	t.Helper()
	c.Send(t, &dap.SetBreakpointsRequest{
		Request: dap.Request{Command: "setBreakpoints"},
		Arguments: dap.SetBreakpointsArguments{
			Source:      dap.Source{Path: sourcePath},
			Breakpoints: bps,
		},
	})
	return ExpectType[*dap.SetBreakpointsResponse](t, c)
}

// Threads sends a threads request.
func (c *Client) Threads(t *testing.T) *dap.ThreadsResponse {
	t.Helper()
	c.Send(t, &dap.ThreadsRequest{Request: dap.Request{Command: "threads"}})
	return ExpectType[*dap.ThreadsResponse](t, c)
}

// StackTrace sends a stackTrace request for threadID.
func (c *Client) StackTrace(t *testing.T, threadID int) *dap.StackTraceResponse {
	t.Helper()
	c.Send(t, &dap.StackTraceRequest{
		Request:   dap.Request{Command: "stackTrace"},
		Arguments: dap.StackTraceArguments{ThreadId: threadID},
	})
	return ExpectType[*dap.StackTraceResponse](t, c)
}

// Scopes sends a scopes request for frameID.
func (c *Client) Scopes(t *testing.T, frameID int) *dap.ScopesResponse {
	t.Helper()
	c.Send(t, &dap.ScopesRequest{
		Request:   dap.Request{Command: "scopes"},
		Arguments: dap.ScopesArguments{FrameId: frameID},
	})
	return ExpectType[*dap.ScopesResponse](t, c)
}

// Variables sends a variables request for ref with optional paging.
func (c *Client) Variables(t *testing.T, ref, start, count int) *dap.VariablesResponse {
	t.Helper()
	c.Send(t, &dap.VariablesRequest{
		Request: dap.Request{Command: "variables"},
		Arguments: dap.VariablesArguments{
			VariablesReference: ref,
			Start:              start,
			Count:              count,
		},
	})
	return ExpectType[*dap.VariablesResponse](t, c)
}

// Evaluate sends an evaluate request and expects a successful EvaluateResponse.
func (c *Client) Evaluate(t *testing.T, expr string, frameID int, evalContext string) *dap.EvaluateResponse {
	t.Helper()
	c.Send(t, &dap.EvaluateRequest{
		Request: dap.Request{Command: "evaluate"},
		Arguments: dap.EvaluateArguments{
			Expression: expr,
			FrameId:    frameID,
			Context:    evalContext,
		},
	})
	return ExpectType[*dap.EvaluateResponse](t, c)
}

// EvaluateError sends an evaluate request and expects an ErrorResponse with wantShowUser.
func (c *Client) EvaluateError(t *testing.T, expr string, frameID int, evalContext string, wantShowUser bool) *dap.ErrorResponse {
	t.Helper()
	c.Send(t, &dap.EvaluateRequest{
		Request: dap.Request{Command: "evaluate"},
		Arguments: dap.EvaluateArguments{
			Expression: expr,
			FrameId:    frameID,
			Context:    evalContext,
		},
	})
	return c.ExpectError(t, wantShowUser)
}

// Continue sends a continue request for threadID.
func (c *Client) Continue(t *testing.T, threadID int) *dap.ContinueResponse {
	t.Helper()
	c.Send(t, &dap.ContinueRequest{
		Request:   dap.Request{Command: "continue"},
		Arguments: dap.ContinueArguments{ThreadId: threadID},
	})
	return ExpectType[*dap.ContinueResponse](t, c)
}

// Next sends a next (step over) request for threadID.
func (c *Client) Next(t *testing.T, threadID int) *dap.NextResponse {
	t.Helper()
	c.Send(t, &dap.NextRequest{
		Request:   dap.Request{Command: "next"},
		Arguments: dap.NextArguments{ThreadId: threadID},
	})
	return ExpectType[*dap.NextResponse](t, c)
}

// StepIn sends a stepIn request for threadID.
func (c *Client) StepIn(t *testing.T, threadID int) *dap.StepInResponse {
	t.Helper()
	c.Send(t, &dap.StepInRequest{
		Request:   dap.Request{Command: "stepIn"},
		Arguments: dap.StepInArguments{ThreadId: threadID},
	})
	return ExpectType[*dap.StepInResponse](t, c)
}

// StepOut sends a stepOut request for threadID.
func (c *Client) StepOut(t *testing.T, threadID int) *dap.StepOutResponse {
	t.Helper()
	c.Send(t, &dap.StepOutRequest{
		Request:   dap.Request{Command: "stepOut"},
		Arguments: dap.StepOutArguments{ThreadId: threadID},
	})
	return ExpectType[*dap.StepOutResponse](t, c)
}

// Source sends a source request for a virtual sourceReference.
func (c *Client) Source(t *testing.T, sourceRef int) *dap.SourceResponse {
	t.Helper()
	c.Send(t, &dap.SourceRequest{
		Request:   dap.Request{Command: "source"},
		Arguments: dap.SourceArguments{SourceReference: sourceRef},
	})
	return ExpectType[*dap.SourceResponse](t, c)
}

// Disconnect sends a disconnect request.
func (c *Client) Disconnect(t *testing.T, terminateDebuggee bool) *dap.DisconnectResponse {
	t.Helper()
	c.Send(t, &dap.DisconnectRequest{
		Request:   dap.Request{Command: "disconnect"},
		Arguments: &dap.DisconnectArguments{TerminateDebuggee: terminateDebuggee},
	})
	return ExpectType[*dap.DisconnectResponse](t, c)
}

// ExpectType reads the next message and asserts that it has concrete type T.
func ExpectType[T dap.Message](t *testing.T, c *Client) T {
	t.Helper()
	msg := c.ReadMessage(t)
	typed, ok := msg.(T)
	if !ok {
		var zero T
		t.Fatalf("daptest: got %T (%#v), want %T", msg, msg, zero)
	}
	return typed
}

// ExpectInitialized reads and asserts an InitializedEvent.
func (c *Client) ExpectInitialized(t *testing.T) *dap.InitializedEvent {
	t.Helper()
	return ExpectType[*dap.InitializedEvent](t, c)
}

// ExpectStopped reads and asserts a StoppedEvent.
func (c *Client) ExpectStopped(t *testing.T) *dap.StoppedEvent {
	t.Helper()
	return ExpectType[*dap.StoppedEvent](t, c)
}

// ExpectOutput reads and asserts an OutputEvent.
func (c *Client) ExpectOutput(t *testing.T) *dap.OutputEvent {
	t.Helper()
	return ExpectType[*dap.OutputEvent](t, c)
}

// ExpectExited reads and asserts an ExitedEvent.
func (c *Client) ExpectExited(t *testing.T) *dap.ExitedEvent {
	t.Helper()
	return ExpectType[*dap.ExitedEvent](t, c)
}

// ExpectTerminated reads and asserts a TerminatedEvent.
func (c *Client) ExpectTerminated(t *testing.T) *dap.TerminatedEvent {
	t.Helper()
	return ExpectType[*dap.TerminatedEvent](t, c)
}

// ExpectError reads an ErrorResponse and asserts its ShowUser flag.
func (c *Client) ExpectError(t *testing.T, wantShowUser bool) *dap.ErrorResponse {
	t.Helper()
	er := ExpectType[*dap.ErrorResponse](t, c)
	if er.Body.Error == nil {
		t.Fatalf("daptest: ErrorResponse missing Body.Error: %#v", er)
	}
	if er.Body.Error.ShowUser != wantShowUser {
		t.Fatalf("daptest: ErrorResponse ShowUser = %v, want %v (msg=%q)",
			er.Body.Error.ShowUser, wantShowUser, er.Body.Error.Format)
	}
	return er
}

// DrainUntilStopped collects any OutputEvents or ContinuedEvents until a
// StoppedEvent arrives, returning the stopped event and collected output text.
func (c *Client) DrainUntilStopped(t *testing.T) (*dap.StoppedEvent, []dap.OutputEventBody) {
	t.Helper()
	var outputs []dap.OutputEventBody
	for {
		msg := c.ReadMessage(t)
		switch ev := msg.(type) {
		case *dap.StoppedEvent:
			return ev, outputs
		case *dap.OutputEvent:
			outputs = append(outputs, ev.Body)
		case *dap.ContinuedEvent:
			// Ignore continued notifications while waiting for next stop.
		default:
			t.Fatalf("daptest.DrainUntilStopped: unexpected message %T (%#v)", msg, msg)
		}
	}
}

// DrainUntilTerminated collects OutputEvents and ExitedEvents until a
// TerminatedEvent arrives.
func (c *Client) DrainUntilTerminated(t *testing.T) (exitCode int, outputs []dap.OutputEventBody) {
	t.Helper()
	exitCode = -1
	for {
		msg := c.ReadMessage(t)
		switch ev := msg.(type) {
		case *dap.TerminatedEvent:
			return exitCode, outputs
		case *dap.ExitedEvent:
			exitCode = ev.Body.ExitCode
		case *dap.OutputEvent:
			outputs = append(outputs, ev.Body)
		case *dap.ContinuedEvent:
			// Ignore continued notifications while draining to termination.
		default:
			t.Fatalf("daptest.DrainUntilTerminated: unexpected message %T (%#v)", msg, msg)
		}
	}
}
