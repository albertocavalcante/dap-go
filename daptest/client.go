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
	"time"

	"github.com/albertocavalcante/dap-go/server"
	"github.com/google/go-dap"
)

// DefaultTimeout bounds individual Read/Write operations on connections that
// support deadlines so deadlocked tests fail promptly with a clear message.
const DefaultTimeout = 10 * time.Second

// Client is a synchronous DAP test client speaking over a connection or pipe.
type Client struct {
	conn          io.ReadWriteCloser
	reader        *bufio.Reader
	seq           int
	lastServerSeq int
	timeout       time.Duration
}

// NewClient wraps an existing ReadWriteCloser (e.g. net.Conn or net.Pipe).
func NewClient(conn io.ReadWriteCloser) *Client {
	return &Client{
		conn:    conn,
		reader:  bufio.NewReader(conn),
		seq:     1,
		timeout: DefaultTimeout,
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
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("dap server exited with error: %v", err)
			}
		case <-time.After(DefaultTimeout):
			t.Errorf("dap server did not exit within %v during cleanup", DefaultTimeout)
		}
	})

	return NewClient(clientConn)
}

// Close closes the underlying connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) applyDeadline() {
	if c.timeout <= 0 {
		return
	}
	if d, ok := c.conn.(interface{ SetDeadline(time.Time) error }); ok {
		_ = d.SetDeadline(time.Now().Add(c.timeout))
	}
}

// Send stamps Type="request" and a monotonic Seq on req and writes it.
func (c *Client) Send(t *testing.T, req dap.RequestMessage) int {
	t.Helper()
	c.applyDeadline()
	r := req.GetRequest()
	r.Type = "request"
	r.Seq = c.seq
	c.seq++
	if err := dap.WriteProtocolMessage(c.conn, req); err != nil {
		t.Fatalf("daptest.Send(%s): %v", r.Command, err)
	}
	return r.Seq
}

// ReadMessage reads the next DAP message and checks monotonic server seq invariants.
func (c *Client) ReadMessage(t *testing.T) dap.Message {
	t.Helper()
	c.applyDeadline()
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

func expectSuccessResponse[T dap.ResponseMessage](t *testing.T, c *Client, reqSeq int, command string) T {
	t.Helper()
	resp := ExpectType[T](t, c)
	base := resp.GetResponse()
	if base.RequestSeq != reqSeq {
		t.Fatalf("daptest: %s response RequestSeq = %d, want %d", command, base.RequestSeq, reqSeq)
	}
	if base.Command != command {
		t.Fatalf("daptest: response Command = %q, want %q", base.Command, command)
	}
	if !base.Success {
		t.Fatalf("daptest: %s response Success = false (message=%q)", command, base.Message)
	}
	return resp
}

// Initialize sends an initialize request and returns the correlated InitializeResponse.
func (c *Client) Initialize(t *testing.T) *dap.InitializeResponse {
	t.Helper()
	seq := c.Send(t, &dap.InitializeRequest{
		Request: dap.Request{Command: "initialize"},
		Arguments: dap.InitializeRequestArguments{
			AdapterID:       "daptest",
			LinesStartAt1:   true,
			ColumnsStartAt1: true,
			PathFormat:      "path",
		},
	})
	return expectSuccessResponse[*dap.InitializeResponse](t, c, seq, "initialize")
}

// Launch sends a launch request with raw JSON arguments map.
func (c *Client) Launch(t *testing.T, args map[string]any) *dap.LaunchResponse {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal launch args: %v", err)
	}
	seq := c.Send(t, &dap.LaunchRequest{
		Request:   dap.Request{Command: "launch"},
		Arguments: raw,
	})
	return expectSuccessResponse[*dap.LaunchResponse](t, c, seq, "launch")
}

// ConfigurationDone sends a configurationDone request.
func (c *Client) ConfigurationDone(t *testing.T) *dap.ConfigurationDoneResponse {
	t.Helper()
	seq := c.Send(t, &dap.ConfigurationDoneRequest{
		Request: dap.Request{Command: "configurationDone"},
	})
	return expectSuccessResponse[*dap.ConfigurationDoneResponse](t, c, seq, "configurationDone")
}

// SetBreakpoints sends a setBreakpoints request for sourcePath.
func (c *Client) SetBreakpoints(t *testing.T, sourcePath string, bps ...dap.SourceBreakpoint) *dap.SetBreakpointsResponse {
	t.Helper()
	seq := c.Send(t, &dap.SetBreakpointsRequest{
		Request: dap.Request{Command: "setBreakpoints"},
		Arguments: dap.SetBreakpointsArguments{
			Source:      dap.Source{Path: sourcePath},
			Breakpoints: bps,
		},
	})
	return expectSuccessResponse[*dap.SetBreakpointsResponse](t, c, seq, "setBreakpoints")
}

// Threads sends a threads request.
func (c *Client) Threads(t *testing.T) *dap.ThreadsResponse {
	t.Helper()
	seq := c.Send(t, &dap.ThreadsRequest{Request: dap.Request{Command: "threads"}})
	return expectSuccessResponse[*dap.ThreadsResponse](t, c, seq, "threads")
}

// StackTrace sends a stackTrace request for threadID.
func (c *Client) StackTrace(t *testing.T, threadID int) *dap.StackTraceResponse {
	t.Helper()
	seq := c.Send(t, &dap.StackTraceRequest{
		Request:   dap.Request{Command: "stackTrace"},
		Arguments: dap.StackTraceArguments{ThreadId: threadID},
	})
	return expectSuccessResponse[*dap.StackTraceResponse](t, c, seq, "stackTrace")
}

// Scopes sends a scopes request for frameID.
func (c *Client) Scopes(t *testing.T, frameID int) *dap.ScopesResponse {
	t.Helper()
	seq := c.Send(t, &dap.ScopesRequest{
		Request:   dap.Request{Command: "scopes"},
		Arguments: dap.ScopesArguments{FrameId: frameID},
	})
	return expectSuccessResponse[*dap.ScopesResponse](t, c, seq, "scopes")
}

// Variables sends a variables request for ref with optional paging.
func (c *Client) Variables(t *testing.T, ref, start, count int) *dap.VariablesResponse {
	t.Helper()
	seq := c.Send(t, &dap.VariablesRequest{
		Request: dap.Request{Command: "variables"},
		Arguments: dap.VariablesArguments{
			VariablesReference: ref,
			Start:              start,
			Count:              count,
		},
	})
	return expectSuccessResponse[*dap.VariablesResponse](t, c, seq, "variables")
}

// Evaluate sends an evaluate request and expects a successful correlated EvaluateResponse.
func (c *Client) Evaluate(t *testing.T, expr string, frameID int, evalContext string) *dap.EvaluateResponse {
	t.Helper()
	seq := c.Send(t, &dap.EvaluateRequest{
		Request: dap.Request{Command: "evaluate"},
		Arguments: dap.EvaluateArguments{
			Expression: expr,
			FrameId:    frameID,
			Context:    evalContext,
		},
	})
	return expectSuccessResponse[*dap.EvaluateResponse](t, c, seq, "evaluate")
}

// EvaluateError sends an evaluate request and expects a correlated ErrorResponse with wantShowUser.
func (c *Client) EvaluateError(t *testing.T, expr string, frameID int, evalContext string, wantShowUser bool) *dap.ErrorResponse {
	t.Helper()
	seq := c.Send(t, &dap.EvaluateRequest{
		Request: dap.Request{Command: "evaluate"},
		Arguments: dap.EvaluateArguments{
			Expression: expr,
			FrameId:    frameID,
			Context:    evalContext,
		},
	})
	return c.ExpectErrorFor(t, seq, "evaluate", wantShowUser)
}

// Continue sends a continue request for threadID.
func (c *Client) Continue(t *testing.T, threadID int) *dap.ContinueResponse {
	t.Helper()
	seq := c.Send(t, &dap.ContinueRequest{
		Request:   dap.Request{Command: "continue"},
		Arguments: dap.ContinueArguments{ThreadId: threadID},
	})
	return expectSuccessResponse[*dap.ContinueResponse](t, c, seq, "continue")
}

// Next sends a next (step over) request for threadID.
func (c *Client) Next(t *testing.T, threadID int) *dap.NextResponse {
	t.Helper()
	seq := c.Send(t, &dap.NextRequest{
		Request:   dap.Request{Command: "next"},
		Arguments: dap.NextArguments{ThreadId: threadID},
	})
	return expectSuccessResponse[*dap.NextResponse](t, c, seq, "next")
}

// StepIn sends a stepIn request for threadID.
func (c *Client) StepIn(t *testing.T, threadID int) *dap.StepInResponse {
	t.Helper()
	seq := c.Send(t, &dap.StepInRequest{
		Request:   dap.Request{Command: "stepIn"},
		Arguments: dap.StepInArguments{ThreadId: threadID},
	})
	return expectSuccessResponse[*dap.StepInResponse](t, c, seq, "stepIn")
}

// StepOut sends a stepOut request for threadID.
func (c *Client) StepOut(t *testing.T, threadID int) *dap.StepOutResponse {
	t.Helper()
	seq := c.Send(t, &dap.StepOutRequest{
		Request:   dap.Request{Command: "stepOut"},
		Arguments: dap.StepOutArguments{ThreadId: threadID},
	})
	return expectSuccessResponse[*dap.StepOutResponse](t, c, seq, "stepOut")
}

// Source sends a source request for a virtual sourceReference.
func (c *Client) Source(t *testing.T, sourceRef int) *dap.SourceResponse {
	t.Helper()
	seq := c.Send(t, &dap.SourceRequest{
		Request:   dap.Request{Command: "source"},
		Arguments: dap.SourceArguments{SourceReference: sourceRef},
	})
	return expectSuccessResponse[*dap.SourceResponse](t, c, seq, "source")
}

// Disconnect sends a disconnect request.
func (c *Client) Disconnect(t *testing.T, terminateDebuggee bool) *dap.DisconnectResponse {
	t.Helper()
	seq := c.Send(t, &dap.DisconnectRequest{
		Request:   dap.Request{Command: "disconnect"},
		Arguments: &dap.DisconnectArguments{TerminateDebuggee: terminateDebuggee},
	})
	return expectSuccessResponse[*dap.DisconnectResponse](t, c, seq, "disconnect")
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
	if er.Success {
		t.Fatalf("daptest: ErrorResponse Success = true: %#v", er)
	}
	if er.Body.Error == nil {
		t.Fatalf("daptest: ErrorResponse missing Body.Error: %#v", er)
	}
	if er.Body.Error.ShowUser != wantShowUser {
		t.Fatalf("daptest: ErrorResponse ShowUser = %v, want %v (msg=%q)",
			er.Body.Error.ShowUser, wantShowUser, er.Message)
	}
	return er
}

// ExpectErrorFor reads an ErrorResponse and asserts RequestSeq, Command, Success=false, and ShowUser.
func (c *Client) ExpectErrorFor(t *testing.T, reqSeq int, command string, wantShowUser bool) *dap.ErrorResponse {
	t.Helper()
	er := c.ExpectError(t, wantShowUser)
	if er.RequestSeq != reqSeq {
		t.Fatalf("daptest: ErrorResponse RequestSeq = %d, want %d", er.RequestSeq, reqSeq)
	}
	if er.Command != command {
		t.Fatalf("daptest: ErrorResponse Command = %q, want %q", er.Command, command)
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
