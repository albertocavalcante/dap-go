package server

import (
	"context"

	"github.com/google/go-dap"
)

// Handler defines typed methods for Debug Adapter Protocol requests.
// Embed UnimplementedHandler to implement only the commands your adapter supports.
//
// Implementations only need to populate the response Body (and any custom fields);
// the server stamps Type, Seq, RequestSeq, Command, and Success automatically.
type Handler interface {
	Initialize(ctx context.Context, sess *Session, req *dap.InitializeRequest) (*dap.InitializeResponse, error)
	Launch(ctx context.Context, sess *Session, req *dap.LaunchRequest) (*dap.LaunchResponse, error)
	Attach(ctx context.Context, sess *Session, req *dap.AttachRequest) (*dap.AttachResponse, error)
	ConfigurationDone(ctx context.Context, sess *Session, req *dap.ConfigurationDoneRequest) (*dap.ConfigurationDoneResponse, error)
	SetBreakpoints(ctx context.Context, sess *Session, req *dap.SetBreakpointsRequest) (*dap.SetBreakpointsResponse, error)
	SetFunctionBreakpoints(ctx context.Context, sess *Session, req *dap.SetFunctionBreakpointsRequest) (*dap.SetFunctionBreakpointsResponse, error)
	SetExceptionBreakpoints(ctx context.Context, sess *Session, req *dap.SetExceptionBreakpointsRequest) (*dap.SetExceptionBreakpointsResponse, error)
	Threads(ctx context.Context, sess *Session, req *dap.ThreadsRequest) (*dap.ThreadsResponse, error)
	StackTrace(ctx context.Context, sess *Session, req *dap.StackTraceRequest) (*dap.StackTraceResponse, error)
	Scopes(ctx context.Context, sess *Session, req *dap.ScopesRequest) (*dap.ScopesResponse, error)
	Variables(ctx context.Context, sess *Session, req *dap.VariablesRequest) (*dap.VariablesResponse, error)
	SetVariable(ctx context.Context, sess *Session, req *dap.SetVariableRequest) (*dap.SetVariableResponse, error)
	Continue(ctx context.Context, sess *Session, req *dap.ContinueRequest) (*dap.ContinueResponse, error)
	Next(ctx context.Context, sess *Session, req *dap.NextRequest) (*dap.NextResponse, error)
	StepIn(ctx context.Context, sess *Session, req *dap.StepInRequest) (*dap.StepInResponse, error)
	StepOut(ctx context.Context, sess *Session, req *dap.StepOutRequest) (*dap.StepOutResponse, error)
	Pause(ctx context.Context, sess *Session, req *dap.PauseRequest) (*dap.PauseResponse, error)
	Evaluate(ctx context.Context, sess *Session, req *dap.EvaluateRequest) (*dap.EvaluateResponse, error)
	Source(ctx context.Context, sess *Session, req *dap.SourceRequest) (*dap.SourceResponse, error)
	Disconnect(ctx context.Context, sess *Session, req *dap.DisconnectRequest) (*dap.DisconnectResponse, error)
	Terminate(ctx context.Context, sess *Session, req *dap.TerminateRequest) (*dap.TerminateResponse, error)
}

// ExceptionInfoHandler may optionally be implemented by a Handler to accept
// DAP exceptionInfo requests with a typed signature instead of FallbackHandler.
// Handlers that do not implement this interface continue to fall back to
// FallbackHandler (if implemented) or return MethodNotSupported.
type ExceptionInfoHandler interface {
	ExceptionInfo(ctx context.Context, sess *Session, req *dap.ExceptionInfoRequest) (*dap.ExceptionInfoResponse, error)
}

// LoadedSourcesHandler may optionally be implemented by a Handler to accept
// DAP loadedSources requests with a typed signature instead of FallbackHandler.
// Handlers that do not implement this interface continue to fall back to
// FallbackHandler (if implemented) or return MethodNotSupported.
type LoadedSourcesHandler interface {
	LoadedSources(ctx context.Context, sess *Session, req *dap.LoadedSourcesRequest) (*dap.LoadedSourcesResponse, error)
}

// FallbackHandler may optionally be implemented by a Handler to accept DAP
// requests beyond the typed Handler methods (such as completions, restart,
// or cancel).
type FallbackHandler interface {
	HandleRequest(ctx context.Context, sess *Session, req dap.RequestMessage) (dap.ResponseMessage, error)
}

// UnimplementedHandler returns MethodNotSupported for every request except
// Disconnect (which succeeds cleanly by default). Embed it in concrete handlers
// for forward compatibility.
type UnimplementedHandler struct{}

func (UnimplementedHandler) Initialize(_ context.Context, _ *Session, req *dap.InitializeRequest) (*dap.InitializeResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Launch(_ context.Context, _ *Session, req *dap.LaunchRequest) (*dap.LaunchResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Attach(_ context.Context, _ *Session, req *dap.AttachRequest) (*dap.AttachResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) ConfigurationDone(_ context.Context, _ *Session, _ *dap.ConfigurationDoneRequest) (*dap.ConfigurationDoneResponse, error) {
	return &dap.ConfigurationDoneResponse{}, nil
}

func (UnimplementedHandler) SetBreakpoints(_ context.Context, _ *Session, req *dap.SetBreakpointsRequest) (*dap.SetBreakpointsResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) SetFunctionBreakpoints(_ context.Context, _ *Session, req *dap.SetFunctionBreakpointsRequest) (*dap.SetFunctionBreakpointsResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) SetExceptionBreakpoints(_ context.Context, _ *Session, _ *dap.SetExceptionBreakpointsRequest) (*dap.SetExceptionBreakpointsResponse, error) {
	return &dap.SetExceptionBreakpointsResponse{}, nil
}

func (UnimplementedHandler) Threads(_ context.Context, _ *Session, req *dap.ThreadsRequest) (*dap.ThreadsResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) StackTrace(_ context.Context, _ *Session, req *dap.StackTraceRequest) (*dap.StackTraceResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Scopes(_ context.Context, _ *Session, req *dap.ScopesRequest) (*dap.ScopesResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Variables(_ context.Context, _ *Session, req *dap.VariablesRequest) (*dap.VariablesResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) SetVariable(_ context.Context, _ *Session, req *dap.SetVariableRequest) (*dap.SetVariableResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Continue(_ context.Context, _ *Session, req *dap.ContinueRequest) (*dap.ContinueResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Next(_ context.Context, _ *Session, req *dap.NextRequest) (*dap.NextResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) StepIn(_ context.Context, _ *Session, req *dap.StepInRequest) (*dap.StepInResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) StepOut(_ context.Context, _ *Session, req *dap.StepOutRequest) (*dap.StepOutResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Pause(_ context.Context, _ *Session, req *dap.PauseRequest) (*dap.PauseResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Evaluate(_ context.Context, _ *Session, req *dap.EvaluateRequest) (*dap.EvaluateResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Source(_ context.Context, _ *Session, req *dap.SourceRequest) (*dap.SourceResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

func (UnimplementedHandler) Disconnect(_ context.Context, _ *Session, _ *dap.DisconnectRequest) (*dap.DisconnectResponse, error) {
	return &dap.DisconnectResponse{}, nil
}

func (UnimplementedHandler) Terminate(_ context.Context, _ *Session, req *dap.TerminateRequest) (*dap.TerminateResponse, error) {
	return nil, MethodNotSupported(req.Command)
}

// Dispatch routes a decoded DAP RequestMessage to the corresponding Handler method.
func Dispatch(ctx context.Context, sess *Session, h Handler, msg dap.RequestMessage) (dap.ResponseMessage, error) {
	switch req := msg.(type) {
	case *dap.InitializeRequest:
		return h.Initialize(ctx, sess, req)
	case *dap.LaunchRequest:
		return h.Launch(ctx, sess, req)
	case *dap.AttachRequest:
		return h.Attach(ctx, sess, req)
	case *dap.ConfigurationDoneRequest:
		return h.ConfigurationDone(ctx, sess, req)
	case *dap.SetBreakpointsRequest:
		return h.SetBreakpoints(ctx, sess, req)
	case *dap.SetFunctionBreakpointsRequest:
		return h.SetFunctionBreakpoints(ctx, sess, req)
	case *dap.SetExceptionBreakpointsRequest:
		return h.SetExceptionBreakpoints(ctx, sess, req)
	case *dap.ThreadsRequest:
		return h.Threads(ctx, sess, req)
	case *dap.StackTraceRequest:
		return h.StackTrace(ctx, sess, req)
	case *dap.ScopesRequest:
		return h.Scopes(ctx, sess, req)
	case *dap.VariablesRequest:
		return h.Variables(ctx, sess, req)
	case *dap.SetVariableRequest:
		return h.SetVariable(ctx, sess, req)
	case *dap.ContinueRequest:
		return h.Continue(ctx, sess, req)
	case *dap.NextRequest:
		return h.Next(ctx, sess, req)
	case *dap.StepInRequest:
		return h.StepIn(ctx, sess, req)
	case *dap.StepOutRequest:
		return h.StepOut(ctx, sess, req)
	case *dap.PauseRequest:
		return h.Pause(ctx, sess, req)
	case *dap.EvaluateRequest:
		return h.Evaluate(ctx, sess, req)
	case *dap.SourceRequest:
		return h.Source(ctx, sess, req)
	case *dap.DisconnectRequest:
		return h.Disconnect(ctx, sess, req)
	case *dap.TerminateRequest:
		return h.Terminate(ctx, sess, req)
	case *dap.ExceptionInfoRequest:
		if eh, ok := h.(ExceptionInfoHandler); ok {
			return eh.ExceptionInfo(ctx, sess, req)
		}
		return dispatchFallback(ctx, sess, h, msg)
	case *dap.LoadedSourcesRequest:
		if lh, ok := h.(LoadedSourcesHandler); ok {
			return lh.LoadedSources(ctx, sess, req)
		}
		return dispatchFallback(ctx, sess, h, msg)
	default:
		return dispatchFallback(ctx, sess, h, msg)
	}
}

func dispatchFallback(ctx context.Context, sess *Session, h Handler, msg dap.RequestMessage) (dap.ResponseMessage, error) {
	if fb, ok := h.(FallbackHandler); ok {
		return fb.HandleRequest(ctx, sess, msg)
	}
	return nil, MethodNotSupported(msg.GetRequest().Command)
}
