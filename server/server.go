// Package server implements a transport-agnostic Debug Adapter Protocol (DAP)
// server runtime with typed request dispatch, thread-safe sequence numbering,
// pure lifecycle state transitions, and idempotent teardown.
package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"

	"github.com/google/go-dap"
)

// Session represents one active DAP client connection and provides thread-safe
// event emission with monotonic sequence numbers.
type Session struct {
	writeMu   sync.Mutex
	writer    io.Writer
	seq       int
	deferred  []func()
	closeOnce sync.Once
	closeFn   func() error
	done      chan struct{}
}

func newSession(w io.Writer, closeFn func() error) *Session {
	return &Session{
		writer:  w,
		closeFn: closeFn,
		done:    make(chan struct{}),
	}
}

// Defer schedules fn to run immediately after the current request's response
// has been written to the client. This guarantees deterministic response-before-event
// ordering (for example, InitializeResponse before InitializedEvent, or
// ContinueResponse before the next StoppedEvent).
func (s *Session) Defer(fn func()) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.deferred = append(s.deferred, fn)
}

func (s *Session) flushDeferred() {
	s.writeMu.Lock()
	fns := s.deferred
	s.deferred = nil
	s.writeMu.Unlock()

	for _, fn := range fns {
		fn()
	}
}

// Done is closed when the session terminates.
func (s *Session) Done() <-chan struct{} {
	return s.done
}

// Close idempotently closes the session and its underlying transport if any.
func (s *Session) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.done)
		if s.closeFn != nil {
			err = s.closeFn()
		}
	})
	return err
}

func (s *Session) writeMessage(msg dap.Message) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.seq++
	switch m := msg.(type) {
	case dap.ResponseMessage:
		r := m.GetResponse()
		r.Type = "response"
		r.Seq = s.seq
	case dap.EventMessage:
		e := m.GetEvent()
		e.Type = "event"
		e.Seq = s.seq
	case dap.RequestMessage:
		r := m.GetRequest()
		r.Type = "request"
		r.Seq = s.seq
	}
	return dap.WriteProtocolMessage(s.writer, msg)
}

// SendEvent stamps Type="event" and a monotonic Seq on ev and writes it to the client.
func (s *Session) SendEvent(ev dap.EventMessage) error {
	return s.writeMessage(ev)
}

// SendInitialized emits a DAP initialized event.
func (s *Session) SendInitialized() error {
	return s.SendEvent(&dap.InitializedEvent{
		Event: dap.Event{Event: "initialized"},
	})
}

// SendOutput emits a DAP output event (category is e.g. "console", "stdout", "stderr").
func (s *Session) SendOutput(category, output string) error {
	return s.SendEvent(&dap.OutputEvent{
		Event: dap.Event{Event: "output"},
		Body: dap.OutputEventBody{
			Category: category,
			Output:   output,
		},
	})
}

// SendStopped emits a DAP stopped event.
func (s *Session) SendStopped(body dap.StoppedEventBody) error {
	return s.SendEvent(&dap.StoppedEvent{
		Event: dap.Event{Event: "stopped"},
		Body:  body,
	})
}

// SendContinued emits a DAP continued event.
func (s *Session) SendContinued(threadID int, allContinued bool) error {
	return s.SendEvent(&dap.ContinuedEvent{
		Event: dap.Event{Event: "continued"},
		Body: dap.ContinuedEventBody{
			ThreadId:            threadID,
			AllThreadsContinued: allContinued,
		},
	})
}

// SendExited emits a DAP exited event with the debuggee's exit code.
func (s *Session) SendExited(exitCode int) error {
	return s.SendEvent(&dap.ExitedEvent{
		Event: dap.Event{Event: "exited"},
		Body:  dap.ExitedEventBody{ExitCode: exitCode},
	})
}

// SendTerminated emits a DAP terminated event.
func (s *Session) SendTerminated(restart json.RawMessage) error {
	return s.SendEvent(&dap.TerminatedEvent{
		Event: dap.Event{Event: "terminated"},
		Body:  dap.TerminatedEventBody{Restart: restart},
	})
}

// ServeStdio serves a single DAP session over os.Stdin and os.Stdout.
func ServeStdio(ctx context.Context, h Handler) error {
	return ServeStreams(ctx, os.Stdin, os.Stdout, h)
}

// ServeConn serves a single DAP session over rwc (such as a net.Conn or net.Pipe)
// and closes rwc when the session ends.
func ServeConn(ctx context.Context, rwc io.ReadWriteCloser, h Handler) error {
	return serve(ctx, rwc, rwc, rwc.Close, h)
}

// ServeStreams serves a single DAP session over arbitrary reader/writer streams.
func ServeStreams(ctx context.Context, r io.Reader, w io.Writer, h Handler) error {
	return serve(ctx, r, w, nil, h)
}

// ListenAndServe listens on addr (for example "127.0.0.1:0"), notifies onReady
// with the bound address if non-nil, accepts a single DAP client, and serves it
// using the Handler returned by newHandler.
func ListenAndServe(ctx context.Context, addr string, newHandler func() Handler, onReady func(net.Addr)) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()

	if onReady != nil {
		onReady(ln.Addr())
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	conn, err := ln.Accept()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return ServeConn(ctx, conn, newHandler())
}

func serve(ctx context.Context, r io.Reader, w io.Writer, closeFn func() error, h Handler) error {
	sess := newSession(w, closeFn)
	defer func() { _ = sess.Close() }()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case <-ctx.Done():
			_ = sess.Close()
		case <-sess.Done():
		}
	}()

	reader := bufio.NewReader(r)
	state := StateCreated

	for {
		msg, err := dap.ReadProtocolMessage(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}

		req, ok := msg.(dap.RequestMessage)
		if !ok {
			continue
		}

		baseReq := req.GetRequest()
		nextState, stateErr := Transition(state, baseReq.Command)
		if stateErr != nil {
			if writeErr := sess.writeMessage(ToErrorResponse(req, stateErr)); writeErr != nil {
				return writeErr
			}
			continue
		}

		resp, handleErr := Dispatch(ctx, sess, h, req)
		if handleErr != nil {
			if writeErr := sess.writeMessage(ToErrorResponse(req, handleErr)); writeErr != nil {
				return writeErr
			}
			continue
		}

		state = nextState
		if resp == nil {
			resp = &dap.Response{}
		}
		baseResp := resp.GetResponse()
		baseResp.RequestSeq = baseReq.Seq
		baseResp.Command = baseReq.Command
		baseResp.Success = true

		if writeErr := sess.writeMessage(resp); writeErr != nil {
			return writeErr
		}
		sess.flushDeferred()

		if state == StateClosed {
			return nil
		}
	}
}
