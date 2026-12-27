// Package server implements a transport-agnostic Debug Adapter Protocol (DAP)
// server runtime with typed request dispatch, thread-safe sequence numbering,
// pure lifecycle state transitions, and idempotent teardown.
//
// Handlers execute synchronously on the session dispatch loop and must return
// promptly (for example, by starting debuggee work in a goroutine). Use
// Session.Defer to schedule post-response events or background launches so
// responses are always written before causally related events.
package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/google/go-dap"
)

const (
	contentLengthHeader = "content-length:"
	maxFrameBytes       = 16 * 1024 * 1024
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

// Defer schedules fn to run immediately after the current request's successful
// response has been written to the client. If the handler returns an error,
// queued deferred callbacks are discarded and do not run.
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

func (s *Session) clearDeferred() {
	s.writeMu.Lock()
	s.deferred = nil
	s.writeMu.Unlock()
}

// Done is closed when the session terminates.
func (s *Session) Done() <-chan struct{} {
	return s.done
}

func (s *Session) isClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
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
// On context cancellation or Session.Close, ServeStreams returns promptly; note
// that an unclosable underlying io.Reader may remain blocked until its stream ends.
func ServeStreams(ctx context.Context, r io.Reader, w io.Writer, h Handler) error {
	return serve(ctx, r, w, nil, h)
}

// ListenAndServe listens on addr (for example "127.0.0.1:0"), notifies onReady
// with the bound address if non-nil, accepts a single DAP client, immediately
// closes the listener, and serves that client with newHandler().
func ListenAndServe(ctx context.Context, addr string, newHandler func() Handler, onReady func(net.Addr)) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = ln.Close()
	})

	if onReady != nil {
		onReady(ln.Addr())
	}

	conn, err := ln.Accept()
	stopCancel()
	_ = ln.Close()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return ServeConn(ctx, conn, newHandler())
}

type rawFrame struct {
	data []byte
	err  error
}

type baseHeader struct {
	Seq     int    `json:"seq"`
	Type    string `json:"type"`
	Command string `json:"command"`
}

func serve(ctx context.Context, r io.Reader, w io.Writer, closeFn func() error, h Handler) error {
	sess := newSession(w, closeFn)
	defer func() { _ = sess.Close() }()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stopCancel := context.AfterFunc(ctx, func() {
		_ = sess.Close()
	})
	defer stopCancel()

	frameCh := make(chan rawFrame, 1)
	go func() {
		defer close(frameCh)
		reader := bufio.NewReader(r)
		for {
			data, err := readRawFrame(reader)
			select {
			case frameCh <- rawFrame{data: data, err: err}:
			case <-sess.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	state := StateCreated

	for {
		var frame rawFrame
		select {
		case <-ctx.Done():
			return nil
		case <-sess.Done():
			return nil
		case f, ok := <-frameCh:
			if !ok {
				return nil
			}
			frame = f
		}

		if ctx.Err() != nil || sess.isClosed() {
			return nil
		}
		if frame.err != nil {
			if isExpectedShutdownErr(ctx, sess, frame.err) {
				return nil
			}
			return frame.err
		}

		var (
			closed bool
			err    error
		)
		state, closed, err = handleFrame(ctx, sess, h, state, frame.data)
		if err != nil {
			if isExpectedShutdownErr(ctx, sess, err) {
				return nil
			}
			return err
		}
		if closed {
			return nil
		}
	}
}

func handleFrame(ctx context.Context, sess *Session, h Handler, state State, data []byte) (State, bool, error) {
	msg, decodeErr := dap.DecodeProtocolMessage(data)
	if decodeErr != nil {
		var hdr baseHeader
		if jsonErr := json.Unmarshal(data, &hdr); jsonErr == nil && hdr.Type == "request" {
			var respErr error
			if strings.Contains(decodeErr.Error(), "not supported") || strings.Contains(decodeErr.Error(), "unknown") {
				respErr = MethodNotSupported(hdr.Command)
			} else {
				respErr = UserError(ErrInvalidArgs, decodeErr.Error())
			}
			if writeErr := sess.writeMessage(newErrorResponse(hdr.Seq, hdr.Command, respErr)); writeErr != nil {
				return state, false, writeErr
			}
		}
		return state, false, nil
	}

	req, ok := msg.(dap.RequestMessage)
	if !ok {
		return state, false, nil
	}

	baseReq := req.GetRequest()
	nextState, stateErr := Transition(state, baseReq.Command)
	if stateErr != nil {
		return state, false, sess.writeMessage(ToErrorResponse(req, stateErr))
	}

	resp, handleErr := Dispatch(ctx, sess, h, req)
	if handleErr != nil {
		sess.clearDeferred()
		return state, false, sess.writeMessage(ToErrorResponse(req, handleErr))
	}

	if isNilResponse(resp) {
		sess.clearDeferred()
		errResp := ToErrorResponse(req, UserError(ErrInternal, fmt.Sprintf("handler for %q returned nil response", baseReq.Command)))
		return state, false, sess.writeMessage(errResp)
	}

	baseResp := resp.GetResponse()
	baseResp.RequestSeq = baseReq.Seq
	baseResp.Command = baseReq.Command
	baseResp.Success = true

	if writeErr := sess.writeMessage(resp); writeErr != nil {
		sess.clearDeferred()
		return state, false, writeErr
	}
	sess.flushDeferred()

	return nextState, nextState == StateClosed, nil
}

func isNilResponse(resp dap.ResponseMessage) bool {
	if resp == nil {
		return true
	}
	v := reflect.ValueOf(resp)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

func isExpectedShutdownErr(ctx context.Context, sess *Session, err error) bool {
	if err == nil {
		return true
	}
	return errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, os.ErrClosed) ||
		ctx.Err() != nil ||
		sess.isClosed()
}

func readRawFrame(r *bufio.Reader) ([]byte, error) {
	contentLen := -1
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			if contentLen < 0 {
				return nil, fmt.Errorf("missing Content-Length header")
			}
			break
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, contentLengthHeader) {
			val := strings.TrimSpace(trimmed[len(contentLengthHeader):])
			n, convErr := strconv.Atoi(val)
			if convErr != nil || n < 0 || n > maxFrameBytes {
				return nil, fmt.Errorf("invalid Content-Length %q", val)
			}
			contentLen = n
		}
	}

	buf := make([]byte, contentLen)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
