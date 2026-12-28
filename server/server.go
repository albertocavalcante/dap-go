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
	"time"

	"github.com/google/go-dap"
)

const (
	contentLengthHeader  = "content-length:"
	maxFrameBytes        = 16 * 1024 * 1024
	maxHeaderLineBytes   = 4096
	maxHeaderLines       = 16
	maxQueuedInputFrames = 64
	maxQueuedInputBytes  = 2 * maxFrameBytes
	inputStallBudget     = 500 * time.Millisecond
)

// Session represents one active DAP client connection and provides thread-safe
// event emission with monotonic sequence numbers.
type Session struct {
	disconnect       context.Context
	cancelDisconnect context.CancelFunc
	startup          context.Context
	cancelStartup    context.CancelFunc
	writeMu          sync.Mutex
	writer           io.Writer
	seq              int
	deferred         []func()
	closeOnce        sync.Once
	closeFn          func() error
	done             chan struct{}
}

func newSession(ctx context.Context, w io.Writer, closeFn func() error) *Session {
	disconnect, cancelDisconnect := context.WithCancel(ctx)
	startup, cancel := context.WithCancel(disconnect)
	return &Session{
		disconnect:       disconnect,
		cancelDisconnect: cancelDisconnect,
		startup:          startup,
		cancelStartup:    cancel,
		writer:           w,
		closeFn:          closeFn,
		done:             make(chan struct{}),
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

// StartupContext lets Attach and Launch interrupt synchronous setup without
// closing the response stream. It is canceled when the reader sees a valid
// disconnect, input ends, the session ends, or pipelined requests stall the
// bounded input queue. Check it before committing a connection. Use the normal
// handler context for the lifetime of a successfully started debuggee.
func (s *Session) StartupContext() context.Context { return s.startup }

// DisconnectContext lets a handler stop waiting for a backend while the
// response stream is still open. The reader cancels it when it observes a
// valid disconnect or input ends. Session closure also cancels it.
// Unlike StartupContext, a stalled input queue alone does not cancel it.
// Bound backend waits separately because a full queue can delay the reader.
func (s *Session) DisconnectContext() context.Context { return s.disconnect }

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
		s.cancelDisconnect()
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
	return serve(ctx, rwc, rwc, rwc.Close, h, serveOptions{waitReader: true})
}

// ServeStreams serves a single DAP session over arbitrary reader/writer streams.
// On context cancellation or Session.Close, ServeStreams returns promptly; note
// that an unclosable underlying io.Reader may remain blocked until its stream ends.
func ServeStreams(ctx context.Context, r io.Reader, w io.Writer, h Handler) error {
	return serve(ctx, r, w, nil, h, serveOptions{})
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

	stopConn := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	wrapped, err := validateDAPPreamble(conn)
	stopConn()
	if err != nil {
		_ = conn.Close()
		if errors.Is(err, io.EOF) || ctx.Err() != nil {
			return nil
		}
		return err
	}
	return ServeConn(ctx, wrapped, newHandler())
}

type inputFrame struct {
	msg       dap.Message
	decodeErr error
	invalid   []byte
	err       error
	size      int64
}

type inputQueue struct {
	mu       sync.Mutex
	frames   []inputFrame
	head     int
	count    int
	bytes    int64
	maxBytes int64
	closed   bool
	readable chan struct{}
	writable chan struct{}
}

func newInputQueue(maxFrames int, maxBytes int64) *inputQueue {
	return &inputQueue{
		frames:   make([]inputFrame, maxFrames),
		maxBytes: maxBytes,
		readable: make(chan struct{}, 1),
		writable: make(chan struct{}, 1),
	}
}

func signalQueue(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (q *inputQueue) tryPush(frame inputFrame) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	if q.count > 0 && (q.count >= len(q.frames) || q.bytes+frame.size > q.maxBytes) {
		return false
	}
	idx := (q.head + q.count) % len(q.frames)
	q.frames[idx] = frame
	q.count++
	q.bytes += frame.size
	signalQueue(q.readable)
	return true
}

func (q *inputQueue) pop(ctx context.Context, sess *Session) (inputFrame, bool) {
	for {
		q.mu.Lock()
		if ctx.Err() != nil || sess.isClosed() {
			q.mu.Unlock()
			return inputFrame{}, false
		}
		if q.count > 0 {
			frame := q.frames[q.head]
			q.frames[q.head] = inputFrame{}
			q.head = (q.head + 1) % len(q.frames)
			q.count--
			q.bytes -= frame.size
			signalQueue(q.writable)
			q.mu.Unlock()
			return frame, true
		}
		if q.closed {
			q.mu.Unlock()
			return inputFrame{}, false
		}
		q.mu.Unlock()

		select {
		case <-q.readable:
		case <-ctx.Done():
			return inputFrame{}, false
		case <-sess.Done():
			return inputFrame{}, false
		}
	}
}

func (q *inputQueue) close() {
	q.mu.Lock()
	q.closed = true
	signalQueue(q.readable)
	q.mu.Unlock()
}

// Decode once, before enqueueing. Only a complete request that the dispatcher
// itself recognizes may signal a disconnect.
func readInput(reader *bufio.Reader) inputFrame {
	data, err := readRawFrame(reader)
	if err != nil {
		return inputFrame{err: err}
	}
	msg, err := dap.DecodeProtocolMessage(data)
	if err != nil {
		return inputFrame{invalid: data, decodeErr: err, size: int64(len(data))}
	}
	return inputFrame{msg: msg, size: int64(len(data))}
}

// Keep bounded backpressure and never discard a queued message. Buffering
// ordinary pipelined requests lets the reader observe DisconnectRequest without
// falsely canceling healthy Attach/Launch setup; only a saturated queue that
// stalls for inputStallBudget interrupts StartupContext.
func enqueueInput(sess *Session, queue *inputQueue, frame inputFrame) bool {
	if _, disconnect := frame.msg.(*dap.DisconnectRequest); disconnect || frame.err != nil {
		sess.cancelDisconnect()
	}
	if queue.tryPush(frame) {
		return true
	}
	timer := time.NewTimer(inputStallBudget)
	defer timer.Stop()
	startupCanceled := false
	for {
		if !startupCanceled {
			select {
			case <-queue.writable:
			case <-sess.Done():
				return false
			case <-timer.C:
				sess.cancelStartup()
				startupCanceled = true
			}
		} else {
			select {
			case <-queue.writable:
			case <-sess.Done():
				return false
			}
		}
		if queue.tryPush(frame) {
			return true
		}
	}
}

type baseHeader struct {
	Seq     int    `json:"seq"`
	Type    string `json:"type"`
	Command string `json:"command"`
}

type serveOptions struct {
	waitReader   bool
	closeHandler bool
	onFirstFrame func()
}

func serve(ctx context.Context, r io.Reader, w io.Writer, closeFn func() error, h Handler, opts serveOptions) error {
	ctx, cancel := context.WithCancel(ctx)
	sess := newSession(ctx, w, closeFn)
	stopCancel := context.AfterFunc(ctx, func() {
		_ = sess.Close()
	})

	queue := newInputQueue(maxQueuedInputFrames, maxQueuedInputBytes)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer queue.close()
		reader := bufio.NewReaderSize(r, maxHeaderLineBytes)
		firstFrame := true
		for {
			frame := readInput(reader)
			if firstFrame {
				firstFrame = false
				if frame.err == nil && opts.onFirstFrame != nil {
					opts.onFirstFrame()
				}
			}
			if !enqueueInput(sess, queue, frame) || frame.err != nil {
				return
			}
		}
	}()

	defer func() {
		stopCancel()
		cancel()
		_ = sess.Close()
		if opts.waitReader {
			<-readerDone
		}
		if opts.closeHandler {
			if closer, ok := h.(io.Closer); ok {
				_ = closer.Close()
			}
		}
	}()

	state := StateCreated

	for {
		frame, ok := queue.pop(ctx, sess)
		if !ok {
			return nil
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
		state, closed, err = handleFrame(ctx, sess, h, state, frame)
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

func handleFrame(ctx context.Context, sess *Session, h Handler, state State, frame inputFrame) (State, bool, error) {
	msg, decodeErr := frame.msg, frame.decodeErr
	if decodeErr != nil {
		var hdr baseHeader
		if jsonErr := json.Unmarshal(frame.invalid, &hdr); jsonErr == nil && hdr.Type == "request" {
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

func readHeaderLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return "", fmt.Errorf("DAP header line exceeds %d bytes", r.Size())
		}
		return "", err
	}
	if len(line) > maxHeaderLineBytes {
		return "", fmt.Errorf("DAP header line exceeds %d bytes", maxHeaderLineBytes)
	}
	return strings.TrimRight(string(line), "\r\n"), nil
}

func readRawFrame(r *bufio.Reader) ([]byte, error) {
	contentLen := -1
	for headerCount := 0; ; headerCount++ {
		trimmed, err := readHeaderLine(r)
		if err != nil {
			return nil, err
		}
		if trimmed == "" {
			if contentLen < 0 {
				return nil, errors.New("missing Content-Length header")
			}
			break
		}
		if headerCount >= maxHeaderLines {
			return nil, fmt.Errorf("too many DAP headers (max %d)", maxHeaderLines)
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, contentLengthHeader) {
			if contentLen >= 0 {
				return nil, errors.New("duplicate Content-Length header")
			}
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
