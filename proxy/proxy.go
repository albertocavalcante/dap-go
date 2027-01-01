// Package proxy implements a lossless bidirectional DAP message bridge between
// a client stream and a backend DAP stream with thread-safe OutputEvent
// injection, pre-initialization buffering, and reverse-request seq correlation.
package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/google/go-dap"
)

const (
	contentLengthHeader  = "content-length:"
	maxFrameBytes        = 16 * 1024 * 1024
	maxStartupQueueDepth = 256
	pumpGoroutineCount   = 2
	dapTypeRequest       = "request"
)

// ErrStartupQueueFull is returned by SendClientEvent when the pre-initialize
// buffer exceeds its capacity.
var ErrStartupQueueFull = errors.New("proxy startup event queue is full")

// Bridge forwards raw DAP JSON frames between a client and a backend without
// dropping unknown commands, custom events, or extension fields.
type Bridge struct {
	fromClient, fromBackend Transform

	clientMu     sync.Mutex
	clientW      io.Writer
	backendMu    sync.Mutex
	backendW     io.Writer
	seq          int
	initialized  bool
	startupQueue [][]byte

	reverseMu   sync.Mutex
	reverseReqs map[int]int // rewritten client-facing seq -> original backend seq
}

// New creates a Bridge writing to clientW and backendW.
func New(clientW, backendW io.Writer) *Bridge {
	return &Bridge{
		clientW:     clientW,
		backendW:    backendW,
		reverseReqs: make(map[int]int),
	}
}

// Transform inspects one complete DAP message, without its framing header.
// Return the input to forward it unchanged, a replacement JSON object to
// rewrite it, or an error to stop the bridge without forwarding the message.
// Preserve the message type and sequence IDs for request correlation.
type Transform func(json.RawMessage) (json.RawMessage, error)

// NewWithTransforms is like New but processes messages before sequence
// translation. A nil transform passes messages through. Calls are serial
// within each direction but may overlap across directions. Callbacks must
// return promptly and synchronize shared state. Events injected through
// SendClientEvent bypass both transforms. If either reader cannot be closed,
// Run can return while a pump is still active and may call a transform later.
// Use RunConns or two closable readers to join both pumps before return.
func NewWithTransforms(clientW, backendW io.Writer, fromClient, fromBackend Transform) *Bridge {
	b := New(clientW, backendW)
	b.fromClient = fromClient
	b.fromBackend = fromBackend
	return b
}

// Keep errors from callbacks distinct from a normal transport EOF.
type transformError struct{ cause error }

func (e *transformError) Error() string { return "transform DAP message: " + e.cause.Error() }
func (e *transformError) Unwrap() error { return e.cause }

func (t Transform) apply(raw []byte) ([]byte, error) {
	if t == nil {
		return raw, nil
	}
	out, err := t(raw)
	if err != nil {
		return nil, &transformError{err}
	}
	if len(out) > maxFrameBytes {
		return nil, fmt.Errorf("transformed DAP message exceeds %d bytes", maxFrameBytes)
	}
	if msg := bytes.TrimSpace(out); len(msg) == 0 || msg[0] != '{' {
		return nil, errors.New("transform must return a DAP message object")
	}
	return out, nil
}

// SendClientEvent safely interleaves a DAP event to the client stream. Events
// emitted before the backend's initialize response is forwarded are buffered
// and flushed immediately afterward in monotonic seq order.
func (b *Bridge) SendClientEvent(ev dap.EventMessage) error {
	e := ev.GetEvent()
	e.Type = "event"
	raw, err := json.Marshal(ev)
	if err != nil {
		return err
	}

	b.clientMu.Lock()
	defer b.clientMu.Unlock()

	if !b.initialized {
		if len(b.startupQueue) >= maxStartupQueueDepth {
			return ErrStartupQueueFull
		}
		b.startupQueue = append(b.startupQueue, raw)
		return nil
	}
	return b.writeClientRawLocked(raw)
}

// SendClientOutput emits a DAP OutputEvent toward the client stream.
func (b *Bridge) SendClientOutput(category, output string) error {
	return b.SendClientEvent(&dap.OutputEvent{
		Event: dap.Event{Event: "output"},
		Body: dap.OutputEventBody{
			Category: category,
			Output:   output,
		},
	})
}

// RunConns pumps DAP frames between closable client and backend endpoints,
// closing both sides on EOF, error, or context cancellation and waiting for
// both pump goroutines to exit before returning.
func (b *Bridge) RunConns(ctx context.Context, client, backend io.ReadWriteCloser) error {
	return b.runWithCloser(ctx, client, backend, func() {
		_ = client.Close()
		_ = backend.Close()
	}, true)
}

// Run pumps DAP messages in both directions until either side hits EOF, an
// error occurs, or ctx is canceled. Closable endpoints are closed on teardown;
// if either reader is not an io.Closer, Run returns promptly without waiting
// for an uninterruptible read.
func (b *Bridge) Run(ctx context.Context, clientR, backendR io.Reader) error {
	_, cClose := clientR.(io.Closer)
	_, bClose := backendR.(io.Closer)
	closeAll := func() {
		for _, v := range []any{clientR, backendR, b.clientW, b.backendW} {
			if c, ok := v.(io.Closer); ok {
				_ = c.Close()
			}
		}
	}
	return b.runWithCloser(ctx, clientR, backendR, closeAll, cClose && bClose)
}

func (b *Bridge) runWithCloser(ctx context.Context, clientR, backendR io.Reader, closeBoth func(), joinBoth bool) error {
	var closeOnce sync.Once
	shutdownCh := make(chan struct{})
	shutdown := func() {
		closeOnce.Do(func() {
			close(shutdownCh)
			closeBoth()
		})
	}

	stopCancel := context.AfterFunc(ctx, shutdown)
	defer stopCancel()

	var (
		wg          sync.WaitGroup
		firstErrMu  sync.Mutex
		firstErr    error
		recordError = func(err error) {
			if err == nil || isBenignClose(err) {
				return
			}
			select {
			case <-shutdownCh:
				return
			default:
			}
			firstErrMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			firstErrMu.Unlock()
		}
	)

	wg.Add(pumpGoroutineCount)
	go func() {
		defer wg.Done()
		err := b.pumpClientToBackend(clientR)
		recordError(err)
		shutdown()
	}()
	go func() {
		defer wg.Done()
		err := b.pumpBackendToClient(backendR)
		recordError(err)
		shutdown()
	}()

	if joinBoth {
		wg.Wait()
	} else {
		<-shutdownCh
	}

	b.reverseMu.Lock()
	clear(b.reverseReqs)
	b.reverseMu.Unlock()

	b.clientMu.Lock()
	b.startupQueue = nil
	b.clientMu.Unlock()

	firstErrMu.Lock()
	err := firstErr
	firstErrMu.Unlock()
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func (b *Bridge) pumpClientToBackend(r io.Reader) error {
	br := bufio.NewReader(r)
	for {
		raw, err := readRawFrame(br)
		if err != nil {
			return err
		}
		raw, err = b.fromClient.apply(raw)
		if err != nil {
			return err
		}
		rewritten, err := b.translateClientFrame(raw)
		if err != nil {
			return err
		}
		b.backendMu.Lock()
		err = writeRawFrame(b.backendW, rewritten)
		b.backendMu.Unlock()
		if err != nil {
			return err
		}
	}
}

func (b *Bridge) pumpBackendToClient(r io.Reader) error {
	br := bufio.NewReader(r)
	for {
		raw, err := readRawFrame(br)
		if err != nil {
			return err
		}
		raw, err = b.fromBackend.apply(raw)
		if err != nil {
			return err
		}
		if err := b.forwardBackendFrame(raw); err != nil {
			return err
		}
	}
}

func (b *Bridge) forwardBackendFrame(raw []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}

	msgType := unquoteJSON(fields["type"])
	command := unquoteJSON(fields["command"])

	b.clientMu.Lock()
	defer b.clientMu.Unlock()

	origSeq := parseJSONInt(fields["seq"])
	b.seq++
	newSeq := b.seq
	fields["seq"] = json.RawMessage(strconv.Itoa(newSeq))

	// Record backend reverse-request seq under reverseMu (independent of client I/O)
	// so client replies can translate request_seq even if a later client write stalls.
	isReverseReq := msgType == dapTypeRequest && origSeq > 0
	if isReverseReq {
		b.reverseMu.Lock()
		b.reverseReqs[newSeq] = origSeq
		b.reverseMu.Unlock()
	}

	out, err := json.Marshal(fields)
	if err != nil {
		if isReverseReq {
			b.reverseMu.Lock()
			delete(b.reverseReqs, newSeq)
			b.reverseMu.Unlock()
		}
		return err
	}
	if err := writeRawFrame(b.clientW, out); err != nil {
		if isReverseReq {
			b.reverseMu.Lock()
			delete(b.reverseReqs, newSeq)
			b.reverseMu.Unlock()
		}
		return err
	}

	if !b.initialized && msgType == "response" && command == "initialize" {
		b.initialized = true
		queued := b.startupQueue
		b.startupQueue = nil
		for _, q := range queued {
			if err := b.writeClientRawLocked(q); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Bridge) translateClientFrame(raw []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if unquoteJSON(fields["type"]) != "response" {
		return raw, nil
	}
	reqSeq := parseJSONInt(fields["request_seq"])
	if reqSeq <= 0 {
		return raw, nil
	}

	b.reverseMu.Lock()
	origSeq, ok := b.reverseReqs[reqSeq]
	if ok {
		delete(b.reverseReqs, reqSeq)
	}
	b.reverseMu.Unlock()

	if !ok {
		return raw, nil
	}
	fields["request_seq"] = json.RawMessage(strconv.Itoa(origSeq))
	return json.Marshal(fields)
}

func (b *Bridge) writeClientRawLocked(raw []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	b.seq++
	fields["seq"] = json.RawMessage(strconv.Itoa(b.seq))
	out, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	return writeRawFrame(b.clientW, out)
}

func unquoteJSON(raw json.RawMessage) string {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

func parseJSONInt(raw json.RawMessage) int {
	var n int
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0
	}
	return n
}

func isBenignClose(err error) bool {
	var failure *transformError
	if errors.As(err, &failure) {
		return false
	}
	return errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, os.ErrClosed)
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

func writeRawFrame(w io.Writer, payload []byte) error {
	header := fmt.Sprintf("Content-Length: %d\r\n\r\n", len(payload))
	if _, err := io.WriteString(w, header); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}
