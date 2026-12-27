// Package proxy implements a lossless bidirectional DAP message bridge between
// a client stream and a backend DAP stream with thread-safe OutputEvent
// injection, pre-initialization buffering, and reverse-request seq correlation.
package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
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
)

// Bridge forwards raw DAP JSON frames between a client and a backend without
// dropping unknown commands, custom events, or extension fields.
type Bridge struct {
	clientMu     sync.Mutex
	clientW      io.Writer
	backendMu    sync.Mutex
	backendW     io.Writer
	seq          int
	initialized  bool
	startupQueue [][]byte
	reverseReqs  map[int]int // rewritten client-facing seq -> original backend seq
}

// New creates a Bridge writing to clientW and backendW.
func New(clientW, backendW io.Writer) *Bridge {
	return &Bridge{
		clientW:     clientW,
		backendW:    backendW,
		reverseReqs: make(map[int]int),
	}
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
		if len(b.startupQueue) < maxStartupQueueDepth {
			b.startupQueue = append(b.startupQueue, raw)
		}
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
	})
}

// Run pumps DAP messages in both directions until either side hits EOF, an
// error occurs, or ctx is canceled. If clientR or backendR implements
// io.Closer, Run closes both on teardown and waits for both pumps to exit.
func (b *Bridge) Run(ctx context.Context, clientR, backendR io.Reader) error {
	closeBoth := func() {
		if c, ok := clientR.(io.Closer); ok {
			_ = c.Close()
		}
		if c, ok := backendR.(io.Closer); ok {
			_ = c.Close()
		}
	}
	return b.runWithCloser(ctx, clientR, backendR, closeBoth)
}

func (b *Bridge) runWithCloser(ctx context.Context, clientR, backendR io.Reader, closeBoth func()) error {
	var closeOnce sync.Once
	shutdown := func() {
		closeOnce.Do(closeBoth)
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

	wg.Wait()

	b.clientMu.Lock()
	clear(b.reverseReqs)
	b.startupQueue = nil
	b.clientMu.Unlock()

	if firstErr != nil {
		return firstErr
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

	// Record backend reverse-request seq so client replies translate request_seq back.
	if msgType == "request" && origSeq > 0 {
		b.reverseReqs[newSeq] = origSeq
	}

	out, err := json.Marshal(fields)
	if err != nil {
		delete(b.reverseReqs, newSeq)
		return err
	}
	if err := writeRawFrame(b.clientW, out); err != nil {
		delete(b.reverseReqs, newSeq)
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

	b.clientMu.Lock()
	origSeq, ok := b.reverseReqs[reqSeq]
	if ok {
		delete(b.reverseReqs, reqSeq)
	}
	b.clientMu.Unlock()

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
	return errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.ErrClosedPipe)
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
