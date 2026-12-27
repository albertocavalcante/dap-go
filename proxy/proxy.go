// Package proxy implements a bidirectional DAP message bridge between a client
// stream (e.g. stdio) and a backend DAP stream (e.g. a daemon socket), with
// thread-safe OutputEvent injection modeled on Buck2's ConvertToDap subscriber.
package proxy

import (
	"bufio"
	"context"
	"errors"
	"io"
	"sync"

	"github.com/google/go-dap"
)

const proxyErrCap = 2

// Bridge forwards DAP protocol frames between a client and a backend while
// allowing out-of-band events (such as stderr or daemon status logs) to be
// safely interleaved toward the client with monotonic sequence numbers.
type Bridge struct {
	clientMu sync.Mutex
	clientW  io.Writer
	backendW io.Writer
	seq      int
}

// New creates a Bridge writing to clientW and backendW.
func New(clientW, backendW io.Writer) *Bridge {
	return &Bridge{
		clientW:  clientW,
		backendW: backendW,
	}
}

func (b *Bridge) writeClient(msg dap.Message) error {
	b.clientMu.Lock()
	defer b.clientMu.Unlock()

	b.seq++
	switch m := msg.(type) {
	case dap.ResponseMessage:
		r := m.GetResponse()
		r.Type = "response"
		r.Seq = b.seq
	case dap.EventMessage:
		e := m.GetEvent()
		e.Type = "event"
		e.Seq = b.seq
	case dap.RequestMessage:
		r := m.GetRequest()
		r.Type = "request"
		r.Seq = b.seq
	}
	return dap.WriteProtocolMessage(b.clientW, msg)
}

// SendClientEvent safely interleaves a DAP event to the client stream.
func (b *Bridge) SendClientEvent(ev dap.EventMessage) error {
	return b.writeClient(ev)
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

// Run pumps DAP messages in both directions until either side hits EOF, an
// error occurs, or ctx is canceled.
func (b *Bridge) Run(ctx context.Context, clientR, backendR io.Reader) error {
	errCh := make(chan error, proxyErrCap)

	go func() {
		errCh <- b.pumpClientToBackend(clientR)
	}()

	go func() {
		errCh <- b.pumpBackendToClient(backendR)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
}

func (b *Bridge) pumpClientToBackend(r io.Reader) error {
	br := bufio.NewReader(r)
	for {
		msg, err := dap.ReadProtocolMessage(br)
		if err != nil {
			return err
		}
		if err := dap.WriteProtocolMessage(b.backendW, msg); err != nil {
			return err
		}
	}
}

func (b *Bridge) pumpBackendToClient(r io.Reader) error {
	br := bufio.NewReader(r)
	for {
		msg, err := dap.ReadProtocolMessage(br)
		if err != nil {
			return err
		}
		if err := b.writeClient(msg); err != nil {
			return err
		}
	}
}
