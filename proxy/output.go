package proxy

import (
	"errors"
	"io"
	"sync"
	"unicode/utf8"
)

const defaultOutputChunkBytes = 4 * 1024

// TailBuffer is a thread-safe bounded sliding buffer that retains the last
// maxBytes written to it. It implements io.Writer so it can be passed directly
// to WithForwardObserver or io.MultiWriter for subprocess diagnostic capture.
type TailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

// NewTailBuffer creates a TailBuffer retaining at most maxBytes of trailing
// data. If maxBytes <= 0, writes are discarded.
func NewTailBuffer(maxBytes int) *TailBuffer {
	return &TailBuffer{max: maxBytes}
}

// Write appends p to the tail buffer, evicting oldest bytes as needed to stay
// within the configured byte cap. Write always returns len(p), nil.
func (tb *TailBuffer) Write(p []byte) (int, error) {
	if tb.max <= 0 || len(p) == 0 {
		return len(p), nil
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if len(p) >= tb.max {
		tb.buf = append(tb.buf[:0], p[len(p)-tb.max:]...)
		return len(p), nil
	}
	overflow := len(tb.buf) + len(p) - tb.max
	if overflow > 0 {
		copy(tb.buf, tb.buf[overflow:])
		tb.buf = tb.buf[:len(tb.buf)-overflow]
	}
	tb.buf = append(tb.buf, p...)
	return len(p), nil
}

// Bytes returns a copy of the retained trailing bytes.
func (tb *TailBuffer) Bytes() []byte {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	out := make([]byte, len(tb.buf))
	copy(out, tb.buf)
	return out
}

// String returns the retained trailing bytes as a string.
func (tb *TailBuffer) String() string {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return string(tb.buf)
}

// ForwardOption configures Bridge.ForwardOutput.
type ForwardOption func(*forwardConfig)

type forwardConfig struct {
	chunkSize int
	fallback  io.Writer
	observer  io.Writer
}

// WithForwardChunkSize sets the maximum number of bytes read per chunk by
// ForwardOutput. Non-positive values use the default (4 KiB).
func WithForwardChunkSize(n int) ForwardOption {
	return func(c *forwardConfig) {
		c.chunkSize = n
	}
}

// WithForwardFallback sets a fallback writer that receives raw chunks when
// SendClientOutput fails (for example, if the startup queue is full or the
// client stream has closed).
func WithForwardFallback(w io.Writer) ForwardOption {
	return func(c *forwardConfig) {
		c.fallback = w
	}
}

// WithForwardObserver sets a writer (such as a *TailBuffer) that receives
// every UTF-8-aligned chunk emitted by ForwardOutput.
func WithForwardObserver(w io.Writer) ForwardOption {
	return func(c *forwardConfig) {
		c.observer = w
	}
}

// ForwardOutput reads from r in bounded chunks and forwards each chunk as a
// DAP OutputEvent in the given category (for example, "stderr" or "stdout").
//
// Up to utf8.UTFMax-1 trailing incomplete UTF-8 bytes are carried into the
// next read so multi-byte characters straddling chunk boundaries are never
// replaced with U+FFFD in JSON output. Any trailing incomplete bytes remaining
// at EOF are flushed before returning.
//
// It returns nil at EOF, and otherwise the error of r after it has forwarded
// what was read. A pipe that is closed during the read, for example by
// [os/exec.Cmd.Wait], gives an error that matches [os.ErrClosed]. An event that waits for the client's initialize response counts
// as sent, so it does not reach the fallback if the session ends before that.
func (b *Bridge) ForwardOutput(r io.Reader, category string, opts ...ForwardOption) error {
	if r == nil {
		return nil
	}
	cfg := forwardConfig{chunkSize: defaultOutputChunkBytes}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.chunkSize <= 0 {
		cfg.chunkSize = defaultOutputChunkBytes
	}

	buf := make([]byte, cfg.chunkSize+utf8.UTFMax)
	carry := 0
	emit := func(p []byte) {
		if len(p) == 0 {
			return
		}
		if cfg.observer != nil {
			_, _ = cfg.observer.Write(p)
		}
		if err := b.SendClientOutput(category, string(p)); err != nil && cfg.fallback != nil {
			_, _ = cfg.fallback.Write(p)
		}
	}

	for {
		n, rerr := r.Read(buf[carry : carry+cfg.chunkSize])
		total := carry + n
		if total > 0 {
			validEnd := total
			if rerr == nil {
				validEnd = trimTrailingIncompleteUTF8(buf[:total])
			}
			emit(buf[:validEnd])
			carry = copy(buf, buf[validEnd:total])
		}
		if rerr != nil {
			if carry > 0 {
				emit(buf[:carry])
			}
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
	}
}

func trimTrailingIncompleteUTF8(p []byte) int {
	// Walk back at most utf8.UTFMax-1 bytes to find a trailing incomplete UTF-8 lead byte.
	limit := min(len(p), utf8.UTFMax-1)
	for back := 1; back <= limit; back++ {
		idx := len(p) - back
		if utf8.RuneStart(p[idx]) {
			if !utf8.FullRune(p[idx:]) {
				return idx
			}
			return len(p)
		}
	}
	return len(p)
}
