package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// DefaultHandshakeTimeout is the default maximum time a newly accepted TCP
// client has to deliver its first complete DAP message before the server closes
// the connection.
const DefaultHandshakeTimeout = 30 * time.Second

var errInvalidPreamble = errors.New("non-DAP connection preamble: expected Content-Length header")

// ListenOption configures TCP listener hardening for ListenAndServeOnce,
// ServeListener, ListenAndServeMulti, and ServeListenerMulti.
type ListenOption func(*listenConfig)

type listenConfig struct {
	allowRemote      bool
	handshakeTimeout time.Duration
	onListen         func(net.Addr)
}

func defaultListenConfig() listenConfig {
	return listenConfig{
		handshakeTimeout: DefaultHandshakeTimeout,
	}
}

func applyListenOptions(opts []ListenOption) listenConfig {
	cfg := defaultListenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithAllowRemote controls whether non-loopback bind addresses (such as
// "0.0.0.0:4711" or ":4711") are permitted. By default, remote binds are
// rejected.
func WithAllowRemote(allow bool) ListenOption {
	return func(c *listenConfig) {
		c.allowRemote = allow
	}
}

// WithHandshakeTimeout sets the maximum time a TCP client has to send its first
// complete DAP message before the connection is closed. A duration <= 0
// disables the handshake timeout. Defaults to DefaultHandshakeTimeout (30s).
func WithHandshakeTimeout(d time.Duration) ListenOption {
	return func(c *listenConfig) {
		c.handshakeTimeout = d
	}
}

// WithOnListen registers a callback invoked with the listener's bound address
// immediately before the accept loop starts.
func WithOnListen(fn func(net.Addr)) ListenOption {
	return func(c *listenConfig) {
		c.onListen = fn
	}
}

// ValidateLoopbackAddr verifies that addr is a host:port address bound
// explicitly to a loopback interface (127.0.0.0/8, ::1, or localhost).
// Empty/wildcard hosts ("", "0.0.0.0", "::") and non-loopback hosts are
// rejected.
func ValidateLoopbackAddr(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if host == "" {
		return fmt.Errorf("non-loopback listen address %q: empty host binds all interfaces", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("non-loopback listen address %q: host %q is not a loopback IP or localhost", addr, host)
	}
	if !ip.IsLoopback() {
		return fmt.Errorf("non-loopback listen address %q: %s is not a loopback address", addr, ip)
	}
	return nil
}

// ListenAndServeOnce listens on TCP addr, accepts a single DAP client with the
// same loopback, preamble, handshake-timeout, and handler-cleanup safeguards as
// ListenAndServeMulti, closes the listener immediately, and returns the
// session's error. Returns nil on clean session exit or context cancellation.
func ListenAndServeOnce(ctx context.Context, addr string, factory func() Handler, opts ...ListenOption) error {
	if factory == nil {
		return errors.New("dap server factory must not be nil")
	}
	cfg := applyListenOptions(opts)
	if !cfg.allowRemote {
		if err := ValidateLoopbackAddr(addr); err != nil {
			return err
		}
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	return serveListenerOnce(ctx, ln, factory, cfg)
}

// ServeListener serves a single DAP session on an existing net.Listener with
// the same loopback, preamble, handshake-timeout, and handler-cleanup
// safeguards as ServeListenerMulti, closing ln once a connection is accepted
// (or on return) and returning the session's error. Returns nil on clean
// session exit or context cancellation.
func ServeListener(ctx context.Context, ln net.Listener, factory func() Handler, opts ...ListenOption) error {
	if ln == nil {
		return errors.New("dap server listener must not be nil")
	}
	if factory == nil {
		return errors.New("dap server factory must not be nil")
	}
	cfg := applyListenOptions(opts)
	return serveListenerOnce(ctx, ln, factory, cfg)
}

func serveListenerOnce(ctx context.Context, ln net.Listener, factory func() Handler, cfg listenConfig) error {
	defer func() { _ = ln.Close() }()

	if !cfg.allowRemote && isTCPAddr(ln.Addr()) {
		if err := ValidateLoopbackAddr(ln.Addr().String()); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return nil
	}

	stopCancel := context.AfterFunc(ctx, func() {
		_ = ln.Close()
	})

	if cfg.onListen != nil {
		cfg.onListen(ln.Addr())
	}

	var conn net.Conn
	for {
		c, err := ln.Accept()
		if err != nil {
			stopCancel()
			if ctx.Err() != nil {
				return nil
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			return err
		}
		conn = c
		break
	}

	stopCancel()
	_ = ln.Close()
	return serveAcceptedConn(ctx, conn, factory, cfg)
}

// ListenAndServeMulti listens on TCP addr and serves sequential DAP sessions
// until ctx is canceled.
//
// By default, addr must pass ValidateLoopbackAddr unless WithAllowRemote(true)
// is provided. At most one active session is admitted at a time: concurrent
// second clients are closed promptly without disrupting the active session, and
// a full session teardown barrier (including Handler.Close if the Handler
// returned by factory implements io.Closer) completes before the next client is
// admitted. Returns nil on clean context cancellation.
func ListenAndServeMulti(ctx context.Context, addr string, factory func() Handler, opts ...ListenOption) error {
	if factory == nil {
		return errors.New("dap server factory must not be nil")
	}
	cfg := applyListenOptions(opts)
	if !cfg.allowRemote {
		if err := ValidateLoopbackAddr(addr); err != nil {
			return err
		}
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	return serveListenerMulti(ctx, ln, factory, cfg)
}

// ServeListenerMulti serves sequential DAP sessions on an existing net.Listener
// until ctx is canceled, closing ln on return.
//
// If ln is bound to a TCP address, loopback enforcement applies unless
// WithAllowRemote(true) is provided. At most one active session is admitted at
// a time, concurrent connections are closed promptly, and session teardown
// (including Handler.Close if the Handler implements io.Closer) completes
// before accepting the next session. Returns nil on clean context cancellation.
func ServeListenerMulti(ctx context.Context, ln net.Listener, factory func() Handler, opts ...ListenOption) error {
	if ln == nil {
		return errors.New("dap server listener must not be nil")
	}
	if factory == nil {
		return errors.New("dap server factory must not be nil")
	}
	cfg := applyListenOptions(opts)
	return serveListenerMulti(ctx, ln, factory, cfg)
}

func serveListenerMulti(ctx context.Context, ln net.Listener, factory func() Handler, cfg listenConfig) error {
	defer func() { _ = ln.Close() }()

	if !cfg.allowRemote && isTCPAddr(ln.Addr()) {
		if err := ValidateLoopbackAddr(ln.Addr().String()); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return nil
	}

	var (
		mu         sync.Mutex
		active     bool
		activeConn net.Conn
		sessionWg  sync.WaitGroup
	)

	stopCancel := context.AfterFunc(ctx, func() {
		_ = ln.Close()
		mu.Lock()
		c := activeConn
		mu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	})
	defer stopCancel()

	if cfg.onListen != nil {
		cfg.onListen(ln.Addr())
	}

	var acceptErr error
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			acceptErr = err
			break
		}

		mu.Lock()
		if active || ctx.Err() != nil {
			mu.Unlock()
			_ = conn.Close()
			if ctx.Err() != nil {
				break
			}
			continue
		}
		active = true
		activeConn = conn
		sessionWg.Add(1)
		mu.Unlock()

		go func(c net.Conn) {
			defer func() {
				_ = c.Close()
				mu.Lock()
				active = false
				activeConn = nil
				mu.Unlock()
				sessionWg.Done()
			}()
			_ = serveAcceptedConn(ctx, c, factory, cfg)
		}(conn)
	}

	mu.Lock()
	c := activeConn
	mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
	sessionWg.Wait()

	if ctx.Err() != nil {
		return nil
	}
	return acceptErr
}

func serveAcceptedConn(ctx context.Context, conn net.Conn, factory func() Handler, cfg listenConfig) error {
	defer func() { _ = conn.Close() }()

	if ctx.Err() != nil {
		return nil
	}

	stopConn := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopConn()

	if cfg.handshakeTimeout > 0 {
		if err := conn.SetReadDeadline(time.Now().Add(cfg.handshakeTimeout)); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}

	wrapped, err := validateDAPPreamble(conn)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	h := factory()
	if h == nil {
		return errors.New("dap server handler must not be nil")
	}

	var onFirstFrame func()
	if cfg.handshakeTimeout > 0 {
		onFirstFrame = func() {
			_ = conn.SetReadDeadline(time.Time{})
		}
	}

	return serve(ctx, wrapped, wrapped, wrapped.Close, h, serveOptions{
		waitReader:   true,
		closeHandler: true,
		onFirstFrame: onFirstFrame,
	})
}

func isTCPAddr(addr net.Addr) bool {
	if addr == nil {
		return false
	}
	if _, ok := addr.(*net.TCPAddr); ok {
		return true
	}
	return strings.HasPrefix(addr.Network(), "tcp")
}

// validateDAPPreamble incrementally inspects the first len("content-length:")
// bytes of conn so non-DAP/HTTP/TLS traffic is rejected on the very first
// mismatched byte without buffering headers or allocating frame memory.
func validateDAPPreamble(conn net.Conn) (net.Conn, error) {
	var buf [len(contentLengthHeader)]byte
	read := 0
	for read < len(buf) {
		n, err := conn.Read(buf[read:])
		for i := range n {
			if asciiToLower(buf[read+i]) != contentLengthHeader[read+i] {
				return nil, errInvalidPreamble
			}
		}
		read += n
		if err != nil {
			return nil, err
		}
	}
	return &prefixConn{
		Conn:   conn,
		prefix: buf[:],
	}, nil
}

func asciiToLower(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}
