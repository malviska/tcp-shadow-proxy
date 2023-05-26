// Package proxy implements the shadowing TCP proxy. Each client connection
// becomes a session that is relayed to one primary upstream and mirrored,
// one way, to every shadow upstream.
package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/malviska/tcp-shadow-proxy/internal/config"
	"github.com/malviska/tcp-shadow-proxy/internal/metrics"
	"golang.org/x/exp/slog"
)

// Listener accepts client connections on one address and runs a session for
// each of them.
type Listener struct {
	cfg    config.Listener
	ln     net.Listener
	stats  *metrics.Listener
	log    *slog.Logger
	dialer net.Dialer

	rr       atomic.Uint64 // round-robin cursor over cfg.Primaries
	nextID   atomic.Uint64 // session ids, for log correlation
	sessions sync.WaitGroup
}

// NewListener binds cfg.Listen and returns a Listener ready to Serve.
// Binding here, not in Serve, reports "address already in use" before
// anything starts.
func NewListener(cfg config.Listener, reg *metrics.Registry, log *slog.Logger) (*Listener, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("listener %q: %w", cfg.Name, err)
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("listener %q: %w", cfg.Name, err)
	}

	return &Listener{
		cfg:    cfg,
		ln:     ln,
		stats:  reg.NewListener(cfg.Name, cfg.Shadows),
		log:    log.With("listener", cfg.Name),
		dialer: net.Dialer{Timeout: time.Duration(cfg.DialTimeout)},
	}, nil
}

// Addr returns the bound address, which is useful when listening on port 0.
func (l *Listener) Addr() net.Addr { return l.ln.Addr() }

// Close releases the listening socket of a Listener that never served.
// A serving Listener is stopped by cancelling the context given to Serve.
func (l *Listener) Close() error { return l.ln.Close() }

// Serve accepts connections until ctx is cancelled. It then closes the
// listening socket and every open session, and returns once all of them
// have finished.
func (l *Listener) Serve(ctx context.Context) error {
	// Closing the listening socket is what unblocks Accept on shutdown.
	served := make(chan struct{})
	defer close(served)
	go func() {
		select {
		case <-ctx.Done():
			l.ln.Close()
		case <-served:
		}
	}()
	defer l.sessions.Wait()

	l.log.Info("listening",
		"addr", l.ln.Addr().String(),
		"primaries", l.cfg.Primaries)

	for {
		conn, err := l.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		l.sessions.Add(1)
		go func() {
			defer l.sessions.Done()
			l.serveConn(ctx, conn)
		}()
	}
}

// dialPrimary tries each primary once, starting at the round-robin cursor,
// so a dead primary costs one dial timeout instead of a dropped client.
func (l *Listener) dialPrimary(ctx context.Context, log *slog.Logger) (net.Conn, error) {
	primaries := l.cfg.Primaries
	n := uint64(len(primaries))
	start := l.rr.Add(1) - 1

	var errs []error
	for i := uint64(0); i < n; i++ {
		addr := primaries[(start+i)%n]
		conn, err := l.dialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			return conn, nil
		}
		l.stats.PrimaryDialFailures.Add(1)
		log.Warn("primary dial failed", "primary", addr, "err", err)
		errs = append(errs, err)
		if ctx.Err() != nil {
			break
		}
	}
	return nil, errors.Join(errs...)
}
