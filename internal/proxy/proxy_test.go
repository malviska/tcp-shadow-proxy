package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/malviska/tcp-shadow-proxy/internal/config"
	"github.com/malviska/tcp-shadow-proxy/internal/metrics"
	"golang.org/x/exp/slog"
)

func TestRelaysBothDirections(t *testing.T) {
	primary := startServer(t, echo)
	l := startProxy(t, config.Listener{Primaries: []string{primary}})

	c := dialProxy(t, l)
	roundTrip(t, c, "hello")
	roundTrip(t, c, "world")

	eventually(t, "byte counters", func() bool {
		return l.stats.BytesUpstream.Load() == 10 && l.stats.BytesDownstream.Load() == 10
	})
}

func TestFailsOverToNextPrimary(t *testing.T) {
	primary := startServer(t, echo)
	l := startProxy(t, config.Listener{Primaries: []string{closedAddr(t), primary}})

	// The first session starts at the dead primary and fails over; the
	// second starts at the live one.
	for i := 0; i < 2; i++ {
		roundTrip(t, dialProxy(t, l), "ping")
	}
	if got := l.stats.PrimaryDialFailures.Load(); got != 1 {
		t.Fatalf("primary dial failures = %d, want 1", got)
	}
}

func TestClosesClientWhenNoPrimaryIsReachable(t *testing.T) {
	l := startProxy(t, config.Listener{Primaries: []string{closedAddr(t), closedAddr(t)}})

	c := dialProxy(t, l)
	if _, err := c.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("expected the proxy to close the client, got err=%v", err)
	}
	if got := l.stats.PrimaryUnavailable.Load(); got != 1 {
		t.Fatalf("primary unavailable = %d, want 1", got)
	}
	if got := l.stats.PrimaryDialFailures.Load(); got != 2 {
		t.Fatalf("primary dial failures = %d, want 2", got)
	}
}

func TestRoundRobinAcrossPrimaries(t *testing.T) {
	greeter := func(id string) func(net.Conn) {
		return func(c net.Conn) {
			_, _ = c.Write([]byte(id))
			_, _ = io.Copy(io.Discard, c)
		}
	}
	a := startServer(t, greeter("A"))
	b := startServer(t, greeter("B"))
	l := startProxy(t, config.Listener{Primaries: []string{a, b}})

	counts := map[string]int{}
	for i := 0; i < 4; i++ {
		c := dialProxy(t, l)
		id := make([]byte, 1)
		if _, err := io.ReadFull(c, id); err != nil {
			t.Fatal(err)
		}
		counts[string(id)]++
	}
	if counts["A"] != 2 || counts["B"] != 2 {
		t.Fatalf("sessions per primary = %v, want 2 each", counts)
	}
}

func TestClientDisconnectReleasesEverything(t *testing.T) {
	primaryClosed := make(chan struct{})
	primary := startServer(t, func(c net.Conn) {
		_, _ = io.Copy(c, c)
		close(primaryClosed)
	})
	l := startProxy(t, config.Listener{Primaries: []string{primary}})

	before := settledGoroutines()
	c := dialProxy(t, l)
	roundTrip(t, c, "data")
	c.Close()

	select {
	case <-primaryClosed:
	case <-time.After(3 * time.Second):
		t.Fatal("primary connection was not closed")
	}
	eventually(t, "session released", func() bool { return l.stats.ConnectionsActive.Load() == 0 })
	eventually(t, "goroutines released", func() bool { return runtime.NumGoroutine() <= before })
}

func TestPrimaryDisconnectClosesClient(t *testing.T) {
	primary := startServer(t, func(c net.Conn) { _, _ = c.Write([]byte("bye")) })
	l := startProxy(t, config.Listener{Primaries: []string{primary}})

	got, err := io.ReadAll(dialProxy(t, l))
	if err != nil || string(got) != "bye" {
		t.Fatalf("got %q, %v; want %q and EOF", got, err, "bye")
	}
	eventually(t, "session released", func() bool { return l.stats.ConnectionsActive.Load() == 0 })
}

func TestShutdownClosesActiveSessions(t *testing.T) {
	primary := startServer(t, echo)
	l, err := NewListener(config.Listener{Listen: "127.0.0.1:0", Primaries: []string{primary}}, metrics.NewRegistry(), quietLog)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Serve(ctx) }()

	c := dialProxy(t, l)
	roundTrip(t, c, "ping")
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after shutdown")
	}
	if _, err := c.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("expected the session to be closed, got err=%v", err)
	}
	if conn, err := net.Dial("tcp", l.Addr().String()); err == nil {
		conn.Close()
		t.Fatal("listener still accepting after shutdown")
	}
}

// ---- helpers ----

var quietLog = slog.New(slog.NewTextHandler(io.Discard, nil))

// startProxy serves a Listener on a random local port until the test ends.
func startProxy(tb testing.TB, cfg config.Listener) *Listener {
	tb.Helper()
	cfg.Listen = "127.0.0.1:0"
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = config.Duration(time.Second)
	}
	l, err := NewListener(cfg, metrics.NewRegistry(), quietLog)
	if err != nil {
		tb.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Serve(ctx) }()
	tb.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				tb.Errorf("Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			tb.Error("proxy did not shut down within 5s")
		}
	})
	return l
}

// startServer runs handle for each connection accepted on a random local
// port, and returns that port's address.
func startServer(tb testing.TB, handle func(net.Conn)) string {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close()
				handle(c)
			}()
		}
	}()
	tb.Cleanup(func() {
		ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

// closedAddr returns a local address that nothing listens on.
func closedAddr(tb testing.TB) string {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func dialProxy(tb testing.TB, l *Listener) net.Conn {
	tb.Helper()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second)) // fail instead of hanging
	return c
}

func echo(c net.Conn) { _, _ = io.Copy(c, c) }

func roundTrip(tb testing.TB, c net.Conn, msg string) {
	tb.Helper()
	if _, err := c.Write([]byte(msg)); err != nil {
		tb.Fatalf("write: %v", err)
	}
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(c, got); err != nil {
		tb.Fatalf("read: %v", err)
	}
	if string(got) != msg {
		tb.Fatalf("got %q, want %q", got, msg)
	}
}

func eventually(tb testing.TB, what string, cond func() bool) {
	tb.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			tb.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// settledGoroutines returns the goroutine count once it stops changing, so
// goroutines that were just started, such as Serve's shutdown watcher, are
// part of a test's baseline.
func settledGoroutines() int {
	n := runtime.NumGoroutine()
	for i := 0; i < 100; i++ {
		time.Sleep(10 * time.Millisecond)
		m := runtime.NumGoroutine()
		if m == n {
			return n
		}
		n = m
	}
	return n
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
