package proxy

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand"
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

func TestMirrorsClientBytesAndDiscardsShadowReplies(t *testing.T) {
	primary := startServer(t, echo)
	var rec recorder
	shadow := startServer(t, func(c net.Conn) {
		_, _ = c.Write([]byte("SHADOW REPLY"))
		rec.handle(c)
	})
	l := startProxy(t, config.Listener{Primaries: []string{primary}, Shadows: []string{shadow}})

	c := dialProxy(t, l)
	roundTrip(t, c, "login;")
	roundTrip(t, c, "position;")

	// Only the primary's echo may reach the client.
	_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if n, err := c.Read(make([]byte, 64)); n > 0 || !isTimeout(err) {
		t.Fatalf("client got bytes that did not come from the primary (n=%d, err=%v)", n, err)
	}
	c.Close()

	eventually(t, "shadow stream", func() bool {
		s := rec.snapshot()
		return len(s) == 1 && string(s[0]) == "login;position;"
	})
}

func TestUnreachableShadowDoesNotAffectClient(t *testing.T) {
	primary := startServer(t, echo)
	l := startProxy(t, config.Listener{Primaries: []string{primary}, Shadows: []string{closedAddr(t)}})

	c := dialProxy(t, l)
	for i := 0; i < 500; i++ {
		roundTrip(t, c, fmt.Sprintf("frame-%d;", i))
	}
	eventually(t, "shadow failure counted", func() bool {
		return l.stats.Shadows[0].Failures.Load() == 1
	})
}

// The write timeout is set far beyond the test's duration, so the client can
// only keep flowing because enqueueing for a shadow never blocks.
func TestStalledShadowDoesNotBlockClient(t *testing.T) {
	primary := startServer(t, echo)
	shadow := stalledServer(t)
	l := startProxy(t, config.Listener{
		Primaries:          []string{primary},
		Shadows:            []string{shadow},
		ShadowWriteTimeout: config.Duration(time.Minute),
		ShadowBufferBytes:  64 << 10,
	})

	// Far more than the stalled shadow's socket buffers can absorb.
	payload := randomBytes(t, 32<<20)
	c := dialProxy(t, l)
	go func() { _, _ = c.Write(payload) }()

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("client traffic stalled behind the shadow: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("echoed bytes differ from what was sent")
	}
	if l.stats.Shadows[0].BytesDropped.Load() == 0 {
		t.Fatal("expected the stalled shadow to drop bytes")
	}
}

func TestStalledShadowIsGivenUpAfterWriteTimeout(t *testing.T) {
	primary := startServer(t, echo)
	shadow := stalledServer(t)
	l := startProxy(t, config.Listener{
		Primaries:          []string{primary},
		Shadows:            []string{shadow},
		ShadowWriteTimeout: config.Duration(100 * time.Millisecond),
	})

	c := dialProxy(t, l)
	go func() { _, _ = c.Write(make([]byte, 32<<20)) }()
	go func() { _, _ = io.Copy(io.Discard, c) }()

	eventually(t, "stalled shadow given up", func() bool {
		return l.stats.Shadows[0].Failures.Load() == 1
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
	var rec recorder
	shadow := startServer(t, rec.handle)
	l := startProxy(t, config.Listener{Primaries: []string{primary}, Shadows: []string{shadow}})

	before := settledGoroutines()
	c := dialProxy(t, l)
	roundTrip(t, c, "data")
	c.Close()

	select {
	case <-primaryClosed:
	case <-time.After(3 * time.Second):
		t.Fatal("primary connection was not closed")
	}
	eventually(t, "shadow connection closed", func() bool { return len(rec.snapshot()) == 1 })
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

func TestIdleTimeoutClosesSilentClients(t *testing.T) {
	primary := startServer(t, echo)
	l := startProxy(t, config.Listener{
		Primaries:   []string{primary},
		IdleTimeout: config.Duration(100 * time.Millisecond),
	})

	c := dialProxy(t, l)
	roundTrip(t, c, "hi")

	start := time.Now()
	if _, err := c.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("expected the proxy to close the idle client, got err=%v", err)
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("idle client closed after %s, want about 100ms", waited)
	}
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

// Many sessions stream random data at the same time. Every byte must reach
// the primary (checked through the echo) and the shadow intact and in
// order. This is the regression test for a read buffer being reused while
// an earlier chunk from it was still queued; run it with -race.
func TestConcurrentSessionsKeepStreamsIntact(t *testing.T) {
	primary := startServer(t, echo)
	var rec recorder
	shadow := startServer(t, rec.handle)
	l := startProxy(t, config.Listener{
		Primaries:         []string{primary},
		Shadows:           []string{shadow},
		ShadowBufferBytes: 8 << 20, // larger than a whole stream, so nothing may be dropped
	})

	const clients = 32
	const streamSize = 256 << 10
	want := make([][32]byte, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup

	for i := 0; i < clients; i++ {
		i := i
		stream := randomBytes(t, streamSize)
		want[i] = sha256.Sum256(stream)
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := net.Dial("tcp", l.Addr().String())
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(20 * time.Second))

			go func() { // write in random-sized pieces while reading the echo
				for off := 0; off < len(stream); {
					n := 1 + rand.Intn(4096)
					if rest := len(stream) - off; n > rest {
						n = rest
					}
					if _, err := c.Write(stream[off : off+n]); err != nil {
						return
					}
					off += n
				}
			}()

			got := make([]byte, len(stream))
			if _, err := io.ReadFull(c, got); err != nil {
				errs <- fmt.Errorf("client %d: %w", i, err)
				return
			}
			if !bytes.Equal(got, stream) {
				errs <- fmt.Errorf("client %d: echoed stream corrupted", i)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	eventually(t, "every shadow stream", func() bool { return len(rec.snapshot()) == clients })
	got := map[[32]byte]int{}
	for _, s := range rec.snapshot() {
		got[sha256.Sum256(s)]++
	}
	for i, sum := range want {
		if got[sum] == 0 {
			t.Fatalf("shadow stream of client %d is missing or corrupted", i)
		}
		got[sum]--
	}
	if d := l.stats.Shadows[0].BytesDropped.Load(); d != 0 {
		t.Fatalf("shadow dropped %d bytes, want 0", d)
	}
}

func TestShadowQueueIsBoundedAndNeverBlocks(t *testing.T) {
	target := &shadowTarget{addr: "unused:1", stats: &metrics.Shadow{}}
	s := newShadow(target, 10, quietLog)

	s.enqueue(make([]byte, 6))
	s.enqueue(make([]byte, 6)) // 12 > 10: dropped
	s.enqueue(make([]byte, 4)) // fits exactly

	if s.size != 10 || len(s.pending) != 2 {
		t.Fatalf("queued %d bytes in %d chunks, want 10 in 2", s.size, len(s.pending))
	}
	if d := target.stats.BytesDropped.Load(); d != 6 {
		t.Fatalf("dropped %d bytes, want 6", d)
	}

	s.close()
	s.enqueue(make([]byte, 1)) // after close: dropped
	if d := target.stats.BytesDropped.Load(); d != 7 {
		t.Fatalf("dropped %d bytes after close, want 7", d)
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

// stalledServer accepts connections and never reads from them, until the
// test ends.
func stalledServer(tb testing.TB) string {
	tb.Helper()
	release := make(chan struct{})
	addr := startServer(tb, func(net.Conn) { <-release })
	tb.Cleanup(func() { close(release) }) // runs before startServer's cleanup
	return addr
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

// recorder is a shadow handler that keeps every stream it receives.
type recorder struct {
	mu      sync.Mutex
	streams [][]byte
}

func (r *recorder) handle(c net.Conn) {
	data, _ := io.ReadAll(c)
	r.mu.Lock()
	r.streams = append(r.streams, data)
	r.mu.Unlock()
}

func (r *recorder) snapshot() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.streams...)
}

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

func randomBytes(tb testing.TB, n int) []byte {
	tb.Helper()
	b := make([]byte, n)
	if _, err := crand.Read(b); err != nil {
		tb.Fatal(err)
	}
	return b
}
