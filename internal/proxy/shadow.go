package proxy

import (
	"context"
	"io"
	"net"
	"sync"
	"time"

	"golang.org/x/exp/slog"
)

// shadow mirrors one session's client bytes to one shadow upstream.
//
// It is lossy on purpose. Chunks wait in a queue capped in bytes, and
// enqueue never blocks, so a slow, stalled or unreachable shadow can only
// lose its own copy of the traffic. It can never slow down the client or
// the primary. Chunks that arrive while the shadow is still dialing are
// kept, so the shadow still sees the start of the stream, which is usually
// the device's login or handshake frame.
//
// The queue holds nothing until there is traffic, so an idle session pays
// no per-shadow buffer.
type shadow struct {
	target   *shadowTarget
	maxBytes int
	log      *slog.Logger

	mu      sync.Mutex
	pending [][]byte
	size    int  // bytes in pending
	closed  bool // the session ended: flush pending, then exit
	dead    bool // dial or write failed: drop everything from now on

	wake chan struct{} // capacity 1: "pending or closed changed"
}

func newShadow(target *shadowTarget, maxBytes int, log *slog.Logger) *shadow {
	return &shadow{
		target:   target,
		maxBytes: maxBytes,
		log:      log.With("shadow", target.addr),
		wake:     make(chan struct{}, 1),
	}
}

// enqueue queues chunk without blocking, or drops it when the queue is full
// or the shadow is down. chunk is shared with the session's other shadows
// and must not be modified afterwards.
func (s *shadow) enqueue(chunk []byte) {
	s.mu.Lock()
	if s.dead || s.closed || s.size+len(chunk) > s.maxBytes {
		s.mu.Unlock()
		s.target.stats.BytesDropped.Add(int64(len(chunk)))
		return
	}
	s.pending = append(s.pending, chunk)
	s.size += len(chunk)
	s.mu.Unlock()
	s.signal()
}

// close marks the end of the session. run flushes what is queued and exits.
func (s *shadow) close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.signal()
}

func (s *shadow) signal() {
	select {
	case s.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// run dials the shadow and writes queued chunks until close is called or a
// dial or write fails.
//
// A failed shadow stays down for the rest of the session and is not
// redialed. Device protocols are stateful (login, handshake, sequence
// numbers), so reconnecting mid-stream would feed the shadow frames it
// cannot interpret. The shadow rejoins on the client's next connection.
func (s *shadow) run(ctx context.Context, dialer *net.Dialer, writeTimeout time.Duration) {
	conn, err := dialer.DialContext(ctx, "tcp", s.target.addr)
	if err != nil {
		s.fail(ctx, "dial", err)
		return
	}
	if s.target.down.CompareAndSwap(true, false) {
		s.log.Info("shadow reachable again")
	}
	// Abort a blocked write when the proxy shuts down.
	finished := make(chan struct{})
	defer close(finished)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-finished:
		}
	}()

	// Read and discard whatever the shadow sends back. Its replies must never
	// reach the client, and reading them keeps the shadow from blocking on a
	// full send buffer.
	discarded := make(chan struct{})
	go func() {
		defer close(discarded)
		_, _ = io.Copy(io.Discard, conn)
	}()
	defer func() {
		conn.Close()
		<-discarded
	}()

	for {
		<-s.wake

		s.mu.Lock()
		batch, size, closed := s.pending, s.size, s.closed
		s.pending, s.size = nil, 0
		s.mu.Unlock()

		if len(batch) > 0 {
			if writeTimeout > 0 {
				_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			}
			bufs := net.Buffers(batch)
			n, err := bufs.WriteTo(conn) // a single writev for the whole batch
			s.target.stats.BytesMirrored.Add(n)
			if err != nil {
				s.target.stats.BytesDropped.Add(int64(size) - n)
				s.fail(ctx, "write", err)
				return
			}
		}
		if closed {
			return
		}
	}
}

// fail marks the shadow dead for the rest of the session and frees whatever
// is still queued. Errors caused by the proxy shutting down are not counted.
func (s *shadow) fail(ctx context.Context, op string, err error) {
	s.mu.Lock()
	s.dead = true
	dropped := s.size
	s.pending, s.size = nil, 0
	s.mu.Unlock()
	s.target.stats.BytesDropped.Add(int64(dropped))

	if ctx.Err() != nil {
		return
	}
	s.target.stats.Failures.Add(1)
	if s.target.down.CompareAndSwap(false, true) {
		s.log.Warn("shadow failed, mirroring stopped for this session; repeats are logged at debug level",
			"op", op, "err", err)
	} else {
		s.log.Debug("shadow failed, mirroring stopped for this session", "op", op, "err", err)
	}
}
