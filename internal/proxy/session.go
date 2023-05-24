package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// readBufferSize is the read buffer of each direction of a session. Devices
// usually send frames far smaller than this, so it keeps an idle session
// cheap while still moving bulk data efficiently.
const readBufferSize = 16 << 10

// serveConn runs one session. It dials a primary and relays both directions
// until either side disconnects or the proxy shuts down.
func (l *Listener) serveConn(ctx context.Context, client net.Conn) {
	start := time.Now()
	log := l.log.With("session", l.nextID.Add(1), "client", client.RemoteAddr().String())

	l.stats.ConnectionsTotal.Add(1)
	l.stats.ConnectionsActive.Add(1)
	defer l.stats.ConnectionsActive.Add(-1)
	defer client.Close()

	primary, err := l.dialPrimary(ctx, log)
	if err != nil {
		l.stats.PrimaryUnavailable.Add(1)
		log.Warn("no primary reachable, closing client", "err", err)
		return
	}
	defer primary.Close()
	log = log.With("primary", primary.RemoteAddr().String())
	log.Debug("session opened")

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Closing both sockets unblocks whichever direction is still reading.
	// It runs when either direction ends, or when the proxy shuts down.
	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			client.Close()
			primary.Close()
		})
	}
	go func() {
		<-ctx.Done()
		closeBoth()
	}()

	var wg sync.WaitGroup
	var down int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer closeBoth()
		down, _ = l.relayDownstream(client, primary)
	}()

	up, upErr := l.relayUpstream(client, primary)
	closeBoth()
	wg.Wait()

	log.Debug("session closed",
		"reason", closeReason(upErr),
		"duration", time.Since(start).Round(time.Millisecond),
		"bytes_up", up,
		"bytes_down", down)
}

// relayUpstream copies client -> primary.
//
// The primary write is synchronous. A slow primary therefore slows the
// client through normal TCP backpressure, and the read buffer is never
// reused while a write from it is still pending.
func (l *Listener) relayUpstream(client, primary net.Conn) (int64, error) {
	buf := make([]byte, readBufferSize)
	var total int64

	for {
		n, err := client.Read(buf)
		if n > 0 {
			if _, werr := primary.Write(buf[:n]); werr != nil {
				return total, fmt.Errorf("write to primary: %w", werr)
			}
			total += int64(n)
			l.stats.BytesUpstream.Add(int64(n))
		}
		if err != nil {
			return total, err
		}
	}
}

// relayDownstream copies primary -> client. Primaries are the only upstreams
// whose bytes ever reach the client.
func (l *Listener) relayDownstream(client, primary net.Conn) (int64, error) {
	buf := make([]byte, readBufferSize)
	var total int64

	for {
		n, err := primary.Read(buf)
		if n > 0 {
			if _, werr := client.Write(buf[:n]); werr != nil {
				return total, fmt.Errorf("write to client: %w", werr)
			}
			total += int64(n)
			l.stats.BytesDownstream.Add(int64(n))
		}
		if err != nil {
			return total, err
		}
	}
}

// closeReason turns the error that ended the client->primary direction into
// a short label for the session log.
func closeReason(err error) string {
	switch {
	case err == nil, errors.Is(err, io.EOF):
		return "client closed"
	case errors.Is(err, net.ErrClosed):
		return "primary closed or proxy shutting down"
	default:
		return err.Error()
	}
}
