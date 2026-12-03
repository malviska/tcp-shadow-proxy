package proxy

import (
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/malviska/tcp-shadow-proxy/internal/config"
)

// BenchmarkRoundTrip measures the latency the proxy adds to a small
// request/reply exchange, the typical device pattern (frame in, ACK out).
func BenchmarkRoundTrip(b *testing.B) {
	run := func(b *testing.B, addr string) {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			b.Fatal(err)
		}
		defer c.Close()
		msg, got := make([]byte, 64), make([]byte, 64)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := c.Write(msg); err != nil {
				b.Fatal(err)
			}
			if _, err := io.ReadFull(c, got); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.Run("direct", func(b *testing.B) {
		run(b, startServer(b, echo))
	})
	for _, shadows := range []int{0, 2} {
		b.Run(fmt.Sprintf("proxied/shadows=%d", shadows), func(b *testing.B) {
			l := startProxy(b, config.Listener{
				Primaries: []string{startServer(b, echo)},
				Shadows:   sinks(b, shadows),
			})
			run(b, l.Addr().String())
		})
	}
}

// BenchmarkUpstream measures client -> primary throughput with 4 KiB writes
// and zero, one or two shadows. Primary and shadows discard what they read.
func BenchmarkUpstream(b *testing.B) {
	for _, shadows := range []int{0, 1, 2} {
		b.Run(fmt.Sprintf("shadows=%d", shadows), func(b *testing.B) {
			l := startProxy(b, config.Listener{
				Primaries:         []string{startServer(b, discard)},
				Shadows:           sinks(b, shadows),
				ShadowBufferBytes: 4 << 20,
			})
			c, err := net.Dial("tcp", l.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			defer c.Close()

			chunk := make([]byte, 4<<10)
			want := int64(b.N) * int64(len(chunk))
			b.SetBytes(int64(len(chunk)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := c.Write(chunk); err != nil {
					b.Fatal(err)
				}
			}
			for l.stats.BytesUpstream.Load() < want { // until the primary has it all
				time.Sleep(50 * time.Microsecond)
			}
			b.StopTimer()

			var dropped int64
			for _, s := range l.stats.Shadows {
				dropped += s.BytesDropped.Load()
			}
			if shadows > 0 {
				b.ReportMetric(100*float64(dropped)/float64(want*int64(shadows)), "%shadow-dropped")
			}
		})
	}
}

func discard(c net.Conn) { _, _ = io.Copy(io.Discard, c) }

func sinks(tb testing.TB, n int) []string {
	addrs := make([]string, n)
	for i := range addrs {
		addrs[i] = startServer(tb, discard)
	}
	return addrs
}
