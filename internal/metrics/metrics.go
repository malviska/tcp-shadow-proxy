// Package metrics keeps the proxy's counters and renders them in the
// Prometheus text exposition format, with no third-party dependencies.
package metrics

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

// Listener holds the counters of one listening address.
type Listener struct {
	Name string

	ConnectionsTotal    atomic.Int64 // client connections accepted
	ConnectionsActive   atomic.Int64 // sessions currently open
	PrimaryDialFailures atomic.Int64 // failed primary dials, including ones that failed over
	PrimaryUnavailable  atomic.Int64 // clients closed because no primary was reachable
	BytesUpstream       atomic.Int64 // client -> primary
	BytesDownstream     atomic.Int64 // primary -> client

	Shadows []*Shadow
}

// Shadow holds the counters of one shadow target of a listener, summed over
// all of that listener's sessions.
type Shadow struct {
	Addr string

	BytesMirrored atomic.Int64 // bytes written to the shadow
	BytesDropped  atomic.Int64 // bytes not mirrored: buffer full or shadow down
	Failures      atomic.Int64 // dial or write failures; each ends one session's mirror
}

// Registry is the set of listeners exposed on /metrics.
type Registry struct {
	mu        sync.Mutex
	listeners []*Listener
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{} }

// NewListener registers counters for a listener and its shadow targets.
func (r *Registry) NewListener(name string, shadows []string) *Listener {
	l := &Listener{Name: name}
	for _, addr := range shadows {
		l.Shadows = append(l.Shadows, &Shadow{Addr: addr})
	}
	r.mu.Lock()
	r.listeners = append(r.listeners, l)
	r.mu.Unlock()
	return l
}

// Handler serves the registry in the Prometheus text format.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = r.WritePrometheus(w)
	})
}

// WritePrometheus writes every metric family to w.
func (r *Registry) WritePrometheus(w io.Writer) error {
	r.mu.Lock()
	listeners := append([]*Listener(nil), r.listeners...)
	r.mu.Unlock()

	bw := bufio.NewWriter(w)

	perListener := func(name, typ, help string, value func(*Listener) int64) {
		writeHeader(bw, name, typ, help)
		for _, l := range listeners {
			fmt.Fprintf(bw, "%s{listener=\"%s\"} %d\n", name, escape(l.Name), value(l))
		}
	}
	perShadow := func(name, help string, value func(*Shadow) int64) {
		writeHeader(bw, name, "counter", help)
		for _, l := range listeners {
			for _, s := range l.Shadows {
				fmt.Fprintf(bw, "%s{listener=\"%s\",shadow=\"%s\"} %d\n",
					name, escape(l.Name), escape(s.Addr), value(s))
			}
		}
	}

	perListener("shadowproxy_connections_total", "counter", "Client connections accepted.",
		func(l *Listener) int64 { return l.ConnectionsTotal.Load() })
	perListener("shadowproxy_connections_active", "gauge", "Sessions currently open.",
		func(l *Listener) int64 { return l.ConnectionsActive.Load() })
	perListener("shadowproxy_primary_dial_failures_total", "counter", "Failed dials to a primary, including ones that failed over to another primary.",
		func(l *Listener) int64 { return l.PrimaryDialFailures.Load() })
	perListener("shadowproxy_primary_unavailable_total", "counter", "Client connections closed because no primary was reachable.",
		func(l *Listener) int64 { return l.PrimaryUnavailable.Load() })
	perListener("shadowproxy_upstream_bytes_total", "counter", "Bytes relayed from clients to primaries.",
		func(l *Listener) int64 { return l.BytesUpstream.Load() })
	perListener("shadowproxy_downstream_bytes_total", "counter", "Bytes relayed from primaries to clients.",
		func(l *Listener) int64 { return l.BytesDownstream.Load() })

	perShadow("shadowproxy_shadow_bytes_total", "Bytes mirrored to a shadow.",
		func(s *Shadow) int64 { return s.BytesMirrored.Load() })
	perShadow("shadowproxy_shadow_dropped_bytes_total", "Bytes not mirrored because the shadow's buffer was full or the shadow was down.",
		func(s *Shadow) int64 { return s.BytesDropped.Load() })
	perShadow("shadowproxy_shadow_failures_total", "Shadow dial or write failures. Each one stops mirroring for one session.",
		func(s *Shadow) int64 { return s.Failures.Load() })

	writeHeader(bw, "shadowproxy_goroutines", "gauge", "Goroutines in the process.")
	fmt.Fprintf(bw, "shadowproxy_goroutines %d\n", runtime.NumGoroutine())

	return bw.Flush()
}

func writeHeader(w io.Writer, name, typ, help string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func escape(v string) string { return labelEscaper.Replace(v) }
