// Package metrics keeps the proxy's counters: one set per listener, plus one
// per shadow target of that listener.
package metrics

import (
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
