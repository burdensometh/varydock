package request

import (
	"context"
	"sync"

	"varydock/policy"
)

// flight carries one shared conditional revalidation to every request that
// selected the same stale representation while the exchange was in progress.
type flight struct {
	done   chan struct{}
	result response
}

type flightGroup struct {
	mu sync.Mutex
	m  map[string]*flight
}

func newFlightGroup() *flightGroup {
	return &flightGroup{m: make(map[string]*flight)}
}

// join returns the in-progress flight for key. The first caller becomes the
// leader and performs the origin exchange; later callers wait for its result.
func (g *flightGroup) join(key string) (f *flight, leader bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if existing, ok := g.m[key]; ok {
		return existing, false
	}
	f = &flight{done: make(chan struct{})}
	g.m[key] = f
	return f, true
}

// complete retires the flight and publishes its result atomically. Any request
// that arrives after this starts a fresh flight, so a later staleness round
// performs its own exchange rather than observing an already-closed result.
func (g *flightGroup) complete(key string, f *flight, result response) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.m[key] == f {
		delete(g.m, key)
	}
	f.result = result
	close(f.done)
}

// revalidate shares one conditional GET exchange between requests that
// selected the same stale representation. Each caller still applies its own
// client conditional headers to the shared result, so one waiter can receive
// 200 and another 304. The exchange runs on a context detached from the
// leader's request: if the leader is canceled while waiters remain, the
// revalidation still completes and its result is delivered.
func (p *Proxy) revalidate(t *transaction, validator policy.Validator) response {
	key := flightKey(t)
	f, leader := p.flights.join(key)
	if leader {
		// The exchange runs on a context detached from the leader's request:
		// if the leader is canceled while other requests still wait, the
		// revalidation still completes and its result reaches the waiters.
		result := p.exchange(t, context.WithoutCancel(t.input.Context()), validator, false)
		p.flights.complete(key, f, result)
		return clientResult(t.input, result.clone(), true)
	}
	select {
	case <-f.done:
	case <-t.input.Context().Done():
		return canceled()
	}
	// The shared exchange is recorded once, on the leader's event. A waiter
	// records only that its delivery came from a shared revalidation.
	t.event.Shared = true
	return clientResult(t.input, f.result.clone(), true)
}

// flightKey groups requests that can share one exchange. The resource and
// variant identity fix the requested representation; the write flag keeps a
// client that forbids storing apart from one that allows the confirmation to
// refresh the cache entry.
func flightKey(t *transaction) string {
	write := "w"
	if t.input.rules.NoWrite {
		write = "r"
	}
	return t.input.resource.Key() + "\x00" + t.view.Record.Identity.Key + "\x00" + write
}

// clone returns a response whose header map is safe for one caller to mutate
// while delivering. Body bytes and the delivered record are read-only.
func (r response) clone() response {
	r.header = r.header.Clone()
	return r
}
