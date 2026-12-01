package request

import (
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"varydock/observe"
	"varydock/policy"
	"varydock/store"
	"varydock/upstream"
)

type Config struct {
	Cache   *store.Cache
	Origin  *upstream.Client
	Journal *observe.Journal
	Now     func() time.Time
	Log     *slog.Logger
	Gate    *Gate
}

type Proxy struct {
	cache   *store.Cache
	origin  *upstream.Client
	journal *observe.Journal
	now     func() time.Time
	log     *slog.Logger
	gate    *Gate
}

func New(config Config) (*Proxy, error) {
	if config.Cache == nil || config.Origin == nil || config.Journal == nil {
		return nil, errors.New("proxy requires a store, origin and event journal")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Log == nil {
		config.Log = slog.Default()
	}
	return &Proxy{cache: config.Cache, origin: config.Origin, journal: config.Journal, now: config.Now, log: config.Log, gate: config.Gate}, nil
}

type incoming struct {
	*http.Request
	resource      store.Resource
	selectHeaders http.Header
	rules         policy.RequestRules
}

func readRequest(r *http.Request, origin string) (incoming, error) {
	if r.URL == nil || r.URL.IsAbs() || r.URL.Host != "" || r.URL.Opaque != "" ||
		r.URL.Fragment != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		return incoming{}, errors.New("expected an origin-form GET or HEAD without a request body")
	}
	key := store.Resource{Origin: origin, Target: r.URL.RequestURI()}
	if err := key.Validate(); err != nil {
		return incoming{}, err
	}
	return incoming{Request: r, resource: key, selectHeaders: upstream.RequestHeaders(r.Header),
		rules: policy.Rules(r.Method, r.Header)}, nil
}

type response struct {
	status    int
	header    http.Header
	body      []byte
	outcome   observe.Outcome
	delivered *store.Record
	failure   string
}

type transaction struct {
	input incoming
	event observe.Event
	view  store.View
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "VaryDock handles GET and HEAD", http.StatusMethodNotAllowed)
		return
	}
	in, err := readRequest(r, p.origin.Origin())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	t := &transaction{input: in, event: observe.Event{
		At: p.now().UTC(), Resource: in.resource, Method: r.Method, Rules: in.rules,
	}}
	if p.gate != nil {
		delay, err := p.gate.enter(r.Context())
		t.event.QueueMicros = delay.Microseconds()
		if err != nil {
			p.finish(w, t, admissionFailure(err))
			return
		}
		defer p.gate.leave()
		// Freshness is evaluated after waiting for the execution slot.
		t.event.At = p.now().UTC()
	}
	result := p.resolve(t)
	p.finish(w, t, result)
}

func admissionFailure(err error) response {
	if errors.Is(err, ErrBusy) || errors.Is(err, ErrWait) {
		r := problem(http.StatusServiceUnavailable, observe.Failure, "request-capacity", err.Error())
		r.header.Set("Retry-After", "1")
		return r
	}
	return canceled()
}

func (p *Proxy) resolve(t *transaction) response {
	in := t.input
	t.view = store.View{Resource: in.resource}
	if !in.rules.Bypass {
		t.view = p.cache.Select(in.resource, in.selectHeaders)
	}
	if bad := t.view.Corruption(); bad != nil {
		// The resource's segmented metadata failed verification. Never
		// assemble a representation from the bad segment: fall back to the
		// origin, or report unavailable without an origin call when the
		// request pins itself to the cache.
		t.note("segment-corrupt")
		if in.rules.OnlyCached {
			return problem(http.StatusGatewayTimeout, observe.Unavailable, "only-if-cached", "cached metadata failed verification")
		}
		return p.fetch(t, policy.Validator{}, true)
	}
	var rep *policy.Representation
	if record := t.view.Record; record != nil {
		rep = &policy.Representation{Header: record.Header, Timing: record.Timing}
	}
	decision := policy.Decide(in.Method, in.rules, rep, t.event.At)
	t.event.Decision = decision
	t.event.Compared = t.view.Compared
	t.event.Selected = observe.SubjectOf(t.view.Record)
	switch decision.Mode {
	case policy.ModeUnavailable:
		return problem(http.StatusGatewayTimeout, observe.Unavailable, "only-if-cached", "no reusable cached response")
	case policy.ModeUse:
		body, err := p.readBody(in.Method, *t.view.Record)
		if err == nil {
			return p.cached(t, *t.view.Record, body, observe.Hit)
		}
		t.note("cached-body-unavailable")
		if in.rules.OnlyCached {
			return problem(http.StatusGatewayTimeout, observe.Unavailable, "cached-body-unavailable", "cached response body is unavailable")
		}
		return p.fetch(t, policy.Validator{}, true)
	default:
		return p.fetch(t, decision.Validator, false)
	}
}

func (p *Proxy) readBody(method string, record store.Record) ([]byte, error) {
	if method != http.MethodHead {
		return p.cache.Read(record)
	}
	lease, err := p.cache.Pin(record)
	if err != nil {
		return nil, err
	}
	return nil, lease.Close()
}

func (t *transaction) note(reason string) {
	if t.event.Failure == "" {
		t.event.Failure = reason
	}
}

func (t *transaction) publication(kind string, receipt store.Receipt) {
	if receipt.Revision == 0 {
		return
	}
	t.event.Publication = &observe.Publication{Kind: kind, Revision: receipt.Revision, Durable: receipt.Durable}
}

func targetCopy(u *url.URL) *url.URL {
	return &url.URL{Path: u.Path, RawPath: u.RawPath, RawQuery: u.RawQuery, ForceQuery: u.ForceQuery}
}
