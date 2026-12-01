package request

import (
	"net/http"
	"strconv"

	"varydock/observe"
	"varydock/policy"
	"varydock/store"
)

const responseLabel = "X-Varydock-Cache"

func (p *Proxy) cached(t *transaction, record store.Record, body []byte, outcome observe.Outcome) response {
	return clientResult(t.input, p.cachedResult(record, body, outcome), true)
}

// cachedResult builds a delivery from a stored record without applying the
// caller's client conditional headers. A shared revalidation hands the same
// result to several requests, each of which evaluates its own conditionals.
func (p *Proxy) cachedResult(record store.Record, body []byte, outcome observe.Outcome) response {
	headers := record.Header.Clone()
	headers.Set("Age", strconv.FormatInt(policy.CurrentAge(headers, record.Timing, p.now()).Seconds, 10))
	headers.Set("Content-Length", strconv.FormatInt(record.Object.Bytes, 10))
	return response{
		status: http.StatusOK, header: headers, body: body,
		outcome: outcome, delivered: &record,
	}
}

func clientResult(in incoming, r response, evaluate bool) response {
	if evaluate && r.status == http.StatusOK && policy.NotModified(in.Header, r.header) {
		r.status = http.StatusNotModified
		r.body = nil
		r.header = conditionalHeaders(r.header)
	}
	return r
}

func conditionalHeaders(source http.Header) http.Header {
	h := make(http.Header)
	for _, name := range []string{"Age", "Cache-Control", "Content-Location", "Date", "Etag", "Expires", "Vary"} {
		for _, value := range source.Values(name) {
			h.Add(name, value)
		}
	}
	return h
}

func problem(status int, outcome observe.Outcome, reason, message string) response {
	headers := make(http.Header)
	headers.Set("Content-Type", "text/plain; charset=utf-8")
	headers.Set("Cache-Control", "no-store")
	return response{status: status, header: headers, outcome: outcome, body: []byte(message + "\n"), failure: reason}
}

func canceled() response {
	return response{outcome: observe.Canceled, failure: "downstream-canceled"}
}

func (p *Proxy) finish(w http.ResponseWriter, t *transaction, result response) {
	if t.input.Context().Err() != nil {
		result = canceled()
	}
	t.event.Outcome = result.outcome
	t.event.Status = result.status
	t.event.Delivered = observe.SubjectOf(result.delivered)
	t.note(result.failure)
	if result.status != 0 {
		result.header.Add("Cache-Status", cacheStatus(t, result, p.now()))
		written, err := send(w, t.input.Method, result)
		t.event.BodyBytes = int64(written)
		if err != nil {
			t.event.Outcome = observe.Canceled
			t.note("downstream-write-failed")
		}
	}
	if _, err := p.journal.Append(t.event); err != nil {
		p.log.Error("append request event", "target", t.input.resource.Target, "error", err)
	}
}

func send(w http.ResponseWriter, method string, result response) (int, error) {
	for name, values := range result.header {
		w.Header()[name] = append([]string(nil), values...)
	}
	w.Header().Set(responseLabel, string(result.outcome))
	switch {
	case result.status == http.StatusNotModified || result.status == http.StatusNoContent:
		w.Header().Del("Content-Length")
	case method != http.MethodHead:
		w.Header().Set("Content-Length", strconv.Itoa(len(result.body)))
	}
	w.WriteHeader(result.status)
	if method == http.MethodHead || result.status == http.StatusNotModified || result.status == http.StatusNoContent || len(result.body) == 0 {
		return 0, nil
	}
	return w.Write(result.body)
}
