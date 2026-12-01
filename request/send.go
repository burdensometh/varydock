package request

import (
	"net/http"
	"strconv"

	"varydock/observe"
	"varydock/policy"
	"varydock/store"
)

const responseLabel = "X-Varydock-Cache"

func (p *Proxy) cached(t *transaction, record store.Record, lease *store.Lease, outcome observe.Outcome) response {
	headers := record.Header.Clone()
	headers.Set("Age", strconv.FormatInt(policy.CurrentAge(headers, record.Timing, p.now()).Seconds, 10))
	headers.Set("Content-Length", strconv.FormatInt(record.Object.Bytes, 10))
	return clientResult(t.input, response{
		status: http.StatusOK, header: headers, stream: lease,
		outcome: outcome, delivered: &record,
	}, true)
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
	if result.stream != nil {
		// The lease pins the delivered generation's object until the body is
		// sent or the response is dropped. The receiver is captured now, so a
		// canceled result below cannot leak the file.
		defer result.stream.Close()
	}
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
	case method != http.MethodHead && result.stream == nil:
		w.Header().Set("Content-Length", strconv.Itoa(len(result.body)))
	}
	w.WriteHeader(result.status)
	if method == http.MethodHead || result.status == http.StatusNotModified || result.status == http.StatusNoContent {
		return 0, nil
	}
	if result.stream != nil {
		written, err := result.stream.WriteTo(w)
		return int(written), err
	}
	if len(result.body) == 0 {
		return 0, nil
	}
	return w.Write(result.body)
}
