package request

import (
	"context"
	"errors"
	"net/http"

	"varydock/observe"
	"varydock/policy"
	"varydock/store"
	"varydock/upstream"
)

func (p *Proxy) fetch(t *transaction, validator policy.Validator, unconditional bool) response {
	in := t.input
	attempt := observe.Attempt{Method: in.Method, Validator: validator, Unconditional: unconditional}
	origin, err := p.origin.Fetch(in.Context(), upstream.Plan{
		Method: in.Method, Target: targetCopy(in.URL), Header: in.Header,
		Validator: validator, Unconditional: unconditional,
	})
	attempt.Timing = origin.Timing
	attempt.Transport = origin.Transport
	attempt.Status = origin.Status
	if err != nil {
		attempt.Failure = upstream.Classify(err)
		t.event.Attempts = append(t.event.Attempts, attempt)
		return originFailure(in.Context(), attempt.Failure)
	}
	t.event.Attempts = append(t.event.Attempts, attempt)
	if validator.Available() && origin.Status == http.StatusNotModified && t.view.Record != nil {
		return p.confirm(t, validator, origin)
	}
	if unconditional && origin.Status == http.StatusNotModified {
		return problem(http.StatusBadGateway, observe.Failure, "unexpected-not-modified", "origin did not provide a complete response")
	}
	return p.deliverOrigin(t, origin, unconditional || validator.Available())
}

func (p *Proxy) confirm(t *transaction, validator policy.Validator, origin upstream.Response) response {
	in := t.input
	old := *t.view.Record
	merge := upstream.MergeNotModified(old.Header, old.Identity, validator, origin)
	if merge.Decision != upstream.Validated {
		t.note(string(merge.Decision))
		return p.fetch(t, policy.Validator{}, true)
	}
	body, err := p.cache.Read(old)
	if err != nil {
		t.note("validated-body-unavailable")
		return p.fetch(t, policy.Validator{}, true)
	}
	result := old
	result.Timing = origin.Timing
	result.Header = merge.Header
	if in.rules.NoWrite {
		return p.cached(t, result, body, observe.Revalidated)
	}
	receipt, err := p.cache.Refresh(in.Context(), t.view, merge.Header, origin.Timing)
	t.publication("refresh", receipt)
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			t.note("refresh-conflict")
			return p.cached(t, result, body, observe.Revalidated)
		}
		if in.Context().Err() != nil {
			return canceled()
		}
		t.note("refresh-store-error")
		p.log.Warn("store refresh", "target", in.resource.Target, "error", err)
		return problem(http.StatusBadGateway, observe.Failure, "refresh-store-error", "cache could not confirm the new metadata")
	}
	return p.cached(t, *receipt.Record, body, observe.Revalidated)
}

func (p *Proxy) deliverOrigin(t *transaction, origin upstream.Response, evaluateClient bool) response {
	in := t.input
	outcome := observe.Miss
	if in.rules.Bypass || in.Method == http.MethodHead {
		outcome = observe.Bypass
	}
	r := response{status: origin.Status, header: origin.Header, body: origin.Body, outcome: outcome}
	if in.Context().Err() != nil {
		return canceled()
	}
	if in.rules.Bypass || in.Method != http.MethodGet || in.rules.NoWrite {
		return clientResult(in, r, evaluateClient)
	}
	if !policy.ResponseEligible(origin.Status, origin.Header, origin.Timing) {
		switch origin.Status {
		case http.StatusOK:
			p.remove(t)
			t.note("response-not-stored")
			return clientResult(in, r, evaluateClient)
		case http.StatusNotFound, http.StatusGone:
			// A 404 or 410 without an explicit shared lifetime is not stored;
			// any older variant this request matched is now superseded.
			if t.view.Record != nil {
				p.remove(t)
			}
		}
		return r
	}
	id, err := upstream.Identity(origin.Header, in.Header)
	if err != nil {
		if t.view.Record != nil {
			p.retire(t)
		}
		t.note("unusable-vary")
		return clientResult(in, r, evaluateClient)
	}
	receipt, err := p.cache.Publish(in.Context(), t.view, store.Change{
		Identity: id, Status: origin.Status, Header: origin.Header, Timing: origin.Timing,
	}, origin.Body)
	t.publication("publish", receipt)
	if err == nil {
		r.delivered = receipt.Record
	} else {
		p.publishFailure(t, err)
	}
	if in.Context().Err() != nil {
		return canceled()
	}
	return clientResult(in, r, evaluateClient)
}

func (p *Proxy) publishFailure(t *transaction, err error) {
	switch {
	case errors.Is(err, store.ErrModeChanged):
		t.note("vary-mode-changed")
		p.retire(t)
	case errors.Is(err, store.ErrConflict):
		t.note("publish-conflict")
	case errors.Is(err, store.ErrTooLarge):
		t.note("object-size-limit")
	default:
		t.note("publish-store-error")
		p.log.Warn("store publish", "target", t.input.resource.Target, "error", err)
	}
}

func (p *Proxy) retire(t *transaction) {
	receipt, err := p.cache.Retire(t.input.Context(), t.view)
	t.publication("retire", receipt)
	if err != nil && !errors.Is(err, store.ErrConflict) {
		p.log.Warn("store retire", "target", t.input.resource.Target, "error", err)
	}
}

func (p *Proxy) remove(t *transaction) {
	receipt, err := p.cache.Remove(t.input.Context(), t.view)
	t.publication("remove", receipt)
	if err != nil && !errors.Is(err, store.ErrConflict) {
		p.log.Warn("store remove", "target", t.input.resource.Target, "error", err)
	}
}

func originFailure(ctx context.Context, reason string) response {
	if ctx.Err() != nil {
		return canceled()
	}
	if reason == "origin-timeout" {
		return problem(http.StatusGatewayTimeout, observe.Failure, reason, "origin response timed out")
	}
	return problem(http.StatusBadGateway, observe.Failure, reason, "origin response unavailable")
}
