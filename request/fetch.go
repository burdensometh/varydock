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

// fetch performs an origin exchange for one transaction and applies that
// transaction's client conditional headers to the result.
func (p *Proxy) fetch(t *transaction, validator policy.Validator, unconditional bool) response {
	result := p.exchange(t, t.input.Context(), validator, unconditional)
	return clientResult(t.input, result, unconditional || validator.Available())
}

// exchange performs the origin exchange and returns a response that has not
// yet been evaluated against a client's own conditional headers. A shared
// revalidation uses the same result for several requests, each of which applies
// its own conditionals afterwards.
func (p *Proxy) exchange(t *transaction, ctx context.Context, validator policy.Validator, unconditional bool) response {
	in := t.input
	attempt := observe.Attempt{Method: in.Method, Validator: validator, Unconditional: unconditional}
	origin, err := p.origin.Fetch(ctx, upstream.Plan{
		Method: in.Method, Target: targetCopy(in.URL), Header: in.Header,
		Validator: validator, Unconditional: unconditional,
	})
	attempt.Timing = origin.Timing
	attempt.Transport = origin.Transport
	attempt.Status = origin.Status
	if err != nil {
		attempt.Failure = upstream.Classify(err)
		t.event.Attempts = append(t.event.Attempts, attempt)
		return originFailure(ctx, attempt.Failure)
	}
	t.event.Attempts = append(t.event.Attempts, attempt)
	if validator.Available() && origin.Status == http.StatusNotModified && t.view.Record != nil {
		return p.confirm(t, ctx, validator, origin)
	}
	if unconditional && origin.Status == http.StatusNotModified {
		return problem(http.StatusBadGateway, observe.Failure, "unexpected-not-modified", "origin did not provide a complete response")
	}
	return p.deliverOrigin(t, ctx, origin)
}

func (p *Proxy) confirm(t *transaction, ctx context.Context, validator policy.Validator, origin upstream.Response) response {
	in := t.input
	old := *t.view.Record
	merge := upstream.MergeNotModified(old.Header, old.Identity, validator, origin)
	if merge.Decision != upstream.Validated {
		t.note(string(merge.Decision))
		return p.exchange(t, ctx, policy.Validator{}, true)
	}
	body, err := p.cache.Read(old)
	if err != nil {
		t.note("validated-body-unavailable")
		return p.exchange(t, ctx, policy.Validator{}, true)
	}
	result := old
	result.Timing = origin.Timing
	result.Header = merge.Header
	if in.rules.NoWrite {
		return p.cachedResult(result, body, observe.Revalidated)
	}
	receipt, err := p.cache.Refresh(ctx, t.view, merge.Header, origin.Timing)
	t.publication("refresh", receipt)
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			t.note("refresh-conflict")
			return p.cachedResult(result, body, observe.Revalidated)
		}
		if ctx.Err() != nil {
			return canceled()
		}
		t.note("refresh-store-error")
		p.log.Warn("store refresh", "target", in.resource.Target, "error", err)
		return problem(http.StatusBadGateway, observe.Failure, "refresh-store-error", "cache could not confirm the new metadata")
	}
	return p.cachedResult(*receipt.Record, body, observe.Revalidated)
}

func (p *Proxy) deliverOrigin(t *transaction, ctx context.Context, origin upstream.Response) response {
	in := t.input
	outcome := observe.Miss
	if in.rules.Bypass || in.Method == http.MethodHead {
		outcome = observe.Bypass
	}
	r := response{status: origin.Status, header: origin.Header, body: origin.Body, outcome: outcome}
	if ctx.Err() != nil {
		return canceled()
	}
	if in.rules.Bypass || in.Method != http.MethodGet || in.rules.NoWrite {
		return r
	}
	if origin.Status != http.StatusOK {
		if origin.Status == http.StatusNotFound || origin.Status == http.StatusGone {
			p.remove(t, ctx)
		}
		return r
	}
	id, err := upstream.Identity(origin.Header, in.Header)
	if err != nil {
		if t.view.Record != nil {
			p.retire(t, ctx)
		}
		t.note("unusable-vary")
		return r
	}
	if !policy.ResponseEligible(origin.Status, origin.Header, origin.Timing) {
		p.remove(t, ctx)
		t.note("response-not-stored")
		return r
	}
	receipt, err := p.cache.Publish(ctx, t.view, store.Change{
		Identity: id, Header: origin.Header, Timing: origin.Timing,
	}, origin.Body)
	t.publication("publish", receipt)
	if err == nil {
		r.delivered = receipt.Record
	} else {
		p.publishFailure(t, ctx, err)
	}
	if ctx.Err() != nil {
		return canceled()
	}
	return r
}

func (p *Proxy) publishFailure(t *transaction, ctx context.Context, err error) {
	switch {
	case errors.Is(err, store.ErrModeChanged):
		t.note("vary-mode-changed")
		p.retire(t, ctx)
	case errors.Is(err, store.ErrConflict):
		t.note("publish-conflict")
	case errors.Is(err, store.ErrTooLarge):
		t.note("object-size-limit")
	default:
		t.note("publish-store-error")
		p.log.Warn("store publish", "target", t.input.resource.Target, "error", err)
	}
}

func (p *Proxy) retire(t *transaction, ctx context.Context) {
	receipt, err := p.cache.Retire(ctx, t.view)
	t.publication("retire", receipt)
	if err != nil && !errors.Is(err, store.ErrConflict) {
		p.log.Warn("store retire", "target", t.input.resource.Target, "error", err)
	}
}

func (p *Proxy) remove(t *transaction, ctx context.Context) {
	receipt, err := p.cache.Remove(ctx, t.view)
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
