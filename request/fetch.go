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
	if validator.Available() && origin.Status == http.StatusNotModified && t.view.Record != nil && in.Method == http.MethodGet {
		return p.confirm(t, validator, origin)
	}
	if unconditional && origin.Status == http.StatusNotModified {
		return problem(http.StatusBadGateway, observe.Failure, "unexpected-not-modified", "origin did not provide a complete response")
	}
	if validator.Available() && t.view.Record != nil && in.Method == http.MethodHead {
		return p.confirmHead(t, validator, origin)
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

// confirmHead applies origin evidence about a stale representation to a HEAD
// request without taking a body. A 304, or a 200 that restates the same strong
// entity tag and representation length, renews the freshness metadata so a
// later GET can serve the stored bytes. Contradictory evidence (a changed Vary
// set, a different tag, or a different length) invalidates the stored variant
// so the next GET must fetch a complete origin response instead of reusing
// bytes the origin may have replaced. Evidence that is merely inconclusive
// leaves the variant for its own GET revalidation. A HEAD never stores a
// representation of its own.
func (p *Proxy) confirmHead(t *transaction, validator policy.Validator, origin upstream.Response) response {
	old := *t.view.Record
	switch origin.Status {
	case http.StatusNotModified:
		merge := upstream.MergeNotModified(old.Header, old.Identity, validator, origin)
		if merge.Decision != upstream.Validated {
			t.note(string(merge.Decision))
			// The origin answered our validator with a 304 it then could not
			// reconcile with the stored metadata. Nothing can be reused
			// safely, so drop the variant and mirror the GET fallback with an
			// unconditional origin exchange.
			p.invalidateHead(t, merge.Decision)
			return p.fetch(t, policy.Validator{}, true)
		}
		return p.renewHead(t, old, merge.Header, origin.Timing, origin)
	case http.StatusOK:
		merge := upstream.MergeHeadValidation(old.Header, old.Identity, old.Object.Bytes, validator, origin)
		if merge.Decision != upstream.Validated {
			t.note(string(merge.Decision))
			if merge.Decision == upstream.Contradicted || merge.Decision == upstream.ChangedVary {
				// The origin described different bytes than the ones stored.
				// Drop them so the next GET cannot reuse a replaced body.
				p.invalidateHead(t, merge.Decision)
			}
			return p.deliverOrigin(t, origin, true)
		}
		return p.renewHead(t, old, merge.Header, origin.Timing, origin)
	default:
		// The origin answered neither confirmation nor a complete HEAD. The
		// stored representation is left alone so its next GET can validate.
		return p.deliverOrigin(t, origin, true)
	}
}

// renewHead publishes confirmed freshness metadata and answers the HEAD from
// the saved fields without opening a body. The object reference is unchanged.
// If the local bytes cannot be offered, the variant is dropped and the origin
// answer is relayed so the next GET must obtain a complete response.
func (p *Proxy) renewHead(t *transaction, old store.Record, header http.Header, timing policy.Timing, origin upstream.Response) response {
	in := t.input
	if !p.bodyAvailable(old) {
		t.note("validated-body-unavailable")
		p.remove(t)
		return p.deliverOrigin(t, origin, true)
	}
	result := old
	result.Timing = timing
	result.Header = header
	if policy.ParseDirectives(in.Header).Has("no-store") {
		return p.cached(t, result, nil, observe.Revalidated)
	}
	receipt, err := p.cache.Refresh(in.Context(), t.view, header, timing)
	t.publication("refresh", receipt)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrConflict):
			t.note("refresh-conflict")
		case in.Context().Err() != nil:
			return canceled()
		default:
			t.note("refresh-store-error")
			p.log.Warn("store refresh", "target", in.resource.Target, "error", err)
			return problem(http.StatusBadGateway, observe.Failure, "refresh-store-error", "cache could not confirm the new metadata")
		}
	} else {
		result = *receipt.Record
	}
	return p.cached(t, result, nil, observe.Revalidated)
}

// bodyAvailable checks that the stored object can still be opened without
// reading its bytes.
func (p *Proxy) bodyAvailable(record store.Record) bool {
	lease, err := p.cache.Pin(record)
	if err != nil {
		return false
	}
	return lease.Close() == nil
}

// invalidateHead drops stored bytes a HEAD could not confirm. A changed field
// set makes every selection under the resource unreliable, so the whole
// manifest is retired; other contradictions only discard the selected variant.
func (p *Proxy) invalidateHead(t *transaction, decision upstream.Validation) {
	if decision == upstream.ChangedVary {
		p.retire(t)
		return
	}
	p.remove(t)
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
	if origin.Status != http.StatusOK {
		if origin.Status == http.StatusNotFound || origin.Status == http.StatusGone {
			p.remove(t)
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
	if !policy.ResponseEligible(origin.Status, origin.Header, origin.Timing) {
		p.remove(t)
		t.note("response-not-stored")
		return clientResult(in, r, evaluateClient)
	}
	receipt, err := p.cache.Publish(in.Context(), t.view, store.Change{
		Identity: id, Header: origin.Header, Timing: origin.Timing,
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
