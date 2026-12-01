package observe

import (
	"errors"
	"fmt"
	"net/http"

	"varydock/policy"
)

func validateAttempts(e Event) error {
	if len(e.Attempts) > 2 {
		return errors.New("too many exchanges for a v1 proxy request")
	}
	for i, a := range e.Attempts {
		if a.Method != e.Method || (a.Validator.Available() && a.Unconditional) {
			return fmt.Errorf("origin exchange %d has conflicting request facts", i+1)
		}
		if i > 0 && (!a.Unconditional || !e.Attempts[i-1].Validator.Available() ||
			e.Attempts[i-1].Status != http.StatusNotModified) {
			return fmt.Errorf("origin exchange %d cannot be a retry", i+1)
		}
		if a.Status != 0 {
			if a.Status < 200 || a.Status > 599 || !a.Timing.Valid() {
				return fmt.Errorf("origin exchange %d has invalid status or time", i+1)
			}
		} else if a.Failure == "" {
			return fmt.Errorf("origin exchange %d has no status or failure", i+1)
		}
		if a.Transport.ElapsedMicros < 0 || a.Transport.FirstByteMicros < 0 ||
			a.Transport.HeadersMicros < 0 || a.Transport.ConnectionMicros < 0 ||
			a.Transport.WireAttempts < 0 {
			return fmt.Errorf("origin exchange %d has negative transport measurements", i+1)
		}
	}
	switch e.Outcome {
	case Hit:
		if len(e.Attempts) != 0 || e.Selected == nil || *e.Selected != *e.Delivered {
			return errors.New("hit event does not agree with its selection")
		}
	case Revalidated:
		// A conditional GET confirms with a 304. A conditional HEAD can also
		// confirm when the origin restates matching metadata in a bodyless
		// 200; either way the bytes must be the selected ones.
		if len(e.Attempts) != 1 || e.Selected == nil || e.Selected.Object != e.Delivered.Object {
			return errors.New("revalidation event lacks a matching upstream confirmation")
		}
		confirmed := e.Attempts[0].Status == http.StatusNotModified ||
			(e.Method == http.MethodHead && e.Attempts[0].Status == http.StatusOK)
		if !confirmed {
			return errors.New("revalidation event lacks a matching upstream confirmation")
		}
	case Unavailable:
		if len(e.Attempts) != 0 || e.Status != http.StatusGatewayTimeout {
			return errors.New("unavailable event includes an origin exchange or wrong status")
		}
	}
	if e.Delivered != nil && e.Method == http.MethodGet && e.Status == http.StatusOK &&
		e.Outcome != Canceled && e.BodyBytes != e.Delivered.Object.Bytes {
		return errors.New("event body count disagrees with its delivered object")
	}
	if e.Decision.Mode == policy.ModeValidate && (!e.Decision.Validator.Available() || e.Selected == nil) {
		return errors.New("validation decision has no selected validator")
	}
	return nil
}
