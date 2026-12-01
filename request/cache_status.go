package request

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"varydock/observe"
	"varydock/policy"
)

func cacheStatus(t *transaction, r response, now time.Time) string {
	status := strings.Builder{}
	status.WriteString("VaryDock")
	switch {
	case t.event.Shared:
		status.WriteString("; detail=\"shared-revalidation\"")
	case r.outcome == observe.Hit:
		status.WriteString("; hit")
	case r.failure == "request-capacity":
		status.WriteString("; detail=\"request-capacity\"")
	case len(t.event.Attempts) == 0:
		// Cache-Status can identify an only-if-cached failure without
		// claiming an upstream exchange occurred.
		status.WriteString("; detail=\"only-if-cached\"")
	default:
		status.WriteString("; fwd=")
		status.WriteString(forwardReason(t))
		attempt := t.event.Attempts[len(t.event.Attempts)-1]
		if attempt.Status != 0 {
			status.WriteString("; fwd-status=")
			status.WriteString(strconv.Itoa(attempt.Status))
		}
		if t.event.Publication != nil && t.event.Publication.Durable &&
			(t.event.Publication.Kind == "publish" || t.event.Publication.Kind == "refresh") {
			status.WriteString("; stored")
		}
	}
	if r.delivered != nil {
		rep := policy.Representation{Header: r.delivered.Header, Timing: r.delivered.Timing}
		d := policy.Decide(http.MethodGet, policy.RequestRules{}, &rep, now)
		status.WriteString("; ttl=")
		status.WriteString(strconv.FormatInt(d.Limit-d.Age.Seconds, 10))
	}
	return status.String()
}

func forwardReason(t *transaction) string {
	switch {
	case t.event.Decision.Mode == policy.ModePass:
		return "bypass"
	case t.event.Decision.Reason == policy.ReasonForce:
		return "request"
	case t.event.Selected != nil && t.event.Decision.Mode != policy.ModeUse:
		return "stale"
	case t.event.Selected != nil:
		return "miss"
	case t.event.Compared > 0:
		return "vary-miss"
	default:
		return "uri-miss"
	}
}
