package policy

import (
	"net/http"
	"strings"
	"time"
)

type Reason string

const (
	ReasonMiss            Reason = "miss"
	ReasonFresh           Reason = "fresh"
	ReasonStale           Reason = "stale"
	ReasonForce           Reason = "request-revalidate"
	ReasonResponseRecheck Reason = "response-revalidate"
	ReasonBypass          Reason = "request-bypass"
	ReasonOnlyMiss        Reason = "only-if-cached-miss"
)

type Mode string

const (
	ModeUse         Mode = "use"
	ModeValidate    Mode = "validate"
	ModeFetch       Mode = "fetch"
	ModePass        Mode = "pass"
	ModeUnavailable Mode = "unavailable"
)

type Decision struct {
	Mode      Mode      `json:"mode"`
	Reason    Reason    `json:"reason"`
	Age       Age       `json:"age"`
	Limit     int64     `json:"limit"`
	Validator Validator `json:"validator"`
}

type RequestRules struct {
	Force      bool `json:"force"`
	Bypass     bool `json:"bypass"`
	OnlyCached bool `json:"only_cached"`
	NoWrite    bool `json:"no_write"`
}

func Rules(method string, headers http.Header) RequestRules {
	d := ParseDirectives(headers)
	force := d.Has("no-cache")
	// max-age=0 is the conventional force-revalidation request.
	if value, valid := d.Seconds("max-age"); valid && value == 0 {
		force = true
	}
	if len(headers.Values("Cache-Control")) == 0 {
		for _, line := range headers.Values("Pragma") {
			for _, item := range splitList(line) {
				if strings.EqualFold(item, "no-cache") {
					force = true
				}
			}
		}
	}
	bypass := len(headers.Values("Authorization")) != 0 || len(headers.Values("Cookie")) != 0 ||
		len(headers.Values("Range")) != 0 || len(headers.Values("If-Range")) != 0 ||
		len(headers.Values("If-Match")) != 0 || len(headers.Values("If-Unmodified-Since")) != 0
	return RequestRules{
		Force: force, Bypass: bypass, OnlyCached: d.Has("only-if-cached"),
		NoWrite: bypass || d.Has("no-store") || method != http.MethodGet,
	}
}

type Representation struct {
	Header http.Header
	Timing Timing
}

func Decide(method string, rules RequestRules, rep *Representation, now time.Time) Decision {
	if rules.Bypass {
		if rules.OnlyCached {
			return Decision{Mode: ModeUnavailable, Reason: ReasonOnlyMiss}
		}
		return Decision{Mode: ModePass, Reason: ReasonBypass}
	}

	if rep == nil {
		if rules.OnlyCached {
			return Decision{Mode: ModeUnavailable, Reason: ReasonOnlyMiss}
		}
		return Decision{Mode: ModeFetch, Reason: ReasonMiss}
	}

	d := ParseDirectives(rep.Header)
	limit, _ := lifetime(rep.Header, rep.Timing, d)
	age := CurrentAge(rep.Header, rep.Timing, now)
	decision := Decision{Age: age, Limit: limit}
	switch {
	case rules.Force:
		decision.Reason = ReasonForce
	case d.Has("no-cache"):
		decision.Reason = ReasonResponseRecheck
	case age.Seconds >= limit:
		decision.Reason = ReasonStale
	default:
		decision.Reason = ReasonFresh
		decision.Mode = ModeUse
		return decision
	}

	if rules.OnlyCached {
		decision.Mode = ModeUnavailable
		decision.Reason = ReasonOnlyMiss
		return decision
	}
	decision.Mode = ModeFetch
	// A stale HEAD may confirm a stored representation with a conditional
	// exchange. A 304 confirms directly; a complete 200 only confirms when it
	// restates a matching strong entity tag and representation length.
	decision.Validator = FromHeaders(rep.Header)
	if decision.Validator.Available() {
		decision.Mode = ModeValidate
	}
	return decision
}

func ResponseEligible(status int, headers http.Header, timing Timing) bool {
	if status != http.StatusOK || len(headers.Values("Set-Cookie")) != 0 || len(headers.Values("Content-Range")) != 0 {
		return false
	}
	d := ParseDirectives(headers)
	if d.Has("private") || d.Has("no-store") {
		return false
	}
	_, explicitlyFresh := lifetime(headers, timing, d)
	return explicitlyFresh || FromHeaders(headers).Available()
}

// Continuous asks whether the changed header policy can still reside in the
// shared store, independently of whether it can be reused without revalidation.
func Continuous(headers http.Header, timing Timing) bool {
	return ResponseEligible(http.StatusOK, headers, timing)
}
