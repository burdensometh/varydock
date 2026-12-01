package observe

import (
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"

	"varydock/policy"
	"varydock/store"
)

type Counter struct {
	Events              uint64                   `json:"events"`
	LastSequence        uint64                   `json:"last_sequence"`
	BodyBytes           int64                    `json:"body_bytes"`
	OriginAttempts      uint64                   `json:"origin_attempts"`
	SharedDeliveries    uint64                   `json:"shared_deliveries"`
	ConditionalAttempts uint64                   `json:"conditional_attempts"`
	WireAttempts        uint64                   `json:"wire_attempts"`
	ReusedConnections   uint64                   `json:"reused_connections"`
	OriginLatency       Latency                  `json:"origin_latency"`
	ByOutcome           map[Outcome]uint64       `json:"by_outcome"`
	ByStatus            map[string]uint64        `json:"by_status"`
	ByReason            map[policy.Reason]uint64 `json:"by_reason"`
	ByFailure           map[string]uint64        `json:"by_failure"`
}

func NewCounter() Counter {
	return Counter{
		ByOutcome: make(map[Outcome]uint64), ByStatus: make(map[string]uint64),
		ByReason: make(map[policy.Reason]uint64), ByFailure: make(map[string]uint64),
		OriginLatency: newLatency(),
	}
}

func (c *Counter) Add(e Event) {
	c.Events++
	c.LastSequence = e.Sequence
	c.BodyBytes += e.BodyBytes
	c.ByOutcome[e.Outcome]++
	if e.Shared {
		c.SharedDeliveries++
	}
	if e.Status != 0 {
		c.ByStatus[strconv.Itoa(e.Status)]++
	}
	if e.Decision.Reason != "" {
		c.ByReason[e.Decision.Reason]++
	}
	if e.Failure != "" {
		c.ByFailure[e.Failure]++
	}
	for _, attempt := range e.Attempts {
		c.OriginAttempts++
		c.WireAttempts += uint64(attempt.Transport.WireAttempts)
		c.OriginLatency.add(uint64(attempt.Transport.ElapsedMicros))
		if attempt.Transport.ConnectionReused {
			c.ReusedConnections++
		}
		if attempt.Validator.Available() {
			c.ConditionalAttempts++
		}
	}
}

func (c Counter) Clone() Counter {
	c.ByOutcome = maps.Clone(c.ByOutcome)
	c.ByStatus = maps.Clone(c.ByStatus)
	c.ByReason = maps.Clone(c.ByReason)
	c.ByFailure = maps.Clone(c.ByFailure)
	c.OriginLatency.Buckets = slices.Clone(c.OriginLatency.Buckets)
	return c
}

type ResourceReport struct {
	Resource store.Resource `json:"resource"`
	Counters Counter        `json:"counters"`
}

type Report struct {
	Version   int              `json:"version"`
	Counters  Counter          `json:"counters"`
	Resources []ResourceReport `json:"resources"`
}

func ReadReport(path string, filter Filter) (Report, error) {
	result := Report{Version: EventVersion, Counters: NewCounter(), Resources: []ResourceReport{}}
	groups := make(map[store.Resource]*Counter)
	err := ReadEvents(path, func(e Event) error {
		if !filter.includes(e) {
			return nil
		}
		result.Counters.Add(e)
		group := groups[e.Resource]
		if group == nil {
			count := NewCounter()
			groups[e.Resource] = &count
			group = &count
		}
		group.Add(e)
		return nil
	})
	if err != nil {
		return Report{}, err
	}
	for resource, count := range groups {
		result.Resources = append(result.Resources, ResourceReport{Resource: resource, Counters: *count})
	}
	sort.Slice(result.Resources, func(i, j int) bool {
		a, b := result.Resources[i].Resource, result.Resources[j].Resource
		if a.Origin != b.Origin {
			return a.Origin < b.Origin
		}
		return a.Target < b.Target
	})
	return result, nil
}

type Explanation struct {
	Sequence       uint64   `json:"sequence"`
	Target         string   `json:"target"`
	Reason         string   `json:"reason"`
	Outcome        Outcome  `json:"outcome"`
	Status         int      `json:"status"`
	OriginAttempts int      `json:"origin_attempts"`
	Shared         bool     `json:"shared,omitempty"`
	Selected       *Subject `json:"selected,omitempty"`
	Delivered      *Subject `json:"delivered,omitempty"`
}

func Replay(path string, filter Filter, emit func(Explanation) error) error {
	return ReadEvents(path, func(e Event) error {
		if !filter.includes(e) {
			return nil
		}
		result := Explanation{Sequence: e.Sequence, Target: e.Resource.Target, Reason: explain(e),
			Outcome: e.Outcome, Status: e.Status, OriginAttempts: len(e.Attempts), Shared: e.Shared,
			Selected: e.Selected, Delivered: e.Delivered}
		return emit(result)
	})
}

func explain(e Event) string {
	switch {
	case e.Shared:
		return "delivered from another request's conditional revalidation"
	case e.Status == http.StatusGatewayTimeout && len(e.Attempts) == 0:
		return "no reusable cached response"
	case e.Rules.Bypass:
		return "request used origin directly"
	case e.Selected == nil:
		return "no stored representation matched"
	case e.Rules.Force:
		return "client requested validation"
	case e.Decision.Age.Seconds >= e.Decision.Limit:
		return "selected representation reached its lifetime"
	case e.Decision.Mode == policy.ModeValidate:
		return "selected representation required confirmation"
	default:
		return "selected representation within its lifetime"
	}
}
