package observe

import (
	"errors"
	"net/http"
)

type AdmissionStatus struct {
	MaxActive  int    `json:"max_active"`
	MaxWaiting int    `json:"max_waiting"`
	Active     int    `json:"active"`
	Waiting    int    `json:"waiting"`
	Accepted   uint64 `json:"accepted"`
	Waited     uint64 `json:"waited"`
	Rejected   uint64 `json:"rejected"`
	TimedOut   uint64 `json:"timed_out"`
	Canceled   uint64 `json:"canceled"`
}

type HealthStatus struct {
	Ready                bool   `json:"ready"`
	EventVersion         int    `json:"event_version"`
	JournalSyncedThrough uint64 `json:"journal_synced_through"`
	PagedSyncedThrough   uint64 `json:"paged_synced_through,omitempty"`
	Reason               string `json:"reason,omitempty"`
}

func (j *Journal) Health() HealthStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	result := HealthStatus{
		Ready: j.file != nil && j.problem == nil, EventVersion: EventVersion,
		JournalSyncedThrough: j.counts.LastSequence,
	}
	if j.paged != nil {
		result.PagedSyncedThrough = j.paged.LastSequence()
	}
	switch {
	case j.file == nil:
		result.Reason = "journal-closed"
	case j.problem != nil:
		result.Reason = "journal-write-unavailable"
	case j.pageProblem != nil:
		// The legacy journal remains the source of truth; report the derived
		// paged view as degraded without taking the proxy out of service.
		result.Reason = "paged-store-unavailable"
	}
	return result
}

func (a Admin) health(w http.ResponseWriter, _ *http.Request) {
	h := a.Journal.Health()
	code := http.StatusOK
	if !h.Ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, h)
}

func (a Admin) validate() error {
	if a.Cache == nil || a.Journal == nil || a.Clock == nil {
		return errors.New("admin requires cache, journal and clock")
	}
	return nil
}
