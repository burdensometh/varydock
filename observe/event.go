package observe

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"varydock/policy"
	"varydock/store"
	"varydock/upstream"
	"varydock/variant"
)

const EventVersion = 1

type Outcome string

const (
	Miss        Outcome = "MISS"
	Hit         Outcome = "HIT"
	Revalidated Outcome = "REVALIDATED"
	Bypass      Outcome = "BYPASS"
	Unavailable Outcome = "UNAVAILABLE"
	Failure     Outcome = "ERROR"
	Canceled    Outcome = "CANCELED"
)

type Subject struct {
	Variant string `json:"variant"`
	// IdentityVersion records which reversible encoding produced the variant
	// fingerprint. It is omitted for events written before the migration;
	// readers treat a missing value as the legacy v1 encoding.
	IdentityVersion variant.WireVersion `json:"identity_version,omitempty"`
	Generation      uint64              `json:"generation"`
	Object          store.Object        `json:"object"`
}

func SubjectOf(record *store.Record) *Subject {
	if record == nil {
		return nil
	}
	return &Subject{
		Variant:         record.Identity.Key,
		IdentityVersion: record.IdentityVersion(),
		Generation:      record.Generation,
		Object:          record.Object,
	}
}

// ref is the version-independent identity of a representation. Audit
// reconciliation matches on these fields so v1 journal events and v2
// manifests describe the same variant even though their wire encodings
// differ.
type subjectRef struct {
	Variant    string
	Generation uint64
	Object     store.Object
}

func (s Subject) ref() subjectRef {
	return subjectRef{Variant: s.Variant, Generation: s.Generation, Object: s.Object}
}

type Attempt struct {
	Method        string                   `json:"method"`
	Validator     policy.Validator         `json:"validator"`
	Unconditional bool                     `json:"unconditional,omitempty"`
	Status        int                      `json:"status,omitempty"`
	Failure       string                   `json:"failure,omitempty"`
	Timing        policy.Timing            `json:"timing"`
	Transport     upstream.TransportTiming `json:"transport"`
}

type Publication struct {
	Kind     string `json:"kind"`
	Revision uint64 `json:"revision"`
	Durable  bool   `json:"durable"`
}

type Event struct {
	Version     int                 `json:"version"`
	Sequence    uint64              `json:"sequence"`
	At          time.Time           `json:"at"`
	Resource    store.Resource      `json:"resource"`
	Method      string              `json:"method"`
	Rules       policy.RequestRules `json:"rules"`
	Decision    policy.Decision     `json:"decision"`
	Compared    int                 `json:"compared"`
	QueueMicros int64               `json:"queue_us,omitempty"`
	Selected    *Subject            `json:"selected,omitempty"`
	Attempts    []Attempt           `json:"attempts,omitempty"`
	Publication *Publication        `json:"publication,omitempty"`
	Delivered   *Subject            `json:"delivered,omitempty"`
	Outcome     Outcome             `json:"outcome"`
	Status      int                 `json:"status,omitempty"`
	BodyBytes   int64               `json:"body_bytes"`
	Failure     string              `json:"failure,omitempty"`
}

func (e Event) validate() error {
	if e.Version != EventVersion || e.Sequence == 0 || e.At.IsZero() {
		return errors.New("invalid v1 event version, sequence or timestamp")
	}
	if e.Method != http.MethodGet && e.Method != http.MethodHead {
		return fmt.Errorf("invalid recorded method %q", e.Method)
	}
	if err := e.Resource.Validate(); err != nil {
		return err
	}
	if e.Compared < 0 || e.QueueMicros < 0 || e.BodyBytes < 0 || e.BodyBytes > store.MaxObjectBytes {
		return errors.New("invalid v1 event counters")
	}
	if !slices.Contains([]Outcome{Miss, Hit, Revalidated, Bypass, Unavailable, Failure, Canceled}, e.Outcome) {
		return fmt.Errorf("invalid recorded outcome %q", e.Outcome)
	}
	if e.Status != 0 && (e.Status < 200 || e.Status > 599) {
		return errors.New("invalid recorded HTTP status")
	}
	if e.Status == 0 && e.Outcome != Canceled {
		return errors.New("event has no response status")
	}
	if (e.Method == http.MethodHead || e.Status == http.StatusNotModified || e.Status == http.StatusNoContent) && e.BodyBytes != 0 {
		return errors.New("body bytes reported for a bodyless response")
	}
	for _, subject := range []*Subject{e.Selected, e.Delivered} {
		if subject == nil {
			continue
		}
		if subject.Generation == 0 || len(subject.Variant) != 64 || subject.Object.Validate() != nil {
			return errors.New("invalid event representation reference")
		}
		// Events predating the encoding migration omit the version; those are
		// legacy v1 references. New events must name a supported encoding.
		switch subject.IdentityVersion {
		case "", variant.VersionV1, variant.VersionV2:
		default:
			return fmt.Errorf("unsupported variant identity version %q", subject.IdentityVersion)
		}
	}
	if (e.Outcome == Hit || e.Outcome == Revalidated) && e.Delivered == nil {
		return errors.New("reuse event lacks a representation reference")
	}
	if e.Publication != nil && (e.Publication.Revision == 0 ||
		!slices.Contains([]string{"publish", "refresh", "remove", "retire"}, e.Publication.Kind)) {
		return errors.New("invalid event publication")
	}
	return validateAttempts(e)
}

func cloneEvent(e Event) Event {
	e.Attempts = slices.Clone(e.Attempts)
	if e.Selected != nil {
		value := *e.Selected
		e.Selected = &value
	}
	if e.Delivered != nil {
		value := *e.Delivered
		e.Delivered = &value
	}
	if e.Publication != nil {
		value := *e.Publication
		e.Publication = &value
	}
	return e
}
