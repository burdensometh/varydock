package observe

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"time"

	"varydock/store"
)

var testClock = time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)

func resourceFor(target string) store.Resource {
	return store.Resource{Origin: "http://127.0.0.1:9000", Target: target}
}

func testSubject() Subject {
	sum := sha256.Sum256([]byte("representation"))
	return Subject{
		Variant:    hex.EncodeToString(sum[:]),
		Generation: 1,
		Object:     store.Object{SHA256: hex.EncodeToString(sum[:]), Bytes: 16},
	}
}

func validEvent(seq uint64, at time.Time, outcome Outcome, target string) Event {
	e := Event{
		Version:  EventVersion,
		Sequence: seq,
		At:       at,
		Resource: resourceFor(target),
		Method:   http.MethodGet,
		Outcome:  outcome,
		Status:   http.StatusBadGateway,
	}
	switch outcome {
	case Hit:
		e.Status = http.StatusOK
		subject := testSubject()
		e.Selected = &subject
		e.Delivered = cloneSubject(&subject)
		e.BodyBytes = subject.Object.Bytes
	case Failure:
		e.Status = http.StatusBadGateway
		e.Failure = "controlled publication interruption"
	}
	return e
}

func cloneSubject(s *Subject) *Subject {
	c := *s
	return &c
}
