package observe

import (
	"context"
	"errors"
	"sync"
	"time"

	"varydock/store"
)

// Clock normally reads the OS clock. A manual clock is advanced monotonically
// by the control listener and does not affect HTTP transport deadlines.
type Clock struct {
	mu     sync.RWMutex
	manual bool
	value  time.Time
}

func NewClock(initial time.Time) *Clock {
	return &Clock{manual: !initial.IsZero(), value: initial.UTC()}
}

func (c *Clock) Manual() bool {
	return c.manual
}

func (c *Clock) Now() time.Time {
	if !c.manual {
		return time.Now().UTC()
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.value
}

func (c *Clock) Advance(seconds int64) (time.Time, error) {
	if !c.manual {
		return time.Time{}, errors.New("clock is not running in manual mode")
	}
	if seconds < 0 || seconds > 30*24*60*60 {
		return time.Time{}, errors.New("advance requires 0 to 2592000 seconds")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next := c.value.Add(time.Duration(seconds) * time.Second)
	if next.Year() > 9999 {
		return c.value, errors.New("clock would exceed supported timestamp range")
	}
	c.value = next
	return c.value, nil
}

type Action string

const (
	InjectError Action = "fail"
	InjectPause Action = "pause"
)

type FaultSpec struct {
	Point  store.Point `json:"point"`
	Action Action      `json:"action"`
	Kind   string      `json:"kind,omitempty"`
	Target string      `json:"target,omitempty"`
}

type FaultStatus struct {
	Armed   *FaultSpec       `json:"armed,omitempty"`
	Reached *store.Operation `json:"reached,omitempty"`
	Paused  bool             `json:"paused"`
}

var ErrInjected = errors.New("controlled publication interruption")

type Faults struct {
	mu      sync.Mutex
	armed   *FaultSpec
	reached *store.Operation
	release chan struct{}
}

func (f *Faults) Arm(spec FaultSpec) error {
	switch spec.Point {
	case store.BeforeObject, store.BeforeManifest, store.AfterManifest:
	default:
		return errors.New("unknown fault point")
	}
	switch spec.Action {
	case InjectError, InjectPause:
	default:
		return errors.New("unknown fault action")
	}
	switch spec.Kind {
	case "", "publish", "refresh", "retire", "remove", "migrate":
	default:
		return errors.New("unknown publication kind")
	}
	if spec.Point == store.BeforeObject && spec.Kind != "" && spec.Kind != "publish" {
		return errors.New("before-object only occurs during body publication")
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.armed != nil || f.release != nil {
		return errors.New("another fault is pending")
	}
	f.armed = &spec
	f.reached = nil
	return nil
}

func (f *Faults) Check(ctx context.Context, operation store.Operation) error {
	f.mu.Lock()
	if !f.applies(operation) {
		f.mu.Unlock()
		return nil
	}
	f.reached = &operation
	action := f.armed.Action
	f.armed = nil
	if action == InjectError {
		f.mu.Unlock()
		return ErrInjected
	}
	wait := make(chan struct{})
	f.release = wait
	f.mu.Unlock()
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		f.mu.Lock()
		if f.release == wait {
			f.release = nil
		}
		f.mu.Unlock()
		return ctx.Err()
	}
}

func (f *Faults) applies(operation store.Operation) bool {
	spec := f.armed
	return spec != nil && spec.Point == operation.Point &&
		(spec.Kind == "" || spec.Kind == operation.Kind) &&
		(spec.Target == "" || spec.Target == operation.Resource.Target)
}

func (f *Faults) Status() FaultStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	status := FaultStatus{Paused: f.release != nil}
	if f.armed != nil {
		v := *f.armed
		status.Armed = &v
	}
	if f.reached != nil {
		v := *f.reached
		status.Reached = &v
	}
	return status
}

func (f *Faults) Release() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed = nil
	if f.release != nil {
		close(f.release)
		f.release = nil
	}
}
