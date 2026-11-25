package request

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"varydock/observe"
)

var (
	ErrBusy = errors.New("proxy request queue is full")
	ErrWait = errors.New("proxy request queue wait expired")
)

type Gate struct {
	active   chan struct{}
	queue    chan struct{}
	wait     time.Duration
	accepted atomic.Uint64
	waited   atomic.Uint64
	rejected atomic.Uint64
	timedOut atomic.Uint64
	canceled atomic.Uint64
}

func NewGate(active, waiting int, wait time.Duration) (*Gate, error) {
	if active < 1 || active > 4096 || waiting < 0 || waiting > 4096 ||
		(waiting > 0 && (wait <= 0 || wait > time.Minute)) {
		return nil, errors.New("invalid request limits")
	}
	return &Gate{active: make(chan struct{}, active), queue: make(chan struct{}, waiting), wait: wait}, nil
}

func (g *Gate) enter(ctx context.Context) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		g.canceled.Add(1)
		return 0, err
	}
	select {
	case g.active <- struct{}{}:
		g.accepted.Add(1)
		return 0, nil
	default:
	}
	select {
	case g.queue <- struct{}{}:
		g.waited.Add(1)
	default:
		g.rejected.Add(1)
		return 0, ErrBusy
	}
	defer func() { <-g.queue }()
	start := time.Now()
	timer := time.NewTimer(g.wait)
	defer timer.Stop()
	select {
	case g.active <- struct{}{}:
		if err := ctx.Err(); err != nil {
			g.leave()
			g.canceled.Add(1)
			return time.Since(start), err
		}
		g.accepted.Add(1)
		return time.Since(start), nil
	case <-timer.C:
		g.timedOut.Add(1)
		return time.Since(start), ErrWait
	case <-ctx.Done():
		g.canceled.Add(1)
		return time.Since(start), ctx.Err()
	}
}

func (g *Gate) leave() {
	<-g.active
}

func (g *Gate) Snapshot() observe.AdmissionStatus {
	return observe.AdmissionStatus{
		MaxActive: cap(g.active), MaxWaiting: cap(g.queue), Active: len(g.active), Waiting: len(g.queue),
		Accepted: g.accepted.Load(), Waited: g.waited.Load(), Rejected: g.rejected.Load(),
		TimedOut: g.timedOut.Load(), Canceled: g.canceled.Load(),
	}
}
