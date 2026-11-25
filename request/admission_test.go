package request

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

func TestAdmissionCancellationAndReuse(t *testing.T) {
	gate, err := NewGate(1, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.enter(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waited := make(chan error, 1)
	go func() {
		_, err := gate.enter(ctx)
		waited <- err
	}()
	deadline := time.After(2 * time.Second)
	for gate.Snapshot().Waiting != 1 {
		select {
		case <-deadline:
			t.Fatal("second request did not enter the queue")
		default:
			runtime.Gosched()
		}
	}
	if _, err := gate.enter(context.Background()); !errors.Is(err, ErrBusy) {
		t.Fatalf("third request: %v", err)
	}
	cancel()
	if err := <-waited; !errors.Is(err, context.Canceled) {
		t.Fatalf("queue cancel: %v", err)
	}
	gate.leave()
	if _, err := gate.enter(context.Background()); err != nil {
		t.Fatalf("slot was lost: %v", err)
	}
	gate.leave()
	s := gate.Snapshot()
	if s.Accepted != 2 || s.Canceled != 1 || s.Rejected != 1 || s.Active != 0 || s.Waiting != 0 {
		t.Fatal(s)
	}
}
