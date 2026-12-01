package store_test

import (
	"testing"

	"varydock/observe"
	"varydock/store"
)

type faultHook struct {
	faults *observe.Faults
	hook   store.Hook
}

func newFaultHook(t *testing.T) *faultHook {
	t.Helper()
	f := new(observe.Faults)
	return &faultHook{faults: f, hook: f.Check}
}

func (f *faultHook) arm(point store.Point, kind, target string) {
	_ = f.faults.Arm(observe.FaultSpec{Point: point, Action: observe.InjectError, Kind: kind, Target: target})
}

func (f *faultHook) disarm() { f.faults.Release() }
