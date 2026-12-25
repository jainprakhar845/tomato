package clock_test

import (
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

func TestSystem_NowIsCurrent(t *testing.T) {
	before := time.Now()
	got := clock.System{}.Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("System.Now() = %v, want within [%v, %v]", got, before, after)
	}
}

func TestFake_SetAndAdvance(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)
	if got := f.Now(); !got.Equal(start) {
		t.Fatalf("Now() = %v, want %v", got, start)
	}
	f.Advance(90 * time.Second)
	if got := f.Now(); !got.Equal(start.Add(90 * time.Second)) {
		t.Fatalf("Now() after Advance = %v, want %v", got, start.Add(90*time.Second))
	}
	next := start.Add(time.Hour)
	f.Set(next)
	if got := f.Now(); !got.Equal(next) {
		t.Fatalf("Now() after Set = %v, want %v", got, next)
	}
	if nextAfter := f.Now(); !nextAfter.Equal(next) {
		t.Fatalf("Now() is not stable: %v", nextAfter)
	}
}

var _ clock.Clock = clock.System{}
var _ clock.Clock = (*clock.Fake)(nil)
