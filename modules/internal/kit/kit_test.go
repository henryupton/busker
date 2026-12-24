package kit

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetry(t *testing.T) {
	busy := errors.New("busy")
	calls := 0
	err := Retry(context.Background(), time.Minute, func(err error) bool { return err == busy }, func() error {
		if calls++; calls < 2 {
			return busy
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Errorf("got %v after %d calls", err, calls)
	}
	calls = 0
	if err := Retry(context.Background(), time.Minute, func(error) bool { return false }, func() error { calls++; return busy }); err != busy || calls != 1 {
		t.Errorf("an error that won't pass was tried %d times: %v", calls, err)
	}
	if err := Retry(context.Background(), 0, func(error) bool { return true }, func() error { return busy }); err != busy {
		t.Errorf("got %v past the limit", err)
	}
}

func TestSteady(t *testing.T) {
	broken := errors.New("broken")
	for name, tt := range map[string]struct {
		answers string // y for ready, n for not, and x for an error. The last one repeats
		calls   int
		want    error
	}{
		"ready":            {"y", 5, nil},
		"changes its mind": {"nyynyyyyny", 14, nil},
		"fails":            {"yyx", 3, broken},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			err := Steady(context.Background(), time.Millisecond, time.Minute, func() (bool, error) {
				a := tt.answers[min(calls, len(tt.answers)-1)]
				calls++
				if a == 'x' {
					return false, broken
				}
				return a == 'y', nil
			})
			if !errors.Is(err, tt.want) || calls != tt.calls {
				t.Errorf("got %v after %d calls, want %v after %d", err, calls, tt.want, tt.calls)
			}
		})
	}
	if err := Steady(context.Background(), time.Millisecond, 20*time.Millisecond, func() (bool, error) { return false, nil }); !errors.Is(err, errNotYet) {
		t.Errorf("never ready: got %v", err)
	}
}
