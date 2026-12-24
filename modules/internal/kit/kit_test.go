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
