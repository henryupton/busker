package busker

import (
	"testing"
	"time"
)

func TestLongestDelivery(t *testing.T) {
	for attempts, want := range map[int]time.Duration{
		1: 10 * time.Second, 2: 21 * time.Second, 5: 65 * time.Second,
		20: 20*10*time.Second + 31*time.Second + 14*20*time.Second,
	} {
		if got := (Route{Attempts: attempts}).LongestDelivery(); got != want {
			t.Errorf("%d attempts: got %v, want %v", attempts, got, want)
		}
	}
}
