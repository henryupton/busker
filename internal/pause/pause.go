// Package pause waits without outliving a context.
package pause

import (
	"context"
	"time"
)

// For returns after d, or sooner with an error if ctx is done.
func For(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
