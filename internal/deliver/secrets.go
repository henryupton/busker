package deliver

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/henryupton/busker"
)

const secretLife = 5 * time.Minute

// secrets keeps each secret for a few minutes, so that not every delivery has to read one.
type secrets struct {
	mu   sync.Mutex
	held map[string]held
}

type held struct {
	value string
	until time.Time
}

// get says whether the secret was one it already had, and so could be out of date.
func (s *secrets) get(ctx context.Context, ref string) (value string, old bool, err error) {
	if ref == "" {
		return "", false, nil
	}
	s.mu.Lock()
	h, ok := s.held[ref]
	s.mu.Unlock()
	if ok && time.Now().Before(h.until) {
		return h.value, true, nil
	}
	store, name, _ := strings.Cut(ref, ":")
	reader, ok := busker.LookupSecretStore(store)
	if !ok {
		return "", false, fmt.Errorf("secret store %q isn't built into this busker", store)
	}
	value, err = reader.Secret(ctx, name)
	if err != nil {
		return "", false, fmt.Errorf("read secret %s: %w", ref, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held[ref] = held{value, time.Now().Add(secretLife)}
	return value, false, nil
}

func (s *secrets) forget(ref string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.held, ref)
}
