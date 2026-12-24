// Package kit has what the built-in modules share, whichever cloud they're for.
package kit

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
)

// Resource wraps a spec. A spec is a struct that holds nothing JSON can't encode.
func Resource(kind, name string, spec any) busker.Resource {
	raw, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	out := busker.Resource{Kind: kind, Name: name}
	if err := json.Unmarshal(raw, &out.Spec); err != nil {
		panic(err)
	}
	return out
}

// SpecOf reads a resource's spec back into its struct.
func SpecOf[T any](r busker.Resource) (T, error) {
	var out T
	raw, err := json.Marshal(r.Spec)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}

// Drift lists the names whose check failed.
func Drift(checks map[string]bool) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(checks)) {
		if !checks[name] {
			out = append(out, name)
		}
	}
	return strings.Join(out, ", ")
}

// Each calls fn on every item, eight at a time, and keeps the order. A nil result is left
// out, which is how a List skips something deleted since it was listed.
func Each[T any](ctx context.Context, items []T, fn func(context.Context, T) (*busker.Resource, error)) ([]busker.Resource, error) {
	found, errs := make([]*busker.Resource, len(items)), make([]error, len(items))
	slots := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, item := range items {
		slots <- struct{}{}
		wg.Go(func() {
			found[i], errs[i] = fn(ctx, item)
			<-slots
		})
	}
	wg.Wait()
	var out []busker.Resource
	for i, r := range found {
		if errs[i] != nil {
			return nil, errs[i]
		}
		if r != nil {
			out = append(out, *r)
		}
	}
	return out, nil
}

// Retry repeats do while again says its error will pass, for at most limit.
func Retry(ctx context.Context, limit time.Duration, again func(error) bool, do func() error) error {
	deadline := time.Now().Add(limit)
	for wait := 500 * time.Millisecond; ; wait = min(wait*2, 5*time.Second) {
		err := do()
		if err == nil || !again(err) || time.Now().Add(wait).After(deadline) {
			return err
		}
		if err := pause.For(ctx, wait); err != nil {
			return err
		}
	}
}

var errNotYet = errors.New("the cloud is still working on it")

// Until repeats ready until it's true, for at most limit.
func Until(ctx context.Context, limit time.Duration, ready func() (bool, error)) error {
	return Retry(ctx, limit, func(err error) bool { return errors.Is(err, errNotYet) }, func() error {
		ok, err := ready()
		if err == nil && !ok {
			err = errNotYet
		}
		return err
	})
}

// inARow is how many times Steady has to hear the same thing.
const inARow = 5

// Steady waits until ready has been true several times in a row. It's for services that give
// old answers for a while after a change, mixed in with new ones.
func Steady(ctx context.Context, every, limit time.Duration, ready func() (bool, error)) error {
	deadline := time.Now().Add(limit)
	for run := 0; ; {
		ok, err := ready()
		if err != nil {
			return err
		}
		if run++; !ok {
			run = 0
		}
		if run == inARow {
			return nil
		}
		if time.Now().After(deadline) {
			return errNotYet
		}
		if err := pause.For(ctx, every); err != nil {
			return err
		}
	}
}
