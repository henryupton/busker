package reconcile

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/henryupton/busker"
)

// Handler makes the API calls for one kind of resource. List returns only what the
// deployment owns.
type Handler interface {
	List(ctx context.Context, deployment string) ([]busker.Resource, error)
	Create(ctx context.Context, desired busker.Resource) error
	Update(ctx context.Context, live, desired busker.Resource) error
	Delete(ctx context.Context, live busker.Resource) error
}

// Replacer is optional. Without it, a replacement is a Delete and then a Create.
type Replacer interface {
	Replace(ctx context.Context, live, desired busker.Resource) error
}

type Kind struct {
	Name    string
	Handler Handler
}

// Live lists everything a deployment owns. Put kinds in the order they're created,
// because Diff deletes in the reverse order. It calls every List at the same time.
func Live(ctx context.Context, kinds []Kind, deployment string) ([]busker.Resource, error) {
	found, errs := make([][]busker.Resource, len(kinds)), make([]error, len(kinds))
	var wg sync.WaitGroup
	for i, k := range kinds {
		wg.Go(func() { found[i], errs[i] = k.Handler.List(ctx, deployment) })
	}
	wg.Wait()
	var out []busker.Resource
	for i, k := range kinds {
		if errs[i] != nil {
			return nil, fmt.Errorf("list %s: %w", k.Name, errs[i])
		}
		for _, r := range found[i] {
			r.Kind = k.Name
			out = append(out, r)
		}
	}
	return out, nil
}

// Apply makes each change in order and stops at the first error, which is a
// *busker.ApplyError listing what was already done.
func Apply(ctx context.Context, kinds []Kind, p busker.Plan) error {
	handlers := map[string]Handler{}
	for _, k := range kinds {
		handlers[k.Name] = k.Handler
	}
	for i, c := range p.Changes {
		r := c.Resource()
		if err := apply(ctx, handlers[r.Kind], c); err != nil {
			return &busker.ApplyError{Done: p.Changes[:i], Err: fmt.Errorf("%s %s %s: %w", c.Action, r.Kind, r.Name, err)}
		}
	}
	return nil
}

func apply(ctx context.Context, h Handler, c busker.Change) error {
	if h == nil {
		return errors.New("no handler for this kind")
	}
	switch c.Action {
	case busker.Create:
		return h.Create(ctx, *c.Desired)
	case busker.Update:
		return h.Update(ctx, *c.Live, *c.Desired)
	case busker.Delete:
		return h.Delete(ctx, *c.Live)
	case busker.Replace:
		if r, ok := h.(Replacer); ok {
			return r.Replace(ctx, *c.Live, *c.Desired)
		}
		if err := h.Delete(ctx, *c.Live); err != nil {
			return err
		}
		return h.Create(ctx, *c.Desired)
	}
	return fmt.Errorf("unknown action %q", c.Action)
}

// ErrNotOurs reports a resource with one of our names but not our tag.
type ErrNotOurs struct{ Kind, Name string }

func (e ErrNotOurs) Error() string {
	return fmt.Sprintf("%s %q exists but isn't tagged as this deployment's, so busker won't touch it", e.Kind, e.Name)
}
