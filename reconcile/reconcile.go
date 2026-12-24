package reconcile

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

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

	// Together lets Apply make several changes at once, which suits a slow API. The handler
	// has to be safe for that, and no change can need another of the same kind first.
	Together bool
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
	byName := map[string]Kind{}
	for _, k := range kinds {
		byName[k.Name] = k
	}
	for i := 0; i < len(p.Changes); {
		k := byName[p.Changes[i].Resource().Kind]
		n := 1
		for k.Together && n < atOnce && i+n < len(p.Changes) && p.Changes[i+n].Resource().Kind == k.Name && p.Changes[i+n].Action == p.Changes[i].Action {
			n++
		}
		done, err := together(ctx, k.Handler, p.Changes[i:i+n])
		if err != nil {
			return &busker.ApplyError{Done: slices.Concat(p.Changes[:i], done), Err: err}
		}
		i += n
	}
	return nil
}

const atOnce = 8

// together makes changes at the same time, and returns those that worked.
func together(ctx context.Context, h Handler, changes []busker.Change) (done []busker.Change, err error) {
	errs := make([]error, len(changes))
	var wg sync.WaitGroup
	for i, c := range changes {
		wg.Go(func() {
			if err := apply(ctx, h, c); err != nil {
				errs[i] = fmt.Errorf("%s %s %s: %w", c.Action, c.Resource().Kind, c.Resource().Name, err)
			}
		})
	}
	wg.Wait()
	for i, c := range changes {
		if errs[i] == nil {
			done = append(done, c)
		}
	}
	return done, errors.Join(errs...)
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

// Settle waits until every List shows what was changed, as it was written. Call it after
// Apply, even one that failed. Clouds can take a minute to list something new, and until
// they do, the next plan can't see it and a destroy leaves it behind.
func Settle(ctx context.Context, kinds []Kind, deployment string, changes []busker.Change) error {
	return settle(ctx, kinds, deployment, changes, 2*time.Second, 3*time.Minute)
}

func settle(ctx context.Context, kinds []Kind, deployment string, changes []busker.Change, every, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	waiting := changes
	for len(waiting) > 0 {
		// Only ask about kinds still being waited for.
		asking := slices.DeleteFunc(slices.Clone(kinds), func(k Kind) bool {
			return !slices.ContainsFunc(waiting, func(c busker.Change) bool { return c.Resource().Kind == k.Name })
		})
		live, err := Live(ctx, asking, deployment)
		if err != nil {
			return err
		}
		listed := map[string]busker.Resource{}
		for _, r := range live {
			listed[key(r)] = r
		}
		waiting = slices.DeleteFunc(slices.Clone(waiting), func(c busker.Change) bool {
			r, ok := listed[key(c.Resource())]
			if c.Action == busker.Delete {
				return !ok
			}
			return ok && len(changed(c.Desired.Spec, r.Spec)) == 0
		})
		if len(waiting) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			r := waiting[0].Resource()
			if l, ok := listed[key(r)]; ok && waiting[0].Action != busker.Delete {
				return fmt.Errorf("%s %s was changed, but the cloud gives back something different for %s", r.Kind, r.Name, strings.Join(changed(r.Spec, l.Spec), ", "))
			}
			return fmt.Errorf("%s %s was changed, but the cloud's list doesn't show it yet. Wait a minute before running busker again", r.Kind, r.Name)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(every):
		}
	}
	return nil
}

// ErrNotOurs reports a resource with one of our names but not our tag.
type ErrNotOurs struct{ Kind, Name string }

func (e ErrNotOurs) Error() string {
	return fmt.Sprintf("%s %q exists but isn't tagged as this deployment's, so busker won't touch it", e.Kind, e.Name)
}
