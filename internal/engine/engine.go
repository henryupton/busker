// Package engine plans and applies a broker across the modules it uses.
package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/henryupton/busker"
)

// Step is one module's part of the work.
type Step struct {
	Driver string
	Module busker.Provisioner
	Plan   busker.Plan
}

// Plan asks each destination module that manages resources, then the bus.
func Plan(ctx context.Context, b busker.Broker) ([]Step, error) {
	bus, ok := busker.LookupBus(b.Bus.Driver)
	if !ok {
		return nil, fmt.Errorf("bus driver %q isn't built into this busker", b.Bus.Driver)
	}
	var steps []Step
	_, _, drivers := busker.Drivers()
	for _, driver := range drivers {
		module, _ := busker.LookupDestination(driver)
		if p, ok := module.(busker.Provisioner); ok {
			steps = append(steps, Step{Driver: driver, Module: p})
		}
	}
	steps = append(steps, Step{Driver: b.Bus.Driver, Module: bus})
	for i, s := range steps {
		plan, err := s.Module.Plan(ctx, b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.Driver, err)
		}
		steps[i].Plan = plan
	}
	return steps, nil
}

// Changes lists every change in the order Apply makes them.
func Changes(steps []Step) []busker.Change {
	var out []busker.Change
	for _, s := range order(steps) {
		out = append(out, s.Plan.Changes...)
	}
	return out
}

// CheckDataLoss fails if the steps would delete or replace something that holds events.
func CheckDataLoss(steps []Step) error {
	var held []string
	for _, s := range steps {
		for _, c := range s.Plan.Changes {
			if (c.Action == busker.Delete || c.Action == busker.Replace) && c.Live.HoldsData {
				held = append(held, c.Live.Kind+" "+c.Live.Name)
			}
		}
	}
	if len(held) == 0 {
		return nil
	}
	return fmt.Errorf("these hold events, so pass --allow-data-loss to remove them: %s", strings.Join(held, ", "))
}

// Apply makes the changes. If it stops partway, the error is a *busker.ApplyError
// covering every step.
func Apply(ctx context.Context, b busker.Broker, steps []Step, allowDataLoss bool) error {
	if !allowDataLoss {
		if err := CheckDataLoss(steps); err != nil {
			return err
		}
	}
	var done []busker.Change
	for _, s := range order(steps) {
		if err := s.Module.Apply(ctx, b, s.Plan); err != nil {
			var partial *busker.ApplyError
			if errors.As(err, &partial) {
				done = append(done, partial.Done...)
			}
			return &busker.ApplyError{Done: done, Err: err}
		}
		done = append(done, s.Plan.Changes...)
	}
	return nil
}

// Report collects what each module has to say after an apply.
func Report(ctx context.Context, b busker.Broker, steps []Step) (string, error) {
	var out strings.Builder
	for _, s := range steps {
		if r, ok := s.Module.(busker.Reporter); ok {
			text, err := r.Report(ctx, b)
			if err != nil {
				return "", fmt.Errorf("%s: %w", s.Driver, err)
			}
			if text != "" {
				out.WriteString("\n" + strings.TrimRight(text, "\n") + "\n")
			}
		}
	}
	return out.String(), nil
}

// order splits each step in two. Destinations are created before the bus that points at
// them, and deleted after it.
func order(steps []Step) []Step {
	var changes, deletes []Step
	for _, s := range steps {
		var keep, remove []busker.Change
		for _, c := range s.Plan.Changes {
			if c.Action == busker.Delete {
				remove = append(remove, c)
			} else {
				keep = append(keep, c)
			}
		}
		if len(keep) > 0 {
			changes = append(changes, Step{s.Driver, s.Module, busker.Plan{Changes: keep}})
		}
		if len(remove) > 0 {
			deletes = append(deletes, Step{s.Driver, s.Module, busker.Plan{Changes: remove}})
		}
	}
	slices.Reverse(deletes)
	return append(changes, deletes...)
}
