// Package publish sends events to a bus in batches, and keeps each subject in order.
package publish

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/henryupton/busker/internal/pause"
)

// Bus is what differs between buses that take events in batches.
type Bus[T any] struct {
	Name       string // for errors
	MaxEntries int    // in one request
	MaxRequest int    // bytes in one request
	MaxEntry   int    // bytes in one event
	Retries    int    // of an event the bus was too busy for

	// Send makes one request. It returns a refusal for each entry, or nil if it was accepted.
	Send func(ctx context.Context, batch []T) ([]*Refusal, error)
}

// Refusal is why a bus didn't take an event. Busy ones are sent again.
type Refusal struct {
	Code, Message string
	Busy          bool
}

// Entry is one event in the form the bus takes.
type Entry[T any] struct {
	ID    string // the event's, for errors
	Group string // entries in one group stay in order
	Size  int    // bytes
	Body  T

	tries int
}

// Publish sends entries in order. A bus can refuse one entry and accept the ones after it,
// so a request never holds two from the same group, and a refused entry holds back the ones
// behind it. The error names each event that wasn't published.
func (b Bus[T]) Publish(ctx context.Context, queue []Entry[T]) error {
	for _, e := range queue {
		if e.Size > b.MaxEntry {
			return fmt.Errorf("event %s: it's %d bytes, and %s allows %d", e.ID, e.Size, b.Name, b.MaxEntry)
		}
	}
	var failed []error
	wait := 100 * time.Millisecond
	for len(queue) > 0 {
		batch, rest := b.split(queue)
		var bodies []T
		for _, i := range batch {
			bodies = append(bodies, queue[i].Body)
		}
		unsent := func(err error) error {
			return errors.Join(append(failed, fmt.Errorf("%d events weren't published, starting with %s: %w", len(queue), queue[0].ID, err))...)
		}
		refusals, err := b.Send(ctx, bodies)
		if err != nil {
			return unsent(err)
		}
		again := map[int]bool{}
		stuck := map[string]bool{}
		for i, r := range refusals {
			if r == nil {
				continue
			}
			e := &queue[batch[i]]
			if r.Busy {
				if e.tries < b.Retries {
					e.tries++
					again[batch[i]] = true
					continue
				}
				stuck[e.Group] = true
			}
			failed = append(failed, fmt.Errorf("event %s: %s: %s", e.ID, r.Code, r.Message))
		}
		var next []Entry[T]
		for i, e := range queue {
			switch {
			case rest[i] && stuck[e.Group]:
				failed = append(failed, fmt.Errorf("event %s: not sent, because an earlier event with the same subject failed", e.ID))
			case again[i] || rest[i]:
				next = append(next, e)
			}
		}
		queue = next
		if len(again) == 0 {
			wait = 100 * time.Millisecond
			continue
		}
		if err := pause.For(ctx, wait); err != nil {
			return unsent(err)
		}
		wait = min(wait*2, 5*time.Second)
	}
	return errors.Join(failed...)
}

// split picks the next request: positions in queue, and what's left for later.
func (b Bus[T]) split(queue []Entry[T]) (batch []int, rest map[int]bool) {
	rest = map[int]bool{}
	groups := map[string]bool{}
	size := 0
	for i, e := range queue {
		if groups[e.Group] || len(batch) == b.MaxEntries || size+e.Size > b.MaxRequest {
			rest[i] = true
		} else {
			batch = append(batch, i)
			size += e.Size
		}
		groups[e.Group] = true // even if it was left out, so later events for it wait too
	}
	return batch, rest
}
