// Package deliver sends events to destinations, for buses that can't do it themselves.
package deliver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
)

// Deliverer knows each route's destination.
type Deliverer struct {
	routes  map[string]busker.Route
	secrets secrets
	wait    func(context.Context, time.Duration) error // tests don't want to
}

// New checks that this busker can send to every route's destination.
func New(routes []busker.Route) (*Deliverer, error) {
	d := &Deliverer{routes: map[string]busker.Route{}, secrets: secrets{held: map[string]held{}}, wait: pause.For}
	for _, r := range routes {
		if _, ok := busker.LookupSender(r.Destination.Endpoint.Port); !ok {
			return nil, fmt.Errorf("subscription %q: this busker can't send to port %q", r.Name, r.Destination.Endpoint.Port)
		}
		d.routes[r.Name] = r
	}
	return d, nil
}

// Deliver is a busker.DeliverFunc.
func (d *Deliverer) Deliver(ctx context.Context, route string, event []byte) (err error) {
	attempt := 0
	giveUp := func(err error) error { return &busker.DeliveryError{Attempts: attempt, Err: err} }
	defer func() {
		if p := recover(); p != nil {
			err = giveUp(fmt.Errorf("busker crashed: %v", p)) // so that the events behind it carry on
		}
	}()
	r, ok := d.routes[route]
	if !ok {
		return fmt.Errorf("there's no subscription %q", route)
	}
	m, err := message(r, event)
	if err != nil {
		return giveUp(err)
	}
	for {
		attempt++
		err := d.attempt(ctx, r.Destination.Endpoint, m)
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case attempt >= r.Attempts:
			return giveUp(err)
		}
		if err := d.wait(ctx, busker.RetryWait(attempt)); err != nil {
			return err
		}
	}
}

func (d *Deliverer) attempt(ctx context.Context, to busker.Endpoint, m busker.Message) error {
	ctx, cancel := context.WithTimeout(ctx, busker.AttemptTimeout)
	defer cancel()
	sender, _ := busker.LookupSender(to.Port) // New has checked it exists
	for {
		secret, old, err := d.secrets.get(ctx, to.Secret)
		if err != nil {
			return err
		}
		err = sender.Send(ctx, to, secret, m)
		if !errors.Is(err, busker.ErrRefusedSecret) {
			return hide(err, secret)
		}
		d.secrets.forget(to.Secret)
		if !old {
			return hide(err, secret)
		}
	}
}

// hide keeps a secret out of an error, in case the destination repeated it back.
func hide(err error, secret string) error {
	if err == nil || secret == "" || !strings.Contains(err.Error(), secret) {
		return err
	}
	return errors.New(strings.ReplaceAll(err.Error(), secret, "(secret)"))
}

func message(r busker.Route, event []byte) (busker.Message, error) {
	var e struct{ ID, Source, Subject string }
	if err := json.Unmarshal(event, &e); err != nil {
		return busker.Message{}, fmt.Errorf("it isn't a CloudEvents event in JSON: %w", err)
	}
	m := busker.Message{ID: e.Source + "/" + e.ID}
	if r.Ordered {
		m.Group = e.Source + "/" + e.Subject
	}
	var err error
	m.Body, err = body(r.Payload, event)
	return m, err
}
