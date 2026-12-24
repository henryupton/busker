package pubsub

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
)

const (
	maxRetentionDays = 31
	maxName          = 255

	// pushTimeout is the longest that Pub/Sub waits for the worker to finish with an event
	// before it sends it again. Every attempt has to fit in, with toDeadLetter to spare.
	pushTimeout  = 600 * time.Second
	toDeadLetter = 10 * time.Second
	maxAttempts  = 20
)

// Check reports what Pub/Sub can't do, before anything calls Google.
func (Bus) Check(b busker.Broker) []error {
	var errs []error
	add := func(what string, err error) {
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
		}
	}
	if _, err := busker.DecodeWith[Config](b.Bus.With); err != nil {
		return []error{fmt.Errorf("bus: with: %w", err)}
	}
	if b.Bus.RetentionDays > maxRetentionDays {
		add("bus", fmt.Errorf("Pub/Sub keeps events for %d days at most", maxRetentionDays))
	}
	add("bus", gcpkit.CheckLabels(b.Bus.Labels))
	for _, s := range b.Sources {
		add(fmt.Sprintf("source %q", s.Name), gcpkit.CheckLabels(s.Labels))
	}
	for _, r := range b.Routes {
		add(fmt.Sprintf("subscription %q", r.Name), checkRoute(b.Bus.Name, r))
	}
	return errs
}

func checkRoute(deployment string, r busker.Route) error {
	errs := []error{gcpkit.CheckLabels(r.Labels)}
	for _, source := range r.Sources {
		if n := len(busker.Prefix(deployment) + r.Name + "--" + source + "--" + anyOrder); n > maxName {
			errs = append(errs, fmt.Errorf("its name and source %q's make a name of %d characters, and Pub/Sub allows %d", source, n, maxName))
		}
	}
	if r.Attempts > maxAttempts {
		errs = append(errs, fmt.Errorf("attempts can be %d at most on Pub/Sub", maxAttempts))
	}
	if store, _, _ := strings.Cut(r.Destination.Endpoint.Secret, ":"); store != "" {
		if _, ok := busker.LookupSecretStore(store); !ok {
			errs = append(errs, fmt.Errorf("destination %q: secret store %q isn't built into this busker", r.Destination.Name, store))
		} else if store == "aws-secretsmanager" {
			errs = append(errs, fmt.Errorf("destination %q: the worker runs in Google Cloud, so it can't read a secret from AWS", r.Destination.Name))
		}
	}
	return errors.Join(errs...)
}
