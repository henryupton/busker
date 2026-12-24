package kinesis

import (
	"errors"
	"fmt"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
)

// Limits that AWS sets, except for attempts. They all have to fit in one 15-minute run of
// the worker, or an event could be started again forever and never be dead-lettered.
const (
	maxRetentionDays = 365
	maxConsumers     = 20 // on one stream
	maxFilterBytes   = 4096
	maxAttempts      = 20
)

// Check reports what Kinesis can't do, before anything calls AWS.
func (Bus) Check(b busker.Broker) []error {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return []error{fmt.Errorf("bus: with: %w", err)}
	}
	var errs []error
	if b.Bus.RetentionDays > maxRetentionDays {
		errs = append(errs, fmt.Errorf("bus: Kinesis keeps events for %d days at most", maxRetentionDays))
	}
	readers := map[string]int{}
	for _, r := range b.Routes {
		if err := checkRoute(r); err != nil {
			errs = append(errs, fmt.Errorf("subscription %q: %w", r.Name, err))
		}
		if r.Enabled {
			for _, source := range r.Sources {
				readers[source]++
			}
		}
	}
	for _, s := range b.Sources {
		if n := readers[s.Name]; n > maxConsumers {
			errs = append(errs, fmt.Errorf("source %q: %d subscriptions read it, and Kinesis allows %d", s.Name, n, maxConsumers))
		}
		if c.KMSKeyARN == "" && awskit.ARNField(s.Principal.ID, 4) != c.AccountID {
			errs = append(errs, fmt.Errorf("source %q: its role is in another AWS account, so the bus needs kms_key_arn", s.Name))
		}
	}
	return errs
}

func checkRoute(r busker.Route) error {
	errs := []error{awskit.CheckOrdering(r)}
	if r.Attempts > maxAttempts {
		errs = append(errs, fmt.Errorf("attempts can be %d at most on Kinesis", maxAttempts))
	}
	for _, source := range r.Sources {
		if n := len(filter(source, r.Types)); n > maxFilterBytes {
			errs = append(errs, fmt.Errorf("its event types need a filter of %d bytes, and Lambda allows %d. Use events: \"*\" or split it up", n, maxFilterBytes))
			break
		}
	}
	if store, _, _ := strings.Cut(r.Destination.Endpoint.Secret, ":"); store != "" {
		if _, ok := busker.LookupSecretStore(store); !ok {
			errs = append(errs, fmt.Errorf("destination %q: secret store %q isn't built into this busker", r.Destination.Name, store))
		} else if store == "gcp-secretmanager" {
			errs = append(errs, fmt.Errorf("destination %q: the worker runs in AWS, so it can't read a secret from Google Cloud", r.Destination.Name))
		}
	}
	return errors.Join(errs...)
}
