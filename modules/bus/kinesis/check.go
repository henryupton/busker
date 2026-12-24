package kinesis

import (
	"fmt"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awsworker"
)

// AWS's limits.
const (
	maxRetentionDays = 365
	maxConsumers     = 20 // on one stream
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
		if err := awsworker.CheckRoute(r, "Kinesis", filter); err != nil {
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
