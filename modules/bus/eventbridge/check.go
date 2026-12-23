package eventbridge

import (
	"errors"
	"fmt"
	"strings"

	"github.com/henryupton/busker"
)

const (
	maxRetentionDays = 365
	secretStore      = "aws-secretsmanager:"
)

// Check reports what EventBridge can't do, before anything calls AWS.
func (Bus) Check(b busker.Broker) []error {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return []error{fmt.Errorf("bus: with: %w", err)}
	}
	var errs []error
	if b.Bus.RetentionDays > maxRetentionDays {
		errs = append(errs, fmt.Errorf("bus: EventBridge keeps events for %d days at most", maxRetentionDays))
	}
	for _, d := range b.Destinations {
		if err := checkEndpoint(d.Endpoint, c); err != nil {
			errs = append(errs, fmt.Errorf("destination %q: %w", d.Name, err))
		}
	}
	for _, r := range b.Routes {
		if r.Destination.Endpoint.Port != "aws-sqs" {
			continue
		}
		fifo := strings.HasSuffix(r.Destination.Endpoint.Address, ".fifo")
		if r.Ordered && !fifo {
			errs = append(errs, fmt.Errorf("subscription %q: ordered delivery needs a FIFO queue, and destination %q isn't one", r.Name, r.Destination.Name))
		}
		if !r.Ordered && fifo {
			errs = append(errs, fmt.Errorf("subscription %q: destination %q is a FIFO queue, so set ordered: true", r.Name, r.Destination.Name))
		}
	}
	return errs
}

func checkEndpoint(e busker.Endpoint, c Config) error {
	switch e.Port {
	case "http":
		if e.Secret == "" {
			return errors.New("EventBridge needs auth on an http destination")
		}
		if !strings.HasPrefix(e.Secret, secretStore) {
			return errors.New("EventBridge can only read secrets from aws-secretsmanager")
		}
	case "aws-sqs":
		if arnField(e.Address, 3) != c.Region || arnField(e.Address, 4) != c.AccountID {
			return errors.New("the queue must be in the bus's own account and Region")
		}
	}
	return nil
}

// arnField returns one colon-separated part of an ARN: 3 is the Region and 4 the account.
func arnField(arn string, i int) string {
	if parts := strings.SplitN(arn, ":", 6); len(parts) == 6 {
		return parts[i]
	}
	return ""
}
