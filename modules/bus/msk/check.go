package msk

import (
	"fmt"
	"maps"
	"slices"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awsworker"
)

// AWS's limits.
const (
	maxMappings = 100  // that can share pollers
	maxPolicy   = 6144 // characters in an IAM policy
)

// Check reports what MSK can't do, before anything calls AWS.
func (Bus) Check(b busker.Broker) []error {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return []error{fmt.Errorf("bus: with: %w", err)}
	}
	var errs []error
	for _, s := range b.Sources {
		if awskit.ARNField(s.Principal.ID, 4) != c.AccountID {
			errs = append(errs, fmt.Errorf("source %q: its role is in another AWS account, and on MSK it has to be in the cluster's", s.Name))
		}
	}
	mappings := 0
	for _, r := range b.Routes {
		if err := awsworker.CheckRoute(r, "MSK", filter); err != nil {
			errs = append(errs, fmt.Errorf("subscription %q: %w", r.Name, err))
		}
		if r.Enabled {
			mappings += len(r.Sources)
		}
	}
	if mappings > maxMappings {
		errs = append(errs, fmt.Errorf("bus: counting each source a subscription names, there are %d to read, and Lambda allows %d", mappings, maxMappings))
	}
	local, _ := awskit.Publishers(b.Sources, c.AccountID)
	for _, role := range slices.Sorted(maps.Keys(local)) {
		if n := len(publishDocument(c.ClusterARN, topicNames(b.Bus.Name, local[role]))); n > maxPolicy {
			errs = append(errs, fmt.Errorf("%s publishes for %d sources, which needs a policy of %d characters, and IAM allows %d. Use a second role", role, len(local[role]), n, maxPolicy))
		}
	}
	return errs
}
