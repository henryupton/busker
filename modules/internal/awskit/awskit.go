// Package awskit has what the AWS modules share.
package awskit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
	"github.com/henryupton/busker/reconcile"
)

var (
	regionPattern  = regexp.MustCompile(`^[a-z]{2}(-[a-z]+)+-[0-9]+$`)
	accountPattern = regexp.MustCompile(`^[0-9]{12}$`)
)

// ValidateAccount checks the two settings that say where a deployment lives.
func ValidateAccount(region, account string) error {
	switch {
	case region == "":
		return errors.New("region is required")
	case !regionPattern.MatchString(region):
		return fmt.Errorf("region %q isn't an AWS Region", region)
	case account == "":
		return errors.New("account_id is required")
	case !accountPattern.MatchString(account):
		return errors.New("account_id must be 12 digits, in quotes") // unquoted, YAML drops a leading zero
	}
	return nil
}

// CheckOrdering makes sure an ordered route goes to a FIFO queue, and the other way round.
func CheckOrdering(r busker.Route) error {
	fifo := strings.HasSuffix(r.Destination.Endpoint.Address, ".fifo")
	switch {
	case r.Destination.Endpoint.Port != "aws-sqs" || r.Ordered == fifo:
		return nil
	case fifo:
		return fmt.Errorf("destination %q is a FIFO queue, so set ordered: true", r.Destination.Name)
	}
	return fmt.Errorf("ordered delivery needs a FIFO queue, and destination %q isn't one", r.Destination.Name)
}

// CheckCredentials refuses credentials for any account but this one.
func CheckCredentials(ctx context.Context, cfg aws.Config, account string) error {
	me, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return fmt.Errorf("check AWS credentials: %w", err)
	}
	if got := aws.ToString(me.Account); got != account {
		return fmt.Errorf("your AWS credentials are for account %s, and bus.yml says %s", got, account)
	}
	return nil
}

// Scope is where a deployment lives.
type Scope struct{ Region, Account, Deployment string }

func Partition(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(region, "us-gov-"):
		return "aws-us-gov"
	}
	return "aws"
}

func (s Scope) ARN(service, resource string) string {
	return "arn:" + Partition(s.Region) + ":" + service + ":" + s.Region + ":" + s.Account + ":" + resource
}

// IAMPath groups a deployment's roles and policies, because IAM can list by path but not by tag.
func (s Scope) IAMPath() string { return "/busker/" + s.Deployment + "/" }

func (s Scope) IAMARN(kind, name string) string {
	return "arn:" + Partition(s.Region) + ":iam::" + s.Account + ":" + kind + s.IAMPath() + name
}

// LastPart is what follows the last slash in an ARN, such as a role's name.
func LastPart(arn string) string { return arn[strings.LastIndex(arn, "/")+1:] }

// ARNField returns one colon-separated part of an ARN: 3 is the Region and 4 the account.
func ARNField(arn string, i int) string {
	if parts := strings.SplitN(arn, ":", 6); len(parts) == 6 {
		return parts[i]
	}
	return ""
}

const (
	SecretStore = "aws-secretsmanager:" // starts a reference to a secret
	OwnerTag    = "busker:deployment"
)

// Tags adds the ownership tag to a resource's labels.
func (s Scope) Tags(labels map[string]string) map[string]string {
	out := map[string]string{OwnerTag: s.Deployment}
	maps.Copy(out, labels)
	return out
}

// Labels checks a resource belongs to this deployment and returns its other tags. Tags
// starting aws: are AWS's own and can't be changed.
func (s Scope) Labels(kind, name string, tags map[string]string) (map[string]string, error) {
	if tags[OwnerTag] != s.Deployment {
		return nil, reconcile.ErrNotOurs{Kind: kind, Name: name}
	}
	out := map[string]string{}
	for k, v := range tags {
		if k != OwnerTag && !strings.HasPrefix(k, "aws:") {
			out[k] = v
		}
	}
	return out, nil
}

// ChangedTags works out what to set and what to remove.
func ChangedTags(live, want map[string]string) (set map[string]string, remove []string) {
	set = map[string]string{}
	for k, v := range want {
		if have, ok := live[k]; !ok || have != v {
			set[k] = v
		}
	}
	for _, k := range slices.Sorted(maps.Keys(live)) {
		if _, ok := want[k]; !ok {
			remove = append(remove, k)
		}
	}
	return set, remove
}

// Publishers groups enabled sources by role. Roles in the bus's own account get an IAM
// policy; roles elsewhere go in the bus's resource policy.
func Publishers(sources []busker.Source, account string) (local, remote map[string][]string) {
	local, remote = map[string][]string{}, map[string][]string{}
	for _, s := range sources {
		if !s.Enabled {
			continue
		}
		into := remote
		if ARNField(s.Principal.ID, 4) == account {
			into = local
		}
		into[s.Principal.ID] = append(into[s.Principal.ID], s.Name)
	}
	return local, remote
}

// Each calls fn on every item, eight at a time, and keeps the order. A nil result is left
// out, which is how a List skips something deleted since it was listed.
func Each[T any](ctx context.Context, items []T, fn func(context.Context, T) (*busker.Resource, error)) ([]busker.Resource, error) {
	found, errs := make([]*busker.Resource, len(items)), make([]error, len(items))
	slots := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, item := range items {
		slots <- struct{}{}
		wg.Go(func() {
			found[i], errs[i] = fn(ctx, item)
			<-slots
		})
	}
	wg.Wait()
	var out []busker.Resource
	for i, r := range found {
		if errs[i] != nil {
			return nil, errs[i]
		}
		if r != nil {
			out = append(out, *r)
		}
	}
	return out, nil
}

// Retry repeats do while again says its error will pass, for at most limit.
func Retry(ctx context.Context, limit time.Duration, again func(error) bool, do func() error) error {
	deadline := time.Now().Add(limit)
	for wait := 500 * time.Millisecond; ; wait = min(wait*2, 5*time.Second) {
		err := do()
		if err == nil || !again(err) || time.Now().Add(wait).After(deadline) {
			return err
		}
		if err := pause.For(ctx, wait); err != nil {
			return err
		}
	}
}

// IsCode reports whether AWS returned one of these error codes.
func IsCode(err error, codes ...string) bool {
	var api smithy.APIError
	return errors.As(err, &api) && slices.Contains(codes, api.ErrorCode())
}

// Gone turns "it doesn't exist" into success, for deletes.
func Gone(err error) error {
	if IsCode(err, "ResourceNotFoundException", "NoSuchEntity", "NoSuchEntityException", "QueueDoesNotExist", "AWS.SimpleQueueService.NonExistentQueue") {
		return nil
	}
	return err
}

// Resource wraps a spec. The specs above hold nothing that JSON can't encode.
func Resource(kind, name string, spec any) busker.Resource {
	raw, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	out := busker.Resource{Kind: kind, Name: name}
	if err := json.Unmarshal(raw, &out.Spec); err != nil {
		panic(err)
	}
	return out
}

// SpecOf reads a resource's spec back into its struct.
func SpecOf[T any](r busker.Resource) (T, error) {
	var out T
	raw, err := json.Marshal(r.Spec)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}
