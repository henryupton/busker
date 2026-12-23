package eventbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
)

// Publisher finds the bus by name. If you publish from another AWS account, use
// NewPublisher with the ARN that busker apply prints.
func (m Bus) Publisher(ctx context.Context, b busker.Bus) (busker.Publisher, error) {
	c, err := busker.DecodeWith[Config](b.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	cfg.Region = c.Region
	name := busker.Name(b.Name, 256, "bus")
	arn, err := findBus(ctx, eventbridgev2.NewFromConfig(cfg), c.AccountID, name)
	if err != nil {
		return nil, err
	}
	if arn == "" {
		return nil, fmt.Errorf("bus %q doesn't exist in account %s, so run busker apply first", name, c.AccountID)
	}
	return NewPublisher(cfg, arn), nil
}

// NewPublisher publishes to a bus you know the ARN of.
func NewPublisher(cfg aws.Config, busARN string) busker.Publisher {
	return publisher{eventbridgev2.NewFromConfig(cfg), busARN, 8}
}

type publisher struct {
	client interface {
		PutRawEvents(context.Context, *eventbridgev2.PutRawEventsInput, ...func(*eventbridgev2.Options)) (*eventbridgev2.PutRawEventsOutput, error)
	}
	bus     string
	retries int // of an event that AWS throttles or fails on
}

const (
	maxEntries = 100
	maxRequest = 1 << 20 // bytes, over the whole request
)

type pending struct {
	id    string
	entry types.PutRawEventsRequestEntry
	size  int
	tries int
}

// Publish sends events in order. AWS can refuse one entry and accept the ones after it, so
// a request never holds two events with the same subject, and a refused event holds back
// the ones behind it. The error names each event that wasn't published.
func (p publisher) Publish(ctx context.Context, events ...busker.Event) error {
	var queue []pending
	for _, e := range events {
		in, err := entry(e)
		if err != nil {
			return err
		}
		size := len(in.Data)
		for k, v := range in.Metadata {
			size += len(k) + len(v)
		}
		if size > maxRequest {
			return fmt.Errorf("event %s: it's %d bytes, and EventBridge allows %d", e.ID, size, maxRequest)
		}
		queue = append(queue, pending{id: e.ID, entry: in, size: size})
	}

	var failed []error
	wait := 100 * time.Millisecond
	for len(queue) > 0 {
		batch, rest := split(queue)
		in := &eventbridgev2.PutRawEventsInput{EventBusArn: &p.bus}
		for _, e := range batch {
			in.Entries = append(in.Entries, queue[e].entry)
		}
		out, err := p.client.PutRawEvents(ctx, in)
		if err != nil {
			return errors.Join(append(failed, fmt.Errorf("%d events weren't published, starting with %s: %w", len(queue), queue[0].id, err))...)
		}
		again := map[int]bool{}
		stuck := map[string]bool{}
		for i, r := range out.Entries {
			e := &queue[batch[i]]
			if r.ErrorCode == nil {
				continue
			}
			if code := *r.ErrorCode; code == "Throttling" || code == "InternalError" {
				if e.tries < p.retries {
					e.tries++
					again[batch[i]] = true
					continue
				}
				stuck[*e.entry.SystemMetadata.EventGroupId] = true
			}
			failed = append(failed, fmt.Errorf("event %s: %s: %s", e.id, *r.ErrorCode, aws.ToString(r.ErrorMessage)))
		}
		var next []pending
		for i, e := range queue {
			switch {
			case rest[i] && stuck[*e.entry.SystemMetadata.EventGroupId]:
				failed = append(failed, fmt.Errorf("event %s: not sent, because an earlier event with the same subject failed", e.id))
			case again[i] || rest[i]:
				next = append(next, e)
			}
		}
		queue = next
		if len(again) == 0 {
			wait = 100 * time.Millisecond
			continue
		}
		if err := sleep(ctx, wait); err != nil {
			return errors.Join(append(failed, fmt.Errorf("%d events weren't published, starting with %s: %w", len(queue), queue[0].id, err))...)
		}
		wait = min(wait*2, 5*time.Second)
	}
	return errors.Join(failed...)
}

// split picks the next request: positions in queue, and what's left for later.
func split(queue []pending) (batch []int, rest map[int]bool) {
	rest = map[int]bool{}
	groups := map[string]bool{}
	size := 0
	for i, e := range queue {
		group := *e.entry.SystemMetadata.EventGroupId
		if groups[group] || len(batch) == maxEntries || size+e.size > maxRequest {
			rest[i] = true
		} else {
			batch = append(batch, i)
			size += e.size
		}
		groups[group] = true // even if it was left out, so later events for it wait too
	}
	return batch, rest
}

func entry(e busker.Event) (types.PutRawEventsRequestEntry, error) {
	if err := e.Validate(); err != nil {
		return types.PutRawEventsRequestEntry{}, err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return types.PutRawEventsRequestEntry{}, fmt.Errorf("event %s: %w", e.ID, err)
	}
	return types.PutRawEventsRequestEntry{
		Data: data, Metadata: map[string]string{"ce-source": e.Source, "ce-type": e.Type},
		SystemMetadata: &types.PutRawEventsSystemMetadata{
			ContentType: aws.String("application/json"), EventGroupId: aws.String(safeID(e.Source + "/" + e.Subject)), DeduplicationId: aws.String(safeID(e.Source + "/" + e.ID)),
		},
	}, nil
}

// SQS allows only these characters in a message group, and AWS allows 128 of them.
var idPattern = regexp.MustCompile("^[!-~]{1,128}$")

func safeID(id string) string {
	if idPattern.MatchString(id) {
		return id
	}
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}
