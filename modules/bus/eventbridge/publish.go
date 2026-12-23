package eventbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/publish"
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

// NewPublisher publishes to a bus you know the ARN of. The Publisher keeps events with the
// same subject in order, and its error names each event that wasn't published.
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

const maxRequest = 1 << 20 // bytes, over the whole request

func (p publisher) Publish(ctx context.Context, events ...busker.Event) error {
	var queue []publish.Entry[types.PutRawEventsRequestEntry]
	for _, e := range events {
		in, err := entry(e)
		if err != nil {
			return err
		}
		size := len(in.Data)
		for k, v := range in.Metadata {
			size += len(k) + len(v)
		}
		queue = append(queue, publish.Entry[types.PutRawEventsRequestEntry]{ID: e.ID, Group: *in.SystemMetadata.EventGroupId, Size: size, Body: in})
	}
	bus := publish.Bus[types.PutRawEventsRequestEntry]{Name: "EventBridge", MaxEntries: 100, MaxRequest: maxRequest, MaxEntry: maxRequest, Retries: p.retries, Send: p.send}
	return bus.Publish(ctx, queue)
}

func (p publisher) send(ctx context.Context, batch []types.PutRawEventsRequestEntry) ([]*publish.Refusal, error) {
	out, err := p.client.PutRawEvents(ctx, &eventbridgev2.PutRawEventsInput{EventBusArn: &p.bus, Entries: batch})
	if err != nil {
		return nil, err
	}
	refusals := make([]*publish.Refusal, len(out.Entries))
	for i, r := range out.Entries {
		if r.ErrorCode != nil {
			code := *r.ErrorCode
			refusals[i] = &publish.Refusal{Code: code, Message: aws.ToString(r.ErrorMessage), Busy: code == "Throttling" || code == "InternalError"}
		}
	}
	return refusals, nil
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
