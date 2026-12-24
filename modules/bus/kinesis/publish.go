package kinesis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/publish"
	"github.com/henryupton/busker/modules/internal/awskit"
)

func (Bus) Publisher(ctx context.Context, b busker.Bus) (busker.Publisher, error) {
	c, err := busker.DecodeWith[Config](b.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(c.Region))
	if err != nil {
		return nil, err
	}
	return NewPublisher(cfg, c.AccountID, b.Name), nil
}

// NewPublisher publishes to the streams of the bus called name, in the AWS account it was
// created in and the Region of cfg. It keeps events with the same subject in order, and its
// error names each event that wasn't published.
func NewPublisher(cfg aws.Config, accountID, name string) busker.Publisher {
	return publisher{kinesis.NewFromConfig(cfg), awskit.Scope{Region: cfg.Region, Account: accountID, Deployment: name}, 8}
}

type publisher struct {
	client interface {
		PutRecords(context.Context, *kinesis.PutRecordsInput, ...func(*kinesis.Options)) (*kinesis.PutRecordsOutput, error)
	}
	bus     awskit.Scope
	retries int // of an event that AWS throttles or fails on
}

func (p publisher) Publish(ctx context.Context, events ...busker.Event) error {
	var order []string
	streams := map[string][]publish.Entry[types.PutRecordsRequestEntry]{} // by source
	for _, e := range events {
		if err := e.Validate(); err != nil {
			return err
		}
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("event %s: %w", e.ID, err)
		}
		if streams[e.Source] == nil {
			order = append(order, e.Source)
		}
		key := partitionKey(e.Source, e.Subject)
		streams[e.Source] = append(streams[e.Source], publish.Entry[types.PutRecordsRequestEntry]{
			ID: e.ID, Group: key, Size: len(data) + len(key), Body: types.PutRecordsRequestEntry{Data: data, PartitionKey: &key},
		})
	}
	for _, source := range order {
		bus := publish.Bus[types.PutRecordsRequestEntry]{Name: "Kinesis", MaxEntries: 500, MaxRequest: 10 << 20, MaxEntry: 1 << 20, Retries: p.retries,
			Send: func(ctx context.Context, batch []types.PutRecordsRequestEntry) ([]*publish.Refusal, error) {
				return p.send(ctx, p.bus.ARN("kinesis", "stream/"+streamName(p.bus.Deployment, source)), batch)
			}}
		if err := bus.Publish(ctx, streams[source]); err != nil {
			return err
		}
	}
	return nil
}

func (p publisher) send(ctx context.Context, stream string, batch []types.PutRecordsRequestEntry) ([]*publish.Refusal, error) {
	out, err := p.client.PutRecords(ctx, &kinesis.PutRecordsInput{StreamARN: &stream, Records: batch})
	if err != nil {
		return nil, err
	}
	refusals := make([]*publish.Refusal, len(out.Records))
	for i, r := range out.Records {
		if r.ErrorCode != nil {
			refusals[i] = &publish.Refusal{Code: *r.ErrorCode, Message: aws.ToString(r.ErrorMessage), Busy: true} // both of its codes pass
		}
	}
	return refusals, nil
}

const maxPartitionKey = 256 // characters

// partitionKey keeps a subject's events in one shard, and so in order.
func partitionKey(source, subject string) string {
	key := source + "/" + subject
	if utf8.RuneCountInString(key) <= maxPartitionKey {
		return key
	}
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}
