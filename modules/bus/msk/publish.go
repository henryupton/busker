package msk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	awssasl "github.com/twmb/franz-go/pkg/sasl/aws"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/publish"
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
	brokers, err := brokersOf(ctx, kafka.NewFromConfig(cfg), c.ClusterARN)
	if err != nil {
		return nil, err
	}
	return NewPublisher(cfg, brokers, b.Name), nil
}

// Publisher keeps its connections open, so make one and share it.
type Publisher struct {
	deployment string
	connect    func() (producer, error)

	mu     sync.Mutex
	client producer
}

// producer is the part of a Kafka client that Publisher uses.
type producer interface {
	Ping(context.Context) error
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	Close()
}

// NewPublisher publishes to the bus called name, using the credentials in cfg. brokers is
// what busker apply prints: addresses separated by commas. It has to run somewhere that can
// reach them. Events with the same subject stay in order, and the error names each event
// that wasn't published.
func NewPublisher(cfg aws.Config, brokers, name string) *Publisher {
	return newPublisher(cfg, brokers, name, nil)
}

// newPublisher lets tests say how to reach the brokers.
func newPublisher(cfg aws.Config, brokers, name string, dial func(ctx context.Context, network, host string) (net.Conn, error)) *Publisher {
	options := append(reach(cfg, brokers, dial), kgo.ProducerBatchMaxBytes(maxBatch), kgo.RecordDeliveryTimeout(time.Minute))
	return &Publisher{deployment: name, connect: func() (producer, error) { return kgo.NewClient(options...) }}
}

// reach is how to connect and sign in.
func reach(cfg aws.Config, brokers string, dial func(ctx context.Context, network, host string) (net.Conn, error)) []kgo.Opt {
	signIn := awssasl.ManagedStreamingIAM(func(ctx context.Context) (awssasl.Auth, error) {
		c, err := cfg.Credentials.Retrieve(ctx)
		return awssasl.Auth{AccessKey: c.AccessKeyID, SecretKey: c.SecretAccessKey, SessionToken: c.SessionToken, UserAgent: "busker"}, err
	})
	connect := kgo.DialTLS()
	if dial != nil {
		connect = kgo.Dialer(dial)
	}
	return []kgo.Opt{kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.ClientID("busker"), kgo.SASL(signIn), connect}
}

const (
	maxBatch = 1048588   // bytes. Kafka's default for the most a topic takes at once
	maxEvent = 1_000_000 // bytes, which leaves room for what Kafka adds
)

// Publish gives up on an event after a minute.
func (p *Publisher) Publish(ctx context.Context, events ...busker.Event) error {
	var queue []publish.Entry[*kgo.Record]
	for _, e := range events {
		if err := e.Validate(); err != nil {
			return err
		}
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("event %s: %w", e.ID, err)
		}
		queue = append(queue, publish.Entry[*kgo.Record]{ID: e.ID, Group: e.Source + "/" + e.Subject, Size: len(data) + len(e.Subject), Body: &kgo.Record{
			Topic: topicName(p.deployment, e.Source), Key: []byte(e.Subject), Value: data,
			Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/cloudevents+json")}},
		}})
	}
	client, err := p.open(ctx)
	if err != nil {
		return err
	}
	bus := publish.Bus[*kgo.Record]{Name: "Kafka", MaxEntries: 1000, MaxRequest: 10 << 20, MaxEntry: maxEvent, Send: func(ctx context.Context, batch []*kgo.Record) ([]*publish.Refusal, error) {
		return refusals(batch, client.ProduceSync(ctx, batch...)), ctx.Err()
	}}
	return bus.Publish(ctx, queue)
}

// open connects once. Without the check, an unreachable cluster would look like a slow one.
func (p *Publisher) open(ctx context.Context) (producer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != nil {
		return p.client, nil
	}
	client, err := p.connect()
	if err != nil {
		return nil, err
	}
	try, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := client.Ping(try); err != nil {
		client.Close()
		return nil, fmt.Errorf("couldn't connect to the brokers, which are usually only reachable from the cluster's own network: %w", err)
	}
	p.client = client
	return client, nil
}

// refusals puts the results in the order the records were given. The client has done all the
// retrying by now, and marking them busy is what holds back the events behind them.
func refusals(batch []*kgo.Record, results kgo.ProduceResults) []*publish.Refusal {
	errs := map[*kgo.Record]error{}
	for _, r := range results {
		errs[r.Record] = r.Err
	}
	out := make([]*publish.Refusal, len(batch))
	for i, r := range batch {
		err := errs[r]
		if err == nil {
			continue
		}
		out[i] = &publish.Refusal{Code: "not published", Message: err.Error(), Busy: true}
		var refused *kerr.Error
		if errors.As(err, &refused) {
			out[i] = &publish.Refusal{Code: refused.Message, Message: refused.Description, Busy: true}
		}
	}
	return out
}

// Close lets go of the connections. Publishing again opens new ones.
func (p *Publisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != nil {
		p.client.Close()
		p.client = nil
	}
}
