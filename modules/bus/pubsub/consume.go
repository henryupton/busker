package pubsub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	_ "golang.org/x/crypto/x509roots/fallback" // the worker's image has no root certificates
	"google.golang.org/api/option"
	"google.golang.org/api/pubsub/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// Consume is what the Cloud Run service runs. Pub/Sub sends it one event in each request.
func (Bus) Consume(ctx context.Context, b busker.Broker, deliver busker.DeliverFunc) error {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{ReplaceAttr: forGoogle})))
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return fmt.Errorf("with: %w", err)
	}
	client, err := gcpkit.NewClient(ctx, c.Project)
	if err != nil {
		return err
	}
	api, err := pubsub.NewService(ctx, option.WithHTTPClient(client))
	if err != nil {
		return err
	}
	w := newReceiver(b, deliver, func(ctx context.Context, topic string, body []byte) error {
		_, err := api.Projects.Topics.Publish("projects/"+c.Project+"/topics/"+topic, &pubsub.PublishRequest{
			Messages: []*pubsub.PubsubMessage{{Data: base64.StdEncoding.EncodeToString(body)}},
		}).Context(ctx).Do()
		return err
	})
	if store, ok := busker.LookupSecretStore(strings.TrimSuffix(gcpkit.SecretStore, ":")); ok {
		waitForAccess(ctx, store, secretsOf(b.Routes, c.Project), accessTimeout)
	}
	listener, err := net.Listen("tcp", ":"+os.Getenv("PORT"))
	if err != nil {
		return err
	}
	return serve(ctx, listener, w)
}

// forGoogle uses the names that Cloud Logging looks for.
func forGoogle(_ []string, a slog.Attr) slog.Attr {
	switch a.Key {
	case slog.LevelKey:
		a.Key = "severity"
	case slog.MessageKey:
		a.Key = "message"
	}
	return a
}

// accessTimeout is less than Cloud Run waits for a new container to start listening.
const accessTimeout = 3 * time.Minute

// waitForAccess holds the worker back until it can read its secrets, because Google can take
// a few minutes to act on a new permission. Cloud Run keeps sending events to the last
// version until this one is listening. Any other problem with a secret is left for deliver to
// report, so that it only affects the events that need it.
func waitForAccess(ctx context.Context, store busker.SecretStore, secrets []string, limit time.Duration) {
	for _, name := range secrets {
		err := kit.Retry(ctx, limit, func(err error) bool { return gcpkit.IsStatus(err, http.StatusForbidden) }, func() error {
			_, err := store.Secret(ctx, name)
			return err
		})
		if err != nil {
			slog.Warn("couldn't read a secret", "secret", name, "error", err.Error())
		}
	}
}

// serve stops when ctx is done. Pub/Sub sends anything unfinished again.
func serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	stop := context.AfterFunc(ctx, func() { server.Close() })
	defer stop()
	if err := server.Serve(listener); ctx.Err() == nil {
		return err
	}
	return nil
}

// receiver answers Pub/Sub.
type receiver struct {
	deployment string
	routes     map[string]reading // by subscription name
	deliver    busker.DeliverFunc
	send       func(ctx context.Context, topic string, body []byte) error
}

// reading is one route's subscription to one source.
type reading struct {
	busker.Route
	source string
}

func newReceiver(b busker.Broker, deliver busker.DeliverFunc, send func(context.Context, string, []byte) error) receiver {
	w := receiver{b.Bus.Name, map[string]reading{}, deliver, send}
	for _, r := range b.Routes {
		for _, source := range r.Sources {
			w.routes[subscriptionName(b.Bus.Name, r, source)] = reading{r, source}
		}
	}
	return w
}

// push is what Pub/Sub sends.
type push struct {
	Subscription string
	Message      message
}

type message struct {
	Data        []byte
	MessageID   string
	PublishTime time.Time
}

const maxRequest = 20 << 20 // Pub/Sub allows 10 MB, which base64 makes bigger

// ServeHTTP answers 204 once it's finished with an event. Pub/Sub sends it again after
// anything else.
func (w receiver) ServeHTTP(out http.ResponseWriter, req *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(out, req.Body, maxRequest))
	var in push
	if err == nil {
		err = json.Unmarshal(raw, &in)
	}
	if err != nil {
		http.Error(out, "this isn't from Pub/Sub", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), pushTimeout)
	defer cancel()
	if err := w.one(ctx, gcpkit.LastPart(in.Subscription), in.Message); err != nil {
		slog.Error("couldn't finish with an event, so Pub/Sub will send it again", "subscription", in.Subscription, "message_id", in.Message.MessageID, "error", err.Error())
		http.Error(out, "try again", http.StatusServiceUnavailable)
		return
	}
	out.WriteHeader(http.StatusNoContent)
}

// one returns an error if the event has to come round again. That includes one for a
// subscription it doesn't know, because an apply may be halfway through.
func (w receiver) one(ctx context.Context, subscription string, m message) error {
	r, ok := w.routes[subscription]
	if !ok {
		return errors.New("this worker doesn't know the subscription")
	}
	log := slog.With("subscription", r.Name, "topic", topicName(w.deployment, r.source), "message_id", m.MessageID)
	var e struct{ Source, Type string }
	if _ = json.Unmarshal(m.Data, &e); e.Source != r.source {
		log.Warn("dropped an event that says it's from another source", "source", e.Source)
		return nil
	}
	if len(r.Types) > 0 && !slices.Contains(r.Types, e.Type) {
		return nil
	}
	err := w.deliver(ctx, r.Name, m.Data)
	var gaveUp *busker.DeliveryError
	if !errors.As(err, &gaveUp) {
		return err
	}
	log.Warn("couldn't deliver an event, so it's going to the dead-letter queue", "attempts", gaveUp.Attempts, "error", gaveUp.Error())
	body, err := deadLetterFor(r, topicName(w.deployment, r.source), m, gaveUp)
	if err != nil {
		return err
	}
	if err := w.send(ctx, deadLetterName(w.deployment, r.Name), body); err != nil {
		return fmt.Errorf("write to the dead-letter queue: %w", err)
	}
	return nil
}

// deadLetter is what goes in the queue.
type deadLetter struct {
	Subscription string          `json:"subscription"`
	Reason       string          `json:"reason"`
	Attempts     int             `json:"attempts"`
	Time         time.Time       `json:"time"`
	Topic        string          `json:"topic"`
	MessageID    string          `json:"message_id"`
	PublishTime  time.Time       `json:"publish_time"`
	Event        json.RawMessage `json:"event,omitempty"`
}

const (
	maxMessage = 7 << 20 // bytes, which is 10 MB once it's in base64
	maxReason  = 2000
)

func deadLetterFor(r reading, topic string, m message, why *busker.DeliveryError) ([]byte, error) {
	reason := []rune(why.Error())
	d := deadLetter{
		Subscription: r.Name, Reason: string(reason[:min(len(reason), maxReason)]), Attempts: why.Attempts, Time: time.Now().UTC(),
		Topic: topic, MessageID: m.MessageID, PublishTime: m.PublishTime, Event: m.Data,
	}
	raw, err := json.Marshal(d)
	if err == nil && len(raw) > maxMessage {
		d.Event, d.Reason = nil, "the event is too big for the queue, so it's only in the topic. "+d.Reason
		raw, err = json.Marshal(d)
	}
	return raw, err
}
