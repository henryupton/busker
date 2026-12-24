package kinesis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awslambda"
)

// batchOf makes what Lambda sends the worker. Each event's sequence number is its position.
func batchOf(t *testing.T, stream, consumer string, events ...string) []byte {
	t.Helper()
	var in struct{ Records []record }
	for i, e := range events {
		r := record{EventSourceARN: "arn:aws:kinesis:ap-southeast-2:111111111111:stream/" + stream + "/consumer/" + consumer + ":1798069171"}
		r.Kinesis.SequenceNumber, r.Kinesis.Data = fmt.Sprint(i), []byte(e)
		in.Records = append(in.Records, r)
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func made(source, id, subject string) string {
	return fmt.Sprintf(`{"id":%q,"source":%q,"subject":%q}`, id, source, subject)
}

func TestBatch(t *testing.T) {
	const billing, ledger = "busker-prod--billing", "busker-prod--ledger-all"
	gaveUp := &busker.DeliveryError{Attempts: 5, Err: errors.New("it's down")}
	tests := []struct {
		name     string
		stream   string
		consumer string
		events   []string
		answers  map[string]error // by event ID
		sendErr  error            // from the dead-letter queue
		want     string
		sent     []string // in the order that matters: within a subject
		dead     []string
		err      string
	}{
		{"delivers", billing, ledger, []string{made("billing", "e1", "a"), made("billing", "e2", "a")}, nil, nil, `{"batchItemFailures":[]}`, []string{"e1", "e2"}, nil, ""},
		{"nothing", billing, ledger, nil, nil, nil, `{"batchItemFailures":[]}`, nil, nil, ""},
		{"dead-letters and carries on", billing, ledger, []string{made("billing", "e1", "a"), made("billing", "e2", "a")}, map[string]error{"e1": gaveUp}, nil, `{"batchItemFailures":[]}`,
			[]string{"e1", "e2"}, []string{"arn:aws:sqs:ap-southeast-2:111111111111:busker-prod--ledger-all--dead 5 it's down " + made("billing", "e1", "a")}, ""},
		{"can't dead-letter", billing, ledger, []string{made("billing", "e1", "a"), made("billing", "e2", "a")}, map[string]error{"e1": gaveUp}, errors.New("denied"), `{"batchItemFailures":[{"itemIdentifier":"0"}]}`,
			[]string{"e1"}, nil, ""},
		{"runs out of time", billing, ledger, []string{made("billing", "e1", "a"), made("billing", "e2", "a"), made("billing", "e3", "a")}, map[string]error{"e2": context.DeadlineExceeded}, nil,
			`{"batchItemFailures":[{"itemIdentifier":"1"}]}`, []string{"e1", "e2"}, nil, ""},
		{"drops an impostor", billing, ledger, []string{made("orders", "e1", "a"), made("billing", "e2", "a"), "nonsense"}, nil, nil, `{"batchItemFailures":[]}`, []string{"e2"}, nil, ""},
		{"an unknown subscription", billing, "busker-prod--new", []string{made("billing", "e1", "a")}, nil, nil, "", nil, nil, "no subscription uses arn:"},
		{"an unknown source", "busker-prod--new", ledger, []string{made("new", "e1", "a")}, nil, nil, "", nil, nil, `subscription "ledger-all" doesn't read busker-prod--new`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var sent, dead []string
			deliver := func(_ context.Context, route string, event []byte) error {
				var e busker.Event
				if err := json.Unmarshal(event, &e); err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				if route != "ledger-all" {
					t.Errorf("delivered to %s", route)
				}
				sent = append(sent, e.ID)
				return tt.answers[e.ID]
			}
			r, err := newReader(worker.Settings(example()), deliver, func(_ context.Context, queue, body string) error {
				var d awslambda.DeadLetter
				if err := json.Unmarshal([]byte(body), &d); err != nil {
					return err
				}
				if tt.sendErr == nil {
					dead = append(dead, fmt.Sprintf("%s %d %s %s", queue, d.Attempts, d.Reason, d.Event))
				}
				return tt.sendErr
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := r.batch(context.Background(), "", batchOf(t, tt.stream, tt.consumer, tt.events...))
			if tt.err != "" {
				if err == nil || !strings.HasPrefix(err.Error(), tt.err) {
					t.Errorf("got %v, want %s", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if raw, _ := json.Marshal(got); string(raw) != tt.want {
				t.Errorf("answered %s, want %s", raw, tt.want)
			}
			if !reflect.DeepEqual(sent, tt.sent) || !reflect.DeepEqual(dead, tt.dead) {
				t.Errorf("sent %v, want %v\ndead %v, want %v", sent, tt.sent, dead, tt.dead)
			}
		})
	}
}

func TestBatchNeedsTimeForTheLongestDelivery(t *testing.T) {
	r, err := newReader(worker.Settings(example()), func(context.Context, string, []byte) error { t.Error("started anyway"); return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // five attempts can take 65 seconds
	defer cancel()
	got, err := r.batch(ctx, "", batchOf(t, "busker-prod--billing", "busker-prod--ledger-all", made("billing", "e1", "a")))
	if raw, _ := json.Marshal(got); err != nil || string(raw) != `{"batchItemFailures":[{"itemIdentifier":"0"}]}` {
		t.Errorf("got %s, %v", raw, err)
	}
}
