package msk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awslambda"
)

// batchOf makes what Lambda sends the worker: partitions of one topic. Offsets start at 10.
func batchOf(t *testing.T, topic string, partitions ...[]string) []byte {
	t.Helper()
	records := map[string][]record{}
	for p, events := range partitions {
		name := fmt.Sprintf("%s-%d", topic, p)
		for i, e := range events {
			records[name] = append(records[name], record{Topic: topic, Partition: p, Offset: int64(10 + i), Value: []byte(e)})
		}
	}
	raw, err := json.Marshal(map[string]any{"eventSource": "aws:kafka", "records": records})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func made(source, id, subject string) string {
	return fmt.Sprintf(`{"id":%q,"source":%q,"subject":%q}`, id, source, subject)
}

func TestBatch(t *testing.T) {
	const billing, ledger, none = "busker-prod--billing", "busker-prod--ledger-all", `{"batchItemFailures":[]}`
	gaveUp := &busker.DeliveryError{Attempts: 5, Err: errors.New("it's down")}
	one := func(events ...string) [][]string { return [][]string{events} }
	left := func(places ...string) string {
		var out []string
		for _, p := range places {
			partition, offset, _ := strings.Cut(p, "@")
			out = append(out, fmt.Sprintf(`{"itemIdentifier":{"partition":"%s-%s","offset":%s}}`, billing, partition, offset))
		}
		return `{"batchItemFailures":[` + strings.Join(out, ",") + `]}`
	}
	tests := []struct {
		name    string
		topic   string
		alias   string
		events  [][]string // by partition
		answers map[string]error
		sendErr error // from the dead-letter queue
		want    string
		sent    int
		dead    []string
		err     string
	}{
		{"delivers from two partitions", billing, ledger, [][]string{{made("billing", "e1", "a")}, {made("billing", "e2", "b")}}, nil, nil, none, 2, nil, ""},
		{"nothing", billing, ledger, nil, nil, nil, none, 0, nil, ""},
		{"dead-letters and carries on", billing, ledger, one(made("billing", "e1", "a"), made("billing", "e2", "a")), map[string]error{"e1": gaveUp}, nil, none, 2,
			[]string{"arn:aws:sqs:ap-southeast-2:111111111111:busker-prod--ledger-all--dead 5 it's down busker-prod--billing/0/10 " + made("billing", "e1", "a")}, ""},
		// Lambda may send only what's listed, so everything that wasn't done has to be.
		{"can't dead-letter", billing, ledger, one(made("billing", "e1", "a"), made("billing", "e2", "a"), made("billing", "e3", "a")), map[string]error{"e2": gaveUp}, errors.New("denied"), left("0@11", "0@12"), 2, nil, ""},
		{"runs out of time", billing, ledger, one(made("billing", "e1", "a"), made("billing", "e2", "a")), map[string]error{"e1": context.DeadlineExceeded}, nil, left("0@10", "0@11"), 1, nil, ""},
		{"drops an impostor", billing, ledger, one(made("refunds", "e1", "a"), "nonsense", made("billing", "e2", "a")), nil, nil, none, 1, nil, ""},
		{"an unknown subscription", billing, "busker-prod--new", one(made("billing", "e1", "a")), nil, nil, "", 0, nil, `no subscription uses the alias "busker-prod--new"`},
		{"an unknown source", "busker-prod--new", ledger, one(made("new", "e1", "a")), nil, nil, "", 0, nil, `subscription "ledger-all" doesn't read busker-prod--new`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			sent := 0
			var dead []string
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
				sent++
				return tt.answers[e.ID]
			}
			r, err := newReader(worker.Settings(example()), deliver, func(_ context.Context, queue, body string) error {
				var d struct {
					awslambda.DeadLetter
					record
				}
				if err := json.Unmarshal([]byte(body), &d); err != nil {
					return err
				}
				if tt.sendErr == nil {
					dead = append(dead, fmt.Sprintf("%s %d %s %s/%d/%d %s", queue, d.Attempts, d.Reason, d.Topic, d.Partition, d.Offset, d.Event))
				}
				return tt.sendErr
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := r.batch(context.Background(), tt.alias, batchOf(t, tt.topic, tt.events...))
			if tt.err != "" {
				if err == nil || err.Error() != tt.err {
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
			if sent != tt.sent || !reflect.DeepEqual(dead, tt.dead) {
				t.Errorf("sent %d, want %d\ndead %v, want %v", sent, tt.sent, dead, tt.dead)
			}
		})
	}
}
