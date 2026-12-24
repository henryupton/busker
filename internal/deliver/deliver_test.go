package deliver

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/henryupton/busker"
)

func TestBody(t *testing.T) {
	const event = `{"id":"e1","source":"shop","subject":"o-1", "extra":"kept","data":{"customer":{"email":"a<b@example.com"},"customer-ref":"c-1",
		"tags":["only"],"big":9007199254740993,"price":12.50,"none":null,
		"lines":[{"sku":"a","sizes":[1,2]},{"sku":"b","sizes":[3]},{"note":"no sku"}],"single":[{"sku":"a","tags":["x"]}],"empty":[]}}`
	tests := []struct {
		name    string
		payload map[string]any
		want    string
	}{
		{"no payload", nil, event},
		{"values keep their type", map[string]any{"id": "$.id", "email": "$.data.customer.email", "ref": "$.data.customer-ref", "big": "$.data.big", "price": "$.data.price", "tags": "$.data.tags"},
			`{"big":9007199254740993,"email":"a<b@example.com","id":"e1","price":12.50,"ref":"c-1","tags":["only"]}`},
		{"literals", map[string]any{"kind": "sale", "count": 5, "flag": true, "money": "$5"}, `{"count":5,"flag":true,"kind":"sale","money":"$5"}`},
		{"nothing there", map[string]any{"a": "$.data.nope", "b": "$.data.customer.email.more", "c": "$.data.empty.sku", "d": "$.data.none.x", "id": "$.id"}, `{"id":"e1"}`},
		{"null is a value", map[string]any{"none": "$.data.none"}, `{"none":null}`},
		{"through lists", map[string]any{"skus": "$.data.lines.sku", "sizes": "$.data.lines.sizes", "one": "$.data.single.sku", "tags": "$.data.single.tags"},
			`{"one":"a","sizes":[1,2,3],"skus":["a","b"],"tags":["x"]}`},
	}
	for _, tt := range tests {
		got, err := body(tt.payload, []byte(event))
		if err != nil || string(got) != tt.want {
			t.Errorf("%s: got %s, %v\nwant %s", tt.name, got, err, tt.want)
		}
	}
	if _, err := body(map[string]any{"id": "$.id"}, []byte("nonsense")); err == nil {
		t.Error("mapped something that isn't JSON")
	}
}

// fakeSender gives each answer in turn, then succeeds.
type fakeSender struct {
	answers []error
	sent    []string // the secret and message of each request
}

func (f *fakeSender) Send(_ context.Context, to busker.Endpoint, secret string, m busker.Message) error {
	f.sent = append(f.sent, strings.TrimSpace(fmt.Sprintln(to.Address, secret, m.ID, m.Group, string(m.Body))))
	if len(f.answers) == 0 {
		return nil
	}
	answer := f.answers[0]
	f.answers = f.answers[1:]
	return answer
}

// fakeStore gives a different value on each read.
type fakeStore struct{ reads int }

func (f *fakeStore) Secret(_ context.Context, name string) (string, error) {
	if name == "crash" {
		panic("oh no")
	}
	if name == "missing" {
		return "", errors.New("no such secret")
	}
	f.reads++
	return fmt.Sprintf("%s-v%d", name, f.reads), nil
}

var (
	testSender = &fakeSender{}
	testStore  = &fakeStore{}
)

func init() {
	busker.RegisterSender("test", testSender)
	busker.RegisterSecretStore("test", testStore)
}

func TestDeliver(t *testing.T) {
	down := errors.New("it's down")
	leaky := fmt.Errorf("%w: got key-v1", busker.ErrRefusedSecret)
	const event = `{"id":"e1","source":"shop","subject":"o-1"}`
	tests := []struct {
		name    string
		change  func(r *busker.Route)
		event   string
		answers []error
		sent    []string
		waits   []time.Duration
		err     string
	}{
		{"crashes", func(r *busker.Route) { r.Destination.Endpoint.Secret = "test:crash" }, event, nil, nil, nil, "busker crashed: oh no"},
		{"first time", nil, event, nil, []string{"there  shop/e1  " + event}, nil, ""},
		{"ordered", func(r *busker.Route) { r.Ordered = true }, event, nil, []string{"there  shop/e1 shop/o-1 " + event}, nil, ""},
		{"third time", nil, event, []error{down, down}, []string{"there  shop/e1  " + event, "there  shop/e1  " + event, "there  shop/e1  " + event}, []time.Duration{time.Second, 2 * time.Second}, ""},
		{"gives up", func(r *busker.Route) { r.Attempts = 2 }, event, []error{down, down, down}, []string{"there  shop/e1  " + event, "there  shop/e1  " + event}, []time.Duration{time.Second}, "it's down"},
		{"not an event", nil, `{"id":5}`, nil, nil, nil, "it isn't a CloudEvents event in JSON: json: cannot unmarshal number into Go struct field .ID of type string"},
		{"a secret it just read", func(r *busker.Route) { r.Destination.Endpoint.Secret, r.Attempts = "test:key", 1 }, event, []error{leaky, leaky},
			[]string{"there key-v1 shop/e1  " + event}, nil, "the destination refused the secret: got (secret)"},
		{"no such secret", func(r *busker.Route) { r.Destination.Endpoint.Secret, r.Attempts = "test:missing", 1 }, event, nil, nil, nil, "read secret test:missing: no such secret"},
		{"no such store", func(r *busker.Route) { r.Destination.Endpoint.Secret, r.Attempts = "other:key", 1 }, event, nil, nil, nil, `secret store "other" isn't built into this busker`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			*testSender, *testStore = fakeSender{answers: tt.answers}, fakeStore{}
			r := busker.Route{Name: "r", Attempts: 5, Destination: busker.Destination{Endpoint: busker.Endpoint{Port: "test", Address: "there"}}}
			if tt.change != nil {
				tt.change(&r)
			}
			d, err := New([]busker.Route{r})
			if err != nil {
				t.Fatal(err)
			}
			var waits []time.Duration
			d.wait = func(_ context.Context, w time.Duration) error { waits = append(waits, w); return nil }
			err = d.Deliver(context.Background(), "r", []byte(tt.event))
			if (err == nil) != (tt.err == "") || err != nil && err.Error() != tt.err {
				t.Errorf("got error %v, want %q", err, tt.err)
			}
			if gaveUp := new(busker.DeliveryError); err != nil && (!errors.As(err, &gaveUp) || gaveUp.Attempts < len(tt.sent)) {
				t.Errorf("got %#v after %d attempts", err, len(tt.sent))
			}
			if !reflect.DeepEqual(testSender.sent, tt.sent) {
				t.Errorf("sent %q, want %q", testSender.sent, tt.sent)
			}
			if !reflect.DeepEqual(waits, tt.waits) {
				t.Errorf("waited %v, want %v", waits, tt.waits)
			}
		})
	}
}

// A changed secret shouldn't cost an event one of its attempts.
func TestSecretIsReadAgainOnceItsRefused(t *testing.T) {
	*testSender, *testStore = fakeSender{}, fakeStore{}
	r := busker.Route{Name: "r", Attempts: 1, Destination: busker.Destination{Endpoint: busker.Endpoint{Port: "test", Secret: "test:key"}}}
	d, err := New([]busker.Route{r})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if i == 2 {
			testSender.answers = []error{busker.ErrRefusedSecret}
		}
		if err := d.Deliver(context.Background(), "r", []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	var used []string
	for _, s := range testSender.sent {
		used = append(used, strings.Fields(s)[0])
	}
	if want := []string{"key-v1", "key-v1", "key-v1", "key-v2"}; !reflect.DeepEqual(used, want) {
		t.Errorf("used %v, want %v", used, want)
	}
}

func TestDeliverStopsWhenTimeIsUp(t *testing.T) {
	*testSender = fakeSender{answers: []error{errors.New("it's down")}}
	d, err := New([]busker.Route{{Name: "r", Attempts: 5, Destination: busker.Destination{Endpoint: busker.Endpoint{Port: "test"}}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Deliver(ctx, "r", []byte(`{}`)); !errors.Is(err, context.Canceled) || errors.As(err, new(*busker.DeliveryError)) || len(testSender.sent) != 1 {
		t.Errorf("got %v after %d attempts", err, len(testSender.sent))
	}
}

func TestNewNeedsASender(t *testing.T) {
	_, err := New([]busker.Route{{Name: "r", Destination: busker.Destination{Endpoint: busker.Endpoint{Port: "fax"}}}})
	if err == nil || err.Error() != `subscription "r": this busker can't send to port "fax"` {
		t.Errorf("got %v", err)
	}
}
