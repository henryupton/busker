package awslambda

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/henryupton/busker"
)

func TestDeadLetterFitsInSQS(t *testing.T) {
	e := Event{Body: []byte(`"` + strings.Repeat("x", maxMessage-10) + `"`), Place: map[string]any{"stream": "billing", "sequence_number": "42"}}
	body, err := deadLetterFor("crm", e, &busker.DeliveryError{Attempts: 5, Err: errors.New(strings.Repeat("é", 5000))})
	if err != nil || len(body) > maxMessage || !strings.Contains(body, `"sequence_number":"42"`) || !strings.Contains(body, "only on the bus") {
		t.Errorf("got %d bytes, %v: %.200s", len(body), err, body)
	}
}

func TestDeadLetterKeepsTheEventExactly(t *testing.T) {
	const event = `{"id":"e1","data":{"n":12345678901234567890}}`
	body, err := deadLetterFor("crm", Event{Body: []byte(event), Place: map[string]any{"offset": int64(7)}}, &busker.DeliveryError{Attempts: 5, Err: errors.New("it's down")})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		DeadLetter
		Offset int64
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err)
	}
	if string(got.Event) != event || got.Offset != 7 || got.Attempts != 5 || got.Subscription != "crm" || got.Reason != "it's down" || got.Time.IsZero() {
		t.Errorf("got %s", body)
	}
}
