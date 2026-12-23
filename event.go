package busker

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event is a CloudEvents 1.0 event.
type Event struct {
	SpecVersion     string          `json:"specversion"`
	ID              string          `json:"id"` // unique per source, so consumers can spot duplicates
	Source          string          `json:"source"`
	Type            string          `json:"type"`
	Subject         string          `json:"subject"` // what the event is about, and its ordering key
	Time            time.Time       `json:"time"`
	DataContentType string          `json:"datacontenttype,omitempty"`
	Data            json.RawMessage `json:"data"`
}

// NewEvent makes an event that happened now, with a random ID. Set ID and Time yourself if
// the event already has them, so that publishing it twice gives a duplicate and not a new event.
func NewEvent(source, eventType, subject string, data any) (Event, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return Event{}, fmt.Errorf("event: %w", err)
	}
	e := Event{
		SpecVersion: "1.0", ID: rand.Text(), Source: source, Type: eventType, Subject: subject,
		Time: time.Now().UTC(), DataContentType: "application/json", Data: raw,
	}
	return e, e.Validate()
}

// Validate reports the first attribute that's missing or wrong.
func (e Event) Validate() error {
	if e.SpecVersion != "1.0" {
		return errors.New("event: specversion must be 1.0")
	}
	for _, field := range []struct{ name, value string }{{"id", e.ID}, {"source", e.Source}, {"type", e.Type}, {"subject", e.Subject}} {
		if field.value == "" {
			return fmt.Errorf("event: %s is required", field.name)
		}
	}
	switch {
	case e.Time.IsZero():
		return errors.New("event: time is required")
	case len(e.Data) == 0:
		return errors.New("event: data is required")
	case !json.Valid(e.Data):
		return errors.New("event: data isn't valid JSON")
	}
	return nil
}
