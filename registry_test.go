package busker

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type withRegion struct {
	Region string `json:"region"`
}

type withRule struct {
	Region string `json:"region"`
}

func (w withRule) Validate() error {
	if w.Region == "" {
		return errors.New("region is required")
	}
	return nil
}

func TestDecodeWith(t *testing.T) {
	got, err := DecodeWith[withRegion](json.RawMessage(`{"region":"ap-southeast-2"}`))
	if err != nil || got.Region != "ap-southeast-2" {
		t.Errorf("got %+v, %v", got, err)
	}
	if got, err := DecodeWith[withRegion](nil); err != nil || got.Region != "" {
		t.Errorf("an empty with: should give the zero value, got %+v, %v", got, err)
	}
	if _, err := DecodeWith[withRegion](json.RawMessage(`{"regoin":"x"}`)); err == nil || err.Error() != `unknown field "regoin"` {
		t.Errorf("got %v", err)
	}
	if _, err := DecodeWith[withRule](nil); err == nil || err.Error() != "region is required" {
		t.Errorf("Validate should run, got %v", err)
	}
	if _, err := DecodeWith[withRegion](json.RawMessage(`{"region":5}`)); err == nil || !strings.Contains(err.Error(), "region") {
		t.Errorf("a type error should name the field, got %v", err)
	}
}

type fakeSource struct{}

func (fakeSource) Describe() Description               { return Description{} }
func (fakeSource) Principal(Source) (Principal, error) { return Principal{Kind: "fake"}, nil }

func TestRegister(t *testing.T) {
	RegisterSource("fake", fakeSource{})
	if _, ok := LookupSource("fake"); !ok {
		t.Error("a registered driver should be found")
	}
	if _, ok := LookupSource("other"); ok {
		t.Error("an unregistered driver shouldn't be found")
	}
	if _, sources, _ := Drivers(); len(sources) != 1 || sources[0] != "fake" {
		t.Errorf("got %v", sources)
	}
	defer func() {
		if r := recover(); r != `busker: source driver "fake" registered twice` {
			t.Errorf("got %v", r)
		}
	}()
	RegisterSource("fake", fakeSource{})
}
