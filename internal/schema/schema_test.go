package schema

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/fake"
)

var update = flag.Bool("update", false, "rewrite the saved expected output")

// plain is a source with no settings.
type plain struct{}

func (plain) Describe() busker.Description { return busker.Description{} }
func (plain) Principal(s busker.Source) (busker.Principal, error) {
	return busker.Principal{Kind: "fake", ID: s.Name}, nil
}

func init() {
	busker.RegisterBus("fake", fake.Bus{})
	busker.RegisterSource("fake", fake.Source{Kind: "fake"})
	busker.RegisterSource("plain", plain{})
	busker.RegisterDestination("fake", fake.Destination{Port: "http"})
}

func TestFor(t *testing.T) {
	for _, kind := range Kinds {
		s, err := For(kind)
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.MarshalIndent(s, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, '\n')
		golden := "testdata/" + kind + ".json"
		if *update {
			if err := os.WriteFile(golden, got, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(golden)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("the schema differs from %s; rerun with -update and read the diff", golden)
		}
	}
	if _, err := For("topic"); err == nil {
		t.Error("got a schema for a kind that doesn't exist")
	}
}
