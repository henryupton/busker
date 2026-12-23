// Package topology draws a broker as a web page: its sources, its destinations and the
// subscriptions between them.
package topology

import (
	_ "embed"
	"encoding/json"
	"slices"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/config"
)

var (
	//go:embed template.html
	template string
	//go:embed d3.v7.min.js
	d3 string
)

// Page is what the template draws.
type Page struct {
	Bus     Bus      `json:"bus"`
	Drivers []string `json:"drivers"` // in use, in alphabetical order, which decides their colours
	Nodes   []Node   `json:"nodes"`
	Edges   []Edge   `json:"edges"`
}

type Bus struct {
	Name          string            `json:"name"`
	Description   string            `json:"description,omitempty"`
	Driver        string            `json:"driver"`
	RetentionDays int               `json:"retention_days"`
	Labels        map[string]string `json:"labels,omitempty"`
}

type Node struct {
	ID          string            `json:"id"`
	Kind        string            `json:"kind"` // source or destination
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Driver      string            `json:"driver"`
	Enabled     bool              `json:"enabled"`
	Address     string            `json:"address"` // who a source publishes as, or where a destination is
	Events      []Event           `json:"events,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
}

type Event struct {
	Type        string `json:"type"`
	Description string `json:"description,omitempty"`
}

// Edge is a subscription to one source. A subscription to every source has several.
type Edge struct {
	Subscription string            `json:"subscription"`
	Description  string            `json:"description,omitempty"`
	Source       string            `json:"source"`
	Destination  string            `json:"destination"`
	Events       []string          `json:"events"`
	EveryEvent   bool              `json:"every_event"` // includes types the source adds later
	Live         bool              `json:"live"`
	Ordered      bool              `json:"ordered"`
	Attempts     int               `json:"attempts"`
	Labels       map[string]string `json:"labels,omitempty"`
}

// Build takes the directory for its descriptions and the broker for its addresses.
func Build(d config.Dir, b busker.Broker) Page {
	bus := d.Bus.Item
	p := Page{Bus: Bus{bus.Name, bus.Description, bus.Driver, bus.RetentionDays, bus.Labels}}
	for i, f := range d.Sources {
		s := f.Item
		n := Node{ID: "source/" + s.Name, Kind: "source", Name: s.Name, Description: s.Description, Driver: s.Driver,
			Enabled: s.Enabled, Address: b.Sources[i].Principal.ID, Labels: s.Labels}
		for _, e := range s.Events {
			n.Events = append(n.Events, Event{e.Type, e.Description})
		}
		p.Nodes = append(p.Nodes, n)
	}
	for i, f := range d.Destinations {
		dst := f.Item
		address, _, _ := strings.Cut(b.Destinations[i].Endpoint.Address, "?") // a query can hold a token
		p.Nodes = append(p.Nodes, Node{ID: "destination/" + dst.Name, Kind: "destination", Name: dst.Name, Description: dst.Description,
			Driver: dst.Driver, Enabled: dst.Enabled, Address: address, Labels: dst.Labels})
	}
	for i, f := range d.Subscriptions {
		p.Edges = append(p.Edges, edges(f.Item, d.Sources, b.Routes[i].Destination)...)
	}
	for _, n := range p.Nodes {
		p.Drivers = append(p.Drivers, n.Driver)
	}
	slices.Sort(p.Drivers)
	p.Drivers = slices.Compact(p.Drivers)
	return p
}

// edges leaves out a source that has none of the types the subscription names.
func edges(s config.Subscription, sources []config.File[config.Source], to busker.Destination) []Edge {
	every := slices.Equal(s.Events, []string{"*"})
	var out []Edge
	for _, f := range sources {
		from := f.Item
		if s.Source != "*" && s.Source != from.Name {
			continue
		}
		var types []string
		for _, e := range from.Events {
			if every || slices.Contains(s.Events, e.Type) {
				types = append(types, e.Type)
			}
		}
		if len(types) == 0 {
			continue
		}
		out = append(out, Edge{
			Subscription: s.Name, Description: s.Description, Source: "source/" + from.Name, Destination: "destination/" + to.Name,
			Events: types, EveryEvent: every, Live: s.Enabled && from.Enabled && to.Enabled,
			Ordered: s.Ordered, Attempts: s.Attempts, Labels: s.Labels,
		})
	}
	return out
}

// Render returns one HTML file that loads nothing else. JSON encoding escapes angle
// brackets, so text in the broker can't end the script it's placed in.
func Render(p Page) (string, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return strings.NewReplacer("/*__D3__*/", d3, "/*__DATA__*/", string(data)).Replace(template), nil
}
