// Package config reads a broker directory. It checks each file on its own;
// references between files are the compile package's job.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/goccy/go-yaml"
)

// File is one item and the file it came from, relative to the broker directory.
type File[T any] struct {
	Path string
	Item T
}

// Dir is a whole broker directory. Items are in filename order.
type Dir struct {
	Bus           File[Bus]
	Sources       []File[Source]
	Destinations  []File[Destination]
	Subscriptions []File[Subscription]
}

type Bus struct {
	Name          string
	Description   string
	Driver        string
	RetentionDays int
	Labels        map[string]string
	With          json.RawMessage
}

type Source struct {
	Name        string
	Description string
	Driver      string
	Enabled     bool
	Events      []EventType
	Labels      map[string]string
	With        json.RawMessage
}

type EventType struct {
	Type        string `yaml:"type"`
	Description string `yaml:"description"`
}

type Destination struct {
	Name        string
	Description string
	Driver      string
	Enabled     bool
	Labels      map[string]string
	With        json.RawMessage
}

type Subscription struct {
	Name        string
	Description string
	Source      string
	Events      []string // ["*"] for every type
	Destination string
	Enabled     bool
	Ordered     bool
	Attempts    int
	Payload     map[string]any
	Labels      map[string]string
}

const (
	defaultRetention = "7d"
	defaultAttempts  = 5
	maxBusName       = 20
)

var (
	namePattern      = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	retentionPattern = regexp.MustCompile(`^([1-9][0-9]{0,4})d$`)
	pathPattern      = regexp.MustCompile(`^\$(\.[A-Za-z0-9_-]+)+$`)
)

// Common holds the fields every kind can have. Decoding fails on a key the kind doesn't use,
// because each kind's document struct lists only its own.
type Common struct {
	Name        string            `yaml:"name"`
	Description string            `yaml:"description"`
	Labels      map[string]string `yaml:"labels"`
}

type busDoc struct {
	Bus struct {
		Common    `yaml:",inline"`
		Driver    string         `yaml:"driver"`
		Retention string         `yaml:"retention"`
		With      map[string]any `yaml:"with"`
	} `yaml:"bus"`
}

type sourceDoc struct {
	Source struct {
		Common  `yaml:",inline"`
		Driver  string         `yaml:"driver"`
		Enabled *bool          `yaml:"enabled"`
		Events  []EventType    `yaml:"events"`
		With    map[string]any `yaml:"with"`
	} `yaml:"source"`
}

type destinationDoc struct {
	Destination struct {
		Common  `yaml:",inline"`
		Driver  string         `yaml:"driver"`
		Enabled *bool          `yaml:"enabled"`
		With    map[string]any `yaml:"with"`
	} `yaml:"destination"`
}

type subscriptionDoc struct {
	Subscription struct {
		Common      `yaml:",inline"`
		Source      string         `yaml:"source"`
		Events      any            `yaml:"events"`
		Destination string         `yaml:"destination"`
		Enabled     *bool          `yaml:"enabled"`
		Ordered     bool           `yaml:"ordered"`
		Attempts    *float64       `yaml:"attempts"` // as an int, 2.5 would silently become 2
		Payload     map[string]any `yaml:"payload"`
	} `yaml:"subscription"`
}

// Load reads every file and returns every problem it finds, not only the first.
func Load(dir string) (Dir, []error) {
	if info, err := os.Stat(dir); err != nil {
		return Dir{}, []error{err}
	} else if !info.IsDir() {
		return Dir{}, []error{fmt.Errorf("%s isn't a directory", dir)}
	}

	var out Dir
	buses, errs := load(dir, ".", "bus", parseBus)
	if len(buses) > 0 {
		out.Bus = buses[0]
	} else if len(errs) == 0 {
		errs = append(errs, errors.New("bus.yml: missing"))
	}

	var more []error
	out.Sources, more = load(dir, "sources", "*", parseSource)
	errs = append(errs, more...)
	out.Destinations, more = load(dir, "destinations", "*", parseDestination)
	errs = append(errs, more...)
	out.Subscriptions, more = load(dir, "subscriptions", "*", parseSubscription)
	return out, append(errs, more...)
}

// problems collects what's wrong with one file.
type problems []string

func (p *problems) add(format string, args ...any) { *p = append(*p, fmt.Sprintf(format, args...)) }

func (p *problems) require(field, value string) {
	if value == "" {
		p.add("%s is required", field)
	}
}

func load[T any](dir, sub, stem string, parse func(body []byte, stem string) (T, problems)) ([]File[T], []error) {
	var files []File[T]
	var errs []error
	seen := map[string]string{}
	for _, full := range find(filepath.Join(dir, sub), stem) {
		rel := path.Join(sub, filepath.Base(full))
		name := strings.TrimSuffix(filepath.Base(full), filepath.Ext(full))
		if first, ok := seen[name]; ok {
			errs = append(errs, fmt.Errorf("%s: %q is also defined in %s", rel, name, first))
			continue
		}
		seen[name] = rel
		body, err := os.ReadFile(full)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		parsed, found := parse(body, name)
		for _, p := range found {
			errs = append(errs, fmt.Errorf("%s: %s", rel, p))
		}
		if len(found) == 0 {
			files = append(files, File[T]{Path: rel, Item: parsed})
		}
	}
	return files, errs
}

func find(dir, stem string) []string {
	var out []string
	for _, ext := range []string{".yml", ".yaml"} {
		matches, _ := filepath.Glob(filepath.Join(dir, stem+ext)) // only fails on a bad pattern
		out = append(out, matches...)
	}
	slices.Sort(out)
	return out
}

func decode(body []byte, into any) problems {
	if len(bytes.TrimSpace(body)) == 0 {
		return problems{"the file is empty"}
	}
	if err := yaml.UnmarshalWithOptions(body, into, yaml.Strict()); err != nil {
		return problems{yaml.FormatError(err, false, false)}
	}
	return nil
}

func (p *problems) name(name, stem string) {
	switch {
	case name == "":
		p.add("name is required")
	case !namePattern.MatchString(name):
		p.add("name %q can only use lowercase letters, digits and single hyphens", name)
	case stem != "" && name != stem:
		p.add("name %q doesn't match the filename", name)
	}
}

// labels keeps busker's own tag names free, because they mark what a deployment owns.
func (p *problems) labels(labels map[string]string) {
	for _, key := range slices.Sorted(maps.Keys(labels)) {
		if strings.HasPrefix(key, "busker:") || strings.HasPrefix(key, "busker-") {
			p.add("label %q is reserved for busker", key)
		}
	}
}

func (p *problems) with(with map[string]any) json.RawMessage {
	if len(with) == 0 {
		return nil
	}
	raw, err := json.Marshal(with)
	if err != nil {
		p.add("with: %v", err)
	}
	return raw
}

func on(enabled *bool) bool { return enabled == nil || *enabled }

func parseBus(body []byte, _ string) (Bus, problems) {
	var doc busDoc
	if p := decode(body, &doc); p != nil {
		return Bus{}, p
	}
	d := doc.Bus
	var p problems
	p.name(d.Name, "")
	p.labels(d.Labels)
	if len(d.Name) > maxBusName {
		p.add("name can be at most %d characters", maxBusName)
	}
	p.require("driver", d.Driver)
	if d.Retention == "" {
		d.Retention = defaultRetention
	}
	days := 0
	if m := retentionPattern.FindStringSubmatch(d.Retention); m != nil {
		days, _ = strconv.Atoi(m[1])
	} else {
		p.add("retention must be whole days, such as 7d")
	}
	return Bus{Name: d.Name, Description: d.Description, Driver: d.Driver, RetentionDays: days, Labels: d.Labels, With: p.with(d.With)}, p
}

func parseSource(body []byte, stem string) (Source, problems) {
	var doc sourceDoc
	if p := decode(body, &doc); p != nil {
		return Source{}, p
	}
	d := doc.Source
	var p problems
	p.name(d.Name, stem)
	p.labels(d.Labels)
	p.require("driver", d.Driver)
	if len(d.Events) == 0 {
		p.add("events is required")
	}
	seen := map[string]bool{}
	for _, e := range d.Events {
		switch {
		case e.Type == "":
			p.add("each event needs a type")
		case e.Type == "*":
			p.add(`event "*" isn't allowed here, so list each type`)
		case seen[e.Type]:
			p.add("event %q is listed twice", e.Type)
		}
		seen[e.Type] = true
	}
	return Source{
		Name: d.Name, Description: d.Description, Driver: d.Driver, Enabled: on(d.Enabled),
		Events: d.Events, Labels: d.Labels, With: p.with(d.With),
	}, p
}

func parseDestination(body []byte, stem string) (Destination, problems) {
	var doc destinationDoc
	if p := decode(body, &doc); p != nil {
		return Destination{}, p
	}
	d := doc.Destination
	var p problems
	p.name(d.Name, stem)
	p.labels(d.Labels)
	p.require("driver", d.Driver)
	return Destination{
		Name: d.Name, Description: d.Description, Driver: d.Driver, Enabled: on(d.Enabled),
		Labels: d.Labels, With: p.with(d.With),
	}, p
}

func parseSubscription(body []byte, stem string) (Subscription, problems) {
	var doc subscriptionDoc
	if p := decode(body, &doc); p != nil {
		return Subscription{}, p
	}
	d := doc.Subscription
	var p problems
	p.name(d.Name, stem)
	p.labels(d.Labels)
	p.require("source", d.Source)
	p.require("destination", d.Destination)
	attempts := float64(defaultAttempts)
	if d.Attempts != nil {
		attempts = *d.Attempts
	}
	if attempts < 1 || attempts > 100 || attempts != math.Trunc(attempts) {
		p.add("attempts must be a whole number between 1 and 100")
	}
	p.payload(d.Payload)
	return Subscription{
		Name: d.Name, Description: d.Description, Source: d.Source, Events: p.events(d.Events), Destination: d.Destination,
		Enabled: on(d.Enabled), Ordered: d.Ordered, Attempts: int(attempts), Payload: d.Payload, Labels: d.Labels,
	}, p
}

func (p *problems) events(v any) []string {
	switch v := v.(type) {
	case nil:
		p.add("events is required")
	case string:
		if v == "*" {
			return []string{"*"}
		}
		p.add(`events must be a list, or "*"`)
	case []any:
		var out []string
		for _, e := range v {
			s, ok := e.(string)
			if !ok || s == "" || s == "*" {
				p.add(`events must be a list of event types, or "*" on its own`)
				return nil
			}
			if slices.Contains(out, s) {
				p.add("event %q is listed twice", s)
			}
			out = append(out, s)
		}
		if len(out) == 0 {
			p.add("events is required")
		}
		return out
	default:
		p.add(`events must be a list, or "*"`)
	}
	return nil
}

func (p *problems) payload(payload map[string]any) {
	for _, field := range slices.Sorted(maps.Keys(payload)) {
		switch v := payload[field].(type) {
		case string:
			if strings.HasPrefix(v, "$.") && !pathPattern.MatchString(v) {
				p.add("payload %q: %q isn't a dot path", field, v)
			}
		case bool, int, int64, uint64, float64:
		default:
			p.add("payload %q must be text, a number, true or false", field)
		}
	}
}
