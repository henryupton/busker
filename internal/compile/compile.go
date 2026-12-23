// Package compile resolves a broker directory into a busker.Broker. It checks every
// reference, including on disabled items, so turning one on can't reveal an old mistake.
package compile

import (
	"fmt"
	"slices"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/config"
)

// Compile returns every problem it finds. The broker is only usable if there are none.
func Compile(d config.Dir) (busker.Broker, []error) {
	var errs []error
	report := func(path string, problems []error) {
		for _, p := range problems {
			errs = append(errs, fmt.Errorf("%s: %w", path, p))
		}
	}

	limits, problems := busLimits(d.Bus.Item)
	report(d.Bus.Path, problems)
	b := busker.Broker{Bus: busker.Bus{
		Name: d.Bus.Item.Name, Driver: d.Bus.Item.Driver, RetentionDays: d.Bus.Item.RetentionDays, Labels: d.Bus.Item.Labels, With: d.Bus.Item.With,
	}}
	for _, f := range d.Sources {
		s, problems := source(f.Item, limits)
		report(f.Path, problems)
		b.Sources = append(b.Sources, s)
	}
	for _, f := range d.Destinations {
		dst, problems := destination(f.Item, limits)
		report(f.Path, problems)
		b.Destinations = append(b.Destinations, dst)
	}
	for _, f := range d.Subscriptions {
		r, problems := route(f.Item, b, limits)
		report(f.Path, problems)
		b.Routes = append(b.Routes, r)
	}
	if len(errs) > 0 {
		return b, errs
	}

	if module, _ := busker.LookupBus(b.Bus.Driver); module != nil {
		if c, ok := module.(busker.Checker); ok {
			return b, c.Check(b)
		}
	}
	return b, nil
}

// limits is what the bus supports. With no known bus there's nothing to check against,
// so every method reports support and the unknown driver is the only error.
type limits struct {
	driver string
	desc   *busker.Description
}

func (l limits) principal(kind string) bool {
	return l.desc == nil || slices.Contains(l.desc.Principals, kind)
}
func (l limits) port(port string) bool { return l.desc == nil || slices.Contains(l.desc.Ports, port) }
func (l limits) can(capability string) bool {
	return l.desc == nil || slices.Contains(l.desc.Capabilities, capability)
}

func busLimits(b config.Bus) (limits, []error) {
	module, ok := busker.LookupBus(b.Driver)
	if !ok {
		drivers, _, _ := busker.Drivers()
		return limits{}, []error{unknownDriver(b.Driver, drivers)}
	}
	desc := module.Describe()
	return limits{b.Driver, &desc}, settings(desc, b.With)
}

func source(s config.Source, l limits) (busker.Source, []error) {
	out := busker.Source{Name: s.Name, Driver: s.Driver, Enabled: s.Enabled, Labels: s.Labels, With: s.With}
	for _, e := range s.Events {
		out.Events = append(out.Events, e.Type)
	}
	module, ok := busker.LookupSource(s.Driver)
	if !ok {
		_, drivers, _ := busker.Drivers()
		return out, []error{unknownDriver(s.Driver, drivers)}
	}
	if errs := settings(module.Describe(), s.With); errs != nil {
		return out, errs
	}
	var err error
	if out.Principal, err = module.Principal(out); err != nil {
		return out, []error{err}
	}
	if !l.principal(out.Principal.Kind) {
		return out, []error{fmt.Errorf("driver %q gives a %q identity, which bus driver %q doesn't accept", s.Driver, out.Principal.Kind, l.driver)}
	}
	return out, nil
}

func destination(d config.Destination, l limits) (busker.Destination, []error) {
	out := busker.Destination{Name: d.Name, Driver: d.Driver, Enabled: d.Enabled, Labels: d.Labels, With: d.With}
	module, ok := busker.LookupDestination(d.Driver)
	if !ok {
		_, _, drivers := busker.Drivers()
		return out, []error{unknownDriver(d.Driver, drivers)}
	}
	if errs := settings(module.Describe(), d.With); errs != nil {
		return out, errs
	}
	var err error
	if out.Endpoint, err = module.Endpoint(out); err != nil {
		return out, []error{err}
	}
	var errs []error
	if !l.port(out.Endpoint.Port) {
		errs = append(errs, fmt.Errorf("bus driver %q can't deliver to port %q", l.driver, out.Endpoint.Port))
	}
	if out.Endpoint.MaxPerSecond > 0 && !l.can("rate-limit") {
		errs = append(errs, fmt.Errorf("bus driver %q can't limit delivery rate", l.driver))
	}
	return out, errs
}

func route(s config.Subscription, b busker.Broker, l limits) (busker.Route, []error) {
	var errs []error
	out := busker.Route{Name: s.Name, Ordered: s.Ordered, Attempts: s.Attempts, Payload: s.Payload, Labels: s.Labels}

	i := slices.IndexFunc(b.Destinations, func(d busker.Destination) bool { return d.Name == s.Destination })
	if i < 0 {
		errs = append(errs, fmt.Errorf("destination %q has no file in destinations/", s.Destination))
	} else {
		out.Destination = b.Destinations[i]
	}

	var from []busker.Source
	for _, src := range b.Sources {
		if s.Source == "*" || s.Source == src.Name {
			from = append(from, src)
			if src.Enabled {
				out.Sources = append(out.Sources, src.Name)
			}
		}
	}
	if s.Source != "*" && len(from) == 0 {
		errs = append(errs, fmt.Errorf("source %q has no file in sources/", s.Source))
	} else if !slices.Equal(s.Events, []string{"*"}) {
		out.Types = slices.Sorted(slices.Values(s.Events))
		for _, e := range s.Events {
			if slices.ContainsFunc(from, func(src busker.Source) bool { return slices.Contains(src.Events, e) }) {
				continue
			}
			if s.Source == "*" {
				errs = append(errs, fmt.Errorf("no source declares event %q", e))
			} else {
				errs = append(errs, fmt.Errorf("source %q doesn't declare event %q", s.Source, e))
			}
		}
	}

	if s.Ordered && !l.can("ordering") {
		errs = append(errs, fmt.Errorf("bus driver %q can't deliver in order", l.driver))
	}
	out.Enabled = s.Enabled && out.Destination.Enabled && len(out.Sources) > 0
	return out, errs
}

func settings(desc busker.Description, with []byte) []error {
	if err := desc.Check(with); err != nil {
		return []error{fmt.Errorf("with: %w", err)}
	}
	return nil
}

func unknownDriver(driver string, have []string) error {
	list := strings.Join(have, ", ")
	if list == "" {
		list = "none"
	}
	return fmt.Errorf("driver %q isn't built into this busker. It has: %s", driver, list)
}
