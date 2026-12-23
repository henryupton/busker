package busker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

var (
	buses        = registry[BusModule]{kind: "bus", modules: map[string]BusModule{}}
	sources      = registry[SourceModule]{kind: "source", modules: map[string]SourceModule{}}
	destinations = registry[DestinationModule]{kind: "destination", modules: map[string]DestinationModule{}}
)

// RegisterBus makes a bus module available as driver. Call it from init.
func RegisterBus(driver string, m BusModule) { buses.add(driver, m) }

// RegisterSource makes a source module available as driver. Call it from init.
func RegisterSource(driver string, m SourceModule) { sources.add(driver, m) }

// RegisterDestination makes a destination module available as driver. Call it from init.
func RegisterDestination(driver string, m DestinationModule) { destinations.add(driver, m) }

func LookupBus(driver string) (BusModule, bool)       { return buses.get(driver) }
func LookupSource(driver string) (SourceModule, bool) { return sources.get(driver) }
func LookupDestination(driver string) (DestinationModule, bool) {
	return destinations.get(driver)
}

// Drivers lists the registered drivers of each kind in alphabetical order.
func Drivers() (busDrivers, sourceDrivers, destinationDrivers []string) {
	return buses.drivers(), sources.drivers(), destinations.drivers()
}

type registry[T any] struct {
	kind    string
	modules map[string]T
}

func (r registry[T]) add(driver string, m T) {
	if _, ok := r.modules[driver]; ok {
		panic(fmt.Sprintf("busker: %s driver %q registered twice", r.kind, driver))
	}
	r.modules[driver] = m
}

func (r registry[T]) get(driver string) (T, bool) {
	m, ok := r.modules[driver]
	return m, ok
}

func (r registry[T]) drivers() []string { return slices.Sorted(maps.Keys(r.modules)) }

// DecodeWith reads a with: block into T. Unknown keys are errors. If T has a
// Validate() error method, it runs on the result.
func DecodeWith[T any](with json.RawMessage) (T, error) {
	var out T
	if len(with) > 0 {
		dec := json.NewDecoder(bytes.NewReader(with))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&out); err != nil {
			return out, errors.New(strings.TrimPrefix(err.Error(), "json: "))
		}
	}
	if v, ok := any(out).(interface{ Validate() error }); ok {
		return out, v.Validate()
	}
	return out, nil
}
