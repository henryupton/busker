package busker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
)

var (
	buses        = registry[BusModule]{kind: "bus", modules: map[string]BusModule{}}
	sources      = registry[SourceModule]{kind: "source", modules: map[string]SourceModule{}}
	destinations = registry[DestinationModule]{kind: "destination", modules: map[string]DestinationModule{}}
	senders      = registry[Sender]{kind: "sender", modules: map[string]Sender{}}
	secretStores = registry[SecretStore]{kind: "secret store", modules: map[string]SecretStore{}}
)

// RegisterBus makes a bus module available as driver. Call it from init.
func RegisterBus(driver string, m BusModule) { buses.add(driver, m) }

// RegisterSource makes a source module available as driver. Call it from init.
func RegisterSource(driver string, m SourceModule) { sources.add(driver, m) }

// RegisterDestination makes a destination module available as driver. Call it from init.
func RegisterDestination(driver string, m DestinationModule) { destinations.add(driver, m) }

// RegisterSender lets every bus that's a Consumer deliver to port. Call it from init.
func RegisterSender(port string, s Sender) { senders.add(port, s) }

// RegisterSecretStore makes references starting with name and a colon work on every bus
// that's a Consumer. Call it from init.
func RegisterSecretStore(name string, s SecretStore) { secretStores.add(name, s) }

func LookupBus(driver string) (BusModule, bool)       { return buses.get(driver) }
func LookupSource(driver string) (SourceModule, bool) { return sources.get(driver) }
func LookupDestination(driver string) (DestinationModule, bool) {
	return destinations.get(driver)
}

func LookupSender(port string) (Sender, bool)           { return senders.get(port) }
func LookupSecretStore(name string) (SecretStore, bool) { return secretStores.get(name) }

// SenderPorts lists the ports that have a Sender, in alphabetical order.
func SenderPorts() []string { return senders.drivers() }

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
		panic(fmt.Sprintf("busker: %s %q registered twice", r.kind, driver))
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
	err := decodeWith(with, &out)
	return out, err
}

// Check reports the first problem with a with: block, using the rules of DecodeWith.
func (d Description) Check(with json.RawMessage) error {
	if d.Config == nil {
		if len(with) > 0 {
			return errors.New("this driver has no settings")
		}
		return nil
	}
	return decodeWith(with, reflect.New(reflect.TypeOf(d.Config)).Interface())
}

func decodeWith(with json.RawMessage, into any) error {
	if len(with) > 0 {
		dec := json.NewDecoder(bytes.NewReader(with))
		dec.DisallowUnknownFields()
		var wrongType *json.UnmarshalTypeError
		if err := dec.Decode(into); errors.As(err, &wrongType) {
			return fmt.Errorf("%q can't be a %s", wrongType.Field, wrongType.Value)
		} else if err != nil {
			return errors.New(strings.TrimPrefix(err.Error(), "json: "))
		}
	}
	if v, ok := into.(interface{ Validate() error }); ok {
		return v.Validate()
	}
	return nil
}
