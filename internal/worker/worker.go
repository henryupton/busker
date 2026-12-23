// Package worker is what a bus module needs to run busker worker: a Linux build of busker,
// and the file that tells it what to deliver.
package worker

import (
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/henryupton/busker"
)

// Settings is the part of a broker that a worker needs. It leaves out the rest, so that
// changing a label doesn't mean deploying the worker again.
func Settings(b busker.Broker) busker.Broker {
	out := busker.Broker{Bus: busker.Bus{Name: b.Bus.Name, Driver: b.Bus.Driver, With: b.Bus.With}}
	for _, r := range b.Routes {
		if r.Enabled {
			out.Routes = append(out.Routes, busker.Route{
				Name: r.Name, Enabled: true, Sources: r.Sources, Ordered: r.Ordered, Attempts: r.Attempts, Payload: r.Payload,
				Destination: busker.Destination{Name: r.Destination.Name, Driver: r.Destination.Driver, Enabled: true, Endpoint: r.Destination.Endpoint},
			})
		}
	}
	return out
}

// Read reads back what Settings gave.
func Read(raw []byte) (busker.Broker, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber() // a payload can have a number too long for a float
	var b busker.Broker
	err := d.Decode(&b)
	return b, err
}

// Check makes sure a file can run on any Linux, and returns its GOARCH.
func Check(path string) (string, error) {
	f, err := elf.Open(path)
	var format *elf.FormatError
	if errors.As(err, &format) || errors.Is(err, io.EOF) {
		return "", fmt.Errorf("%s isn't a Linux binary", path)
	}
	if err != nil {
		return "", err
	}
	defer f.Close()
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			return "", fmt.Errorf("%s needs libraries that might not be there, so build it with CGO_ENABLED=0", path)
		}
	}
	switch f.Machine {
	case elf.EM_X86_64:
		return "amd64", nil
	case elf.EM_AARCH64:
		return "arm64", nil
	}
	return "", fmt.Errorf("%s is for %s, and it needs to be amd64 or arm64", path, f.Machine)
}

func hash(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	sum := sha256.New()
	if _, err := io.Copy(sum, f); err != nil {
		return "", err
	}
	return "build-" + hex.EncodeToString(sum.Sum(nil))[:12], nil
}
