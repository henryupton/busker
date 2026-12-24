// Package image builds the container image that runs busker worker, and keeps it in a
// registry. It needs no Docker, because an image is only a few files with hashes for names.
package image

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
)

const (
	binaryFile   = "busker"
	settingsFile = "settings.json"

	manifestType = "application/vnd.oci.image.manifest.v1+json"
	configType   = "application/vnd.oci.image.config.v1+json"
	layerType    = "application/vnd.oci.image.layer.v1.tar+gzip"
)

// Image holds nothing but busker and its settings. They're separate layers, so a change to
// the settings doesn't upload busker again.
type Image struct {
	blobs    []blob // the config, then each layer
	manifest []byte
}

type blob struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int    `json:"size"`
	body      []byte
}

type manifest struct {
	SchemaVersion int    `json:"schemaVersion"`
	MediaType     string `json:"mediaType"`
	Config        blob   `json:"config"`
	Layers        []blob `json:"layers"`
}

// Build makes the image. The same input always gives the same digest.
func Build(goarch string, busker, settings []byte) (Image, error) {
	var layers []blob
	var sums []string // of the layers before they're compressed
	for _, f := range []struct {
		name string
		mode int64
		body []byte
	}{{binaryFile, 0o755, busker}, {settingsFile, 0o644, settings}} {
		files, err := pack(f.name, f.mode, f.body)
		if err != nil {
			return Image{}, err
		}
		packed, err := compress(files)
		if err != nil {
			return Image{}, err
		}
		layers, sums = append(layers, newBlob(layerType, packed)), append(sums, digest(files))
	}
	raw, err := json.Marshal(map[string]any{
		"architecture": goarch, "os": "linux", "rootfs": map[string]any{"type": "layers", "diff_ids": sums},
		"config": map[string]any{"Entrypoint": []string{"/" + binaryFile, "worker", "/" + settingsFile}, "User": "65532:65532"},
	})
	if err != nil {
		return Image{}, err
	}
	config := newBlob(configType, raw)
	raw, err = json.Marshal(manifest{SchemaVersion: 2, MediaType: manifestType, Config: config, Layers: layers})
	return Image{blobs: append([]blob{config}, layers...), manifest: raw}, err
}

// Digest names the image by its contents.
func (i Image) Digest() string { return digest(i.manifest) }

func newBlob(mediaType string, body []byte) blob {
	return blob{MediaType: mediaType, Digest: digest(body), Size: len(body), body: body}
}

func digest(body []byte) string {
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func pack(name string, mode int64, body []byte) ([]byte, error) {
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	if err := w.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(body))}); err != nil {
		return nil, err
	}
	if _, err := w.Write(body); err != nil {
		return nil, err
	}
	err := w.Close()
	return out.Bytes(), err
}

func compress(body []byte) ([]byte, error) {
	var out bytes.Buffer
	z := gzip.NewWriter(&out)
	if _, err := z.Write(body); err != nil {
		return nil, err
	}
	err := z.Close()
	return out.Bytes(), err
}

// unpack returns the only file in a layer.
func unpack(layer []byte, name string) ([]byte, error) {
	z, err := gzip.NewReader(bytes.NewReader(layer))
	if err != nil {
		return nil, err
	}
	r := tar.NewReader(z)
	h, err := r.Next()
	if err != nil {
		return nil, err
	}
	if h.Name != name {
		return nil, fmt.Errorf("it holds %s, and it should be %s", h.Name, name)
	}
	return io.ReadAll(r)
}
