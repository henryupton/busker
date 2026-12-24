package image

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Registry is one repository in a container registry.
type Registry struct {
	Client *http.Client // adds the credentials
	URL    string       // such as https://registry.example.com/v2/project/repository/image
}

// ErrMissing means the registry doesn't have the image, or it isn't one of busker's.
var ErrMissing = errors.New("the image isn't there")

// Push uploads what the registry doesn't have yet. The manifest goes last, because a
// registry checks that everything it names has arrived.
func (r Registry) Push(ctx context.Context, i Image) error {
	for _, b := range i.blobs {
		if err := r.upload(ctx, b); err != nil {
			return fmt.Errorf("upload the worker's image: %w", err)
		}
	}
	_, _, err := r.do(ctx, http.MethodPut, r.URL+"/manifests/"+i.Digest(), manifestType, i.manifest, http.StatusCreated)
	if err != nil {
		return fmt.Errorf("upload the worker's image: %w", err)
	}
	return nil
}

func (r Registry) upload(ctx context.Context, b blob) error {
	_, _, err := r.do(ctx, http.MethodHead, r.URL+"/blobs/"+b.Digest, "", nil, http.StatusOK)
	if !errors.Is(err, ErrMissing) {
		return err // nil if it's already there
	}
	header, _, err := r.do(ctx, http.MethodPost, r.URL+"/blobs/uploads/", "", nil, http.StatusAccepted)
	if err != nil {
		return err
	}
	base, err := url.Parse(r.URL)
	if err != nil {
		return err
	}
	to, err := base.Parse(header.Get("Location")) // it can be relative
	if err != nil {
		return err
	}
	query := to.Query()
	query.Set("digest", b.Digest)
	to.RawQuery = query.Encode()
	_, _, err = r.do(ctx, http.MethodPut, to.String(), "application/octet-stream", b.body, http.StatusCreated)
	return err
}

// Settings reads the settings back out of an image, without downloading the rest.
func (r Registry) Settings(ctx context.Context, digest string) ([]byte, error) {
	_, raw, err := r.do(ctx, http.MethodGet, r.URL+"/manifests/"+digest, "", nil, http.StatusOK)
	if err != nil {
		return nil, err
	}
	var m manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if len(m.Layers) != 2 {
		return nil, fmt.Errorf("%w: it has %d layers", ErrMissing, len(m.Layers))
	}
	_, layer, err := r.do(ctx, http.MethodGet, r.URL+"/blobs/"+m.Layers[1].Digest, "", nil, http.StatusOK)
	if err != nil {
		return nil, err
	}
	settings, err := unpack(layer, settingsFile)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMissing, err)
	}
	return settings, nil
}

func (r Registry) do(ctx context.Context, method, to, contentType string, body []byte, want int) (http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, to, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Accept", manifestType)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := r.Client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	switch {
	case err != nil:
		return nil, nil, err
	case resp.StatusCode == http.StatusNotFound:
		return nil, nil, ErrMissing
	case resp.StatusCode != want:
		return nil, nil, fmt.Errorf("the registry answered %s: %s", resp.Status, strings.TrimSpace(string(raw[:min(len(raw), 500)])))
	}
	return resp.Header, raw, nil
}
