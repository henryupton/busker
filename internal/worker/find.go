package worker

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/henryupton/busker"
)

// Finder looks for a Linux build of the busker that's running.
type Finder struct {
	File    string // from --worker-binary
	Release string // this busker's version, or "" if it isn't a published release
	Package string // what to build, for the error message

	os, self, releases, cache string // tests replace these
}

// Find says which build to use. It doesn't download anything, so a plan is quick.
func (f Finder) Find() (busker.Worker, error) {
	if f.File != "" {
		return local(f.File, "")
	}
	if f.os == "" {
		f.os = runtime.GOOS
	}
	var why error
	if f.os == "linux" {
		if f.self == "" {
			var err error
			if f.self, err = os.Executable(); err != nil {
				return busker.Worker{}, err
			}
		}
		w, err := local(f.self, f.Release)
		if err == nil {
			return w, nil
		}
		why = err
	}
	if f.Release != "" {
		return busker.Worker{Version: f.Release}, nil
	}
	if why == nil {
		why = errors.New("this busker is a development build for " + f.os)
	}
	return busker.Worker{}, fmt.Errorf(`this bus delivers events with a Linux build of busker, and there isn't one to use: %w

Build one, then pass it with --worker-binary busker-linux:

  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o busker-linux %s`, why, f.Package)
}

func local(path, release string) (busker.Worker, error) {
	if _, err := Check(path); err != nil {
		return busker.Worker{}, err
	}
	w := busker.Worker{Version: release, Path: path}
	if release == "" {
		var err error
		if w.Version, err = hash(path); err != nil {
			return busker.Worker{}, err
		}
	}
	return w, nil
}

// Fetch makes sure the binary is on this computer. A published release is downloaded from
// GitHub the first time.
func (f Finder) Fetch(ctx context.Context, w busker.Worker) (busker.Worker, error) {
	if w.Path != "" {
		return w, nil
	}
	if f.releases == "" {
		f.releases = "https://github.com/henryupton/busker/releases/download"
	}
	if f.cache == "" {
		dir, err := os.UserCacheDir()
		if err != nil {
			return w, err
		}
		f.cache = filepath.Join(dir, "busker")
	}
	path := filepath.Join(f.cache, w.Version, "busker-linux-amd64")
	if _, err := os.Stat(path); err == nil {
		w.Path = path
		return w, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return w, err
	}
	if err := f.download(ctx, w.Version, path); err != nil {
		return w, fmt.Errorf("download busker %s for Linux: %w", w.Version, err)
	}
	w.Path = path
	return w, nil
}

const maxDownload = 200 << 20

func (f Finder) download(ctx context.Context, version, path string) error {
	archive := "busker_" + version + "_linux_amd64.tar.gz"
	sums, err := get(ctx, f.releases+"/v"+version+"/checksums.txt")
	if err != nil {
		return err
	}
	raw, err := get(ctx, f.releases+"/v"+version+"/"+archive)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	if want := checksum(string(sums), archive); want != hex.EncodeToString(sum[:]) {
		return fmt.Errorf("%s doesn't match its checksum", archive)
	}
	binary, err := unpack(raw)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	// Renaming means an interrupted download can't leave half a file behind.
	tmp, err := os.CreateTemp(filepath.Dir(path), "download-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(binary)
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func get(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", url, resp.Status)
	}
	return io.ReadAll(io.LimitReader(resp.Body, maxDownload))
}

// checksum finds a file's line in checksums.txt.
func checksum(sums, file string) string {
	for line := range strings.Lines(sums) {
		if parts := strings.Fields(line); len(parts) == 2 && parts[1] == file {
			return parts[0]
		}
	}
	return ""
}

func unpack(archive []byte) ([]byte, error) {
	z, err := gzip.NewReader(strings.NewReader(string(archive)))
	if err != nil {
		return nil, err
	}
	for r := tar.NewReader(z); ; {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return nil, errors.New("the download has no busker in it")
		}
		if err != nil {
			return nil, err
		}
		if h.Name == "busker" {
			return io.ReadAll(io.LimitReader(r, maxDownload))
		}
	}
}
