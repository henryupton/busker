package awsworker

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// functionHandler manages the function that runs busker worker. Its zip file has busker in
// it, and the settings that say what to deliver.
type functionHandler struct{ *Worker }

const (
	functionTimeout = 900 // seconds, the longest Lambda allows
	functionMemory  = 512 // MB
	settingsFile    = "settings.json"
	workerTag       = "busker:worker" // which build of busker
	codeTag         = "busker:code"   // a hash of the zip file, to notice if someone changes it
)

func (h functionHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	name := FunctionName(deployment)
	out, err := h.Lambda.GetFunction(ctx, &lambda.GetFunctionInput{FunctionName: &name})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	labels, err := h.Labels("function", name, out.Tags)
	if err != nil {
		return nil, err
	}
	delete(labels, workerTag)
	delete(labels, codeTag)
	spec := functionSpec{Worker: out.Tags[workerTag], Labels: labels, Drift: h.drift(out.Configuration, out.Tags[codeTag])}
	// Code that someone else put there is drift already, and might have no settings to read.
	if !strings.Contains(spec.Drift, "code") {
		b, err := readSettings(ctx, *out.Code.Location)
		if err != nil {
			return nil, fmt.Errorf("read the worker's settings: %w", err)
		}
		spec.With, spec.Routes = b.Bus.With, byName(b.Routes)
	}
	return []busker.Resource{kit.Resource("function", name, spec)}, nil
}

func byName(routes []busker.Route) map[string]busker.Route {
	out := map[string]busker.Route{}
	for _, r := range routes {
		out[r.Name] = r
	}
	return out
}

func (h functionHandler) drift(c *types.FunctionConfiguration, code string) string {
	return kit.Drift(map[string]bool{
		"code":    aws.ToString(c.CodeSha256) == code,
		"runtime": c.Runtime == types.RuntimeProvidedal2023,
		"role":    aws.ToString(c.Role) == h.IAMARN("role", FunctionName(h.Deployment)),
		"timeout": aws.ToInt32(c.Timeout) == functionTimeout,
		"memory":  aws.ToInt32(c.MemorySize) == functionMemory,
	})
}

// readSettings reads one small file out of the function's zip file without downloading it all.
func readSettings(ctx context.Context, url string) (busker.Broker, error) {
	remote := &remoteFile{ctx: ctx, url: url}
	if err := remote.measure(); err != nil {
		return busker.Broker{}, err
	}
	z, err := zip.NewReader(remote, remote.size)
	if err != nil {
		return busker.Broker{}, err
	}
	f, err := z.Open(settingsFile)
	if err != nil {
		return busker.Broker{}, err
	}
	defer f.Close()
	raw, err := io.ReadAll(f)
	if err != nil {
		return busker.Broker{}, err
	}
	return worker.Read(raw)
}

// remoteFile reads parts of a file over HTTP.
type remoteFile struct {
	ctx  context.Context
	url  string
	size int64
}

// measure asks for one byte, because the link only works for GET.
func (f *remoteFile) measure() error {
	resp, err := f.get(0, 0)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = fmt.Sscanf(resp.Header.Get("Content-Range"), "bytes 0-0/%d", &f.size)
	return err
}

func (f *remoteFile) get(from, to int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.url, nil)
	if err != nil {
		return nil, errors.New("AWS gave a link that isn't valid") // the link itself is a credential
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", from, to))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, errors.New("couldn't reach AWS")
	}
	if resp.StatusCode != http.StatusPartialContent {
		resp.Body.Close()
		return nil, fmt.Errorf("AWS answered %s", resp.Status)
	}
	return resp, nil
}

func (f *remoteFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= f.size || len(p) == 0 {
		return 0, io.EOF
	}
	end := min(off+int64(len(p)), f.size)
	resp, err := f.get(off, end-1)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	n, err := io.ReadFull(resp.Body, p[:end-off])
	if err == nil && end-off < int64(len(p)) {
		err = io.EOF
	}
	return n, err
}

// bootstrap is what Lambda runs.
const bootstrap = "#!/bin/sh\ncd \"$LAMBDA_TASK_ROOT\" && exec ./busker worker " + settingsFile + "\n"

// pack makes the function's zip file. The same input always gives the same bytes.
func pack(busker []byte, settings busker.Broker) ([]byte, error) {
	raw, err := json.Marshal(settings)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	z := zip.NewWriter(&out)
	for _, f := range []struct {
		name string
		mode os.FileMode
		body []byte
	}{{"bootstrap", 0o755, []byte(bootstrap)}, {"busker", 0o755, busker}, {settingsFile, 0o644, raw}} {
		header := &zip.FileHeader{Name: f.name, Method: zip.Deflate}
		header.SetMode(f.mode)
		w, err := z.CreateHeader(header)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(f.body); err != nil {
			return nil, err
		}
	}
	err = z.Close()
	return out.Bytes(), err
}

// zip returns the zip file, its hash as Lambda reports it, and what it runs on.
func (h functionHandler) zip(spec functionSpec) (code []byte, sum string, arch types.Architecture, err error) {
	if h.build.Path == "" {
		return nil, "", "", errors.New("there's no worker to upload")
	}
	goarch, err := worker.Check(h.build.Path)
	if err != nil {
		return nil, "", "", err
	}
	binary, err := os.ReadFile(h.build.Path)
	if err != nil {
		return nil, "", "", err
	}
	settings := busker.Broker{Bus: busker.Bus{Name: h.Deployment, Driver: h.driver, With: spec.With}}
	for _, name := range slices.Sorted(maps.Keys(spec.Routes)) {
		settings.Routes = append(settings.Routes, spec.Routes[name])
	}
	if code, err = pack(binary, settings); err != nil {
		return nil, "", "", err
	}
	hash := sha256.Sum256(code)
	arch = types.ArchitectureX8664
	if goarch == "arm64" {
		arch = types.ArchitectureArm64
	}
	return code, base64.StdEncoding.EncodeToString(hash[:]), arch, nil
}

func (h functionHandler) tags(spec functionSpec, sum string) map[string]string {
	tags := h.Tags(spec.Labels)
	tags[workerTag], tags[codeTag] = spec.Worker, sum
	return tags
}

func (h functionHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[functionSpec](desired)
	if err != nil {
		return err
	}
	code, sum, arch, err := h.zip(spec)
	if err != nil {
		return err
	}
	if err := h.waitForRole(ctx); err != nil {
		return err
	}
	if err := kit.Retry(ctx, time.Minute, func(err error) bool {
		return awskit.IsCode(err, "InvalidParameterValueException") && strings.Contains(err.Error(), "role")
	}, func() error {
		_, err := h.Lambda.CreateFunction(ctx, &lambda.CreateFunctionInput{
			FunctionName: &desired.Name, Description: aws.String("Delivers events for busker"), Role: aws.String(h.IAMARN("role", desired.Name)),
			Runtime: types.RuntimeProvidedal2023, Handler: aws.String("bootstrap"), Architectures: []types.Architecture{arch},
			Timeout: aws.Int32(functionTimeout), MemorySize: aws.Int32(functionMemory), Code: &types.FunctionCode{ZipFile: code}, Tags: h.tags(spec, sum),
		})
		return err
	}); err != nil {
		return err
	}
	return h.settled(ctx, desired.Name)
}

func (h functionHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[functionSpec](live)
	if err != nil {
		return err
	}
	spec, err := kit.SpecOf[functionSpec](desired)
	if err != nil {
		return err
	}
	if err := h.waitForRole(ctx); err != nil {
		return err
	}
	if was.Drift != "" && was.Drift != "code" {
		if _, err := h.Lambda.UpdateFunctionConfiguration(ctx, &lambda.UpdateFunctionConfigurationInput{
			FunctionName: &desired.Name, Role: aws.String(h.IAMARN("role", desired.Name)), Runtime: types.RuntimeProvidedal2023, Handler: aws.String("bootstrap"),
			Timeout: aws.Int32(functionTimeout), MemorySize: aws.Int32(functionMemory),
		}); err != nil {
			return err
		}
		if err := h.settled(ctx, desired.Name); err != nil {
			return err
		}
	}
	code, sum, arch, err := h.zip(spec)
	if err != nil {
		return err
	}
	if _, err := h.Lambda.UpdateFunctionCode(ctx, &lambda.UpdateFunctionCodeInput{FunctionName: &desired.Name, ZipFile: code, Architectures: []types.Architecture{arch}}); err != nil {
		return err
	}
	if err := h.settled(ctx, desired.Name); err != nil {
		return err
	}
	// Tags come last. If this stops before then, the next plan sees the code has changed.
	arn := h.ARN("lambda", "function:"+desired.Name)
	if _, err := h.Lambda.TagResource(ctx, &lambda.TagResourceInput{Resource: &arn, Tags: h.tags(spec, sum)}); err != nil {
		return err
	}
	if _, remove := awskit.ChangedTags(was.Labels, spec.Labels); len(remove) > 0 {
		_, err := h.Lambda.UntagResource(ctx, &lambda.UntagResourceInput{Resource: &arn, TagKeys: remove})
		return err
	}
	return nil
}

func (h functionHandler) settled(ctx context.Context, name string) error {
	return kit.Until(ctx, 3*time.Minute, func() (bool, error) {
		c, err := h.Lambda.GetFunctionConfiguration(ctx, &lambda.GetFunctionConfigurationInput{FunctionName: &name})
		if err != nil {
			return false, err
		}
		if c.State == types.StateFailed || c.LastUpdateStatus == types.LastUpdateStatusFailed {
			return false, fmt.Errorf("Lambda couldn't start it: %s%s", aws.ToString(c.StateReason), aws.ToString(c.LastUpdateStatusReason))
		}
		return c.State == types.StateActive && c.LastUpdateStatus == types.LastUpdateStatusSuccessful, nil
	})
}

func (h functionHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.Lambda.DeleteFunction(ctx, &lambda.DeleteFunctionInput{FunctionName: &live.Name})
	return awskit.Gone(err)
}
