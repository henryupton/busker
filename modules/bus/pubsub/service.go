package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"google.golang.org/api/run/v2"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/image"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/modules/secret/gcpsecretmanager"
)

// serviceHandler manages the Cloud Run service that runs busker worker. Its image has busker
// in it, and the settings that say what to deliver.
type serviceHandler struct{ *session }

const (
	workerNote  = "busker/worker"  // which build of busker
	imageNote   = "busker/image"   // to notice if someone deploys a different one
	secretsNote = "busker/secrets" // that the worker's service account was given

	invokerRole = "roles/run.invoker"
	internal    = "INGRESS_TRAFFIC_INTERNAL_ONLY" // which includes Pub/Sub
	concurrency = 80
	memory      = "512Mi"
)

// service returns nil if there isn't one.
func (s *session) service(ctx context.Context) (*run.GoogleCloudRunV2Service, error) {
	found, err := s.run.Projects.Locations.Services.Get(s.servicePath()).Context(ctx).Do()
	if err != nil {
		return nil, gcpkit.Gone(err)
	}
	return found, nil
}

// endpoint is where Pub/Sub sends events, or "" if there's no worker.
func (s *session) endpoint(ctx context.Context) (string, error) {
	found, err := s.service(ctx)
	if err != nil || found == nil {
		return "", err
	}
	return found.Uri, nil
}

func (h serviceHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	found, err := h.service(ctx)
	if err != nil || found == nil {
		return nil, err
	}
	name := serviceName(deployment)
	labels, err := h.Unlabel("service", name, found.Labels)
	if err != nil {
		return nil, err
	}
	policy, err := gcpkit.GetPolicy(ctx, h.http, servicesURL+found.Name)
	if err != nil {
		return nil, gcpkit.Gone(err)
	}
	spec := serviceSpec{Worker: found.Annotations[workerNote], Labels: labels}
	checks := h.checks(found)
	invoker, ok := policy.Grantee(invokerRole)
	checks["access"] = ok && invoker == accountEmail(h.Scope)
	if checks["image"] {
		raw, err := h.registry().Settings(ctx, found.Annotations[imageNote])
		if err != nil && !errors.Is(err, image.ErrMissing) {
			return nil, fmt.Errorf("read the worker's settings: %w", err)
		}
		checks["image"] = err == nil
		if err == nil {
			b, err := worker.Read(raw)
			if err != nil {
				return nil, fmt.Errorf("read the worker's settings: %w", err)
			}
			spec.With, spec.Routes = b.Bus.With, map[string]busker.Route{}
			for _, r := range b.Routes {
				spec.Routes[r.Name] = r
			}
		}
	}
	spec.Drift = kit.Drift(checks)
	return []busker.Resource{kit.Resource("service", name, spec)}, nil
}

// checks compares a service with what shape would make of it. It leaves out how far the
// service scales, which is yours to set.
func (h serviceHandler) checks(s *run.GoogleCloudRunV2Service) map[string]bool {
	t := s.Template
	out := map[string]bool{
		"account": t.ServiceAccount == accountEmail(h.Scope), "timeout": t.Timeout == timeout, "concurrency": t.MaxInstanceRequestConcurrency == concurrency,
		"ingress": s.Ingress == internal, "traffic": len(s.Traffic) == 0 || len(s.Traffic) == 1 && s.Traffic[0].Type == latest,
	}
	if len(t.Containers) != 1 {
		out["containers"] = false
		return out
	}
	c := t.Containers[0]
	out["image"] = c.Image == h.imageName(s.Annotations[imageNote])
	out["memory"] = c.Resources != nil && c.Resources.Limits["memory"] == memory
	out["variables"] = len(c.Env) == 1 && c.Env[0].Name == gcpsecretmanager.ProjectVariable && c.Env[0].Value == h.Project
	return out
}

const latest = "TRAFFIC_TARGET_ALLOCATION_TYPE_LATEST"

var timeout = fmt.Sprintf("%.0fs", pushTimeout.Seconds())

func (h serviceHandler) imageName(digest string) string {
	return h.registryHost() + "/" + h.imagePath() + "@" + digest
}

// shape sets everything busker looks after, and leaves alone anything else in the service.
func (h serviceHandler) shape(s *run.GoogleCloudRunV2Service, spec serviceSpec, digest string, secrets []string) {
	s.Labels, s.Ingress = h.Labels(spec.Labels), internal
	notes := maps.Clone(s.Annotations)
	if notes == nil {
		notes = map[string]string{}
	}
	notes[workerNote], notes[imageNote], notes[secretsNote] = spec.Worker, digest, strings.Join(secrets, ",")
	s.Annotations = notes
	s.Traffic = []*run.GoogleCloudRunV2TrafficTarget{{Type: latest, Percent: 100}}
	if s.Template == nil {
		s.Template = &run.GoogleCloudRunV2RevisionTemplate{}
	}
	t := s.Template
	t.Revision = "" // or Cloud Run tries to use the same name twice
	t.ServiceAccount, t.Timeout, t.MaxInstanceRequestConcurrency = accountEmail(h.Scope), timeout, concurrency
	t.Containers = []*run.GoogleCloudRunV2Container{{
		Image: h.imageName(digest), Env: []*run.GoogleCloudRunV2EnvVar{{Name: gcpsecretmanager.ProjectVariable, Value: h.Project}},
		Resources: &run.GoogleCloudRunV2ResourceRequirements{Limits: map[string]string{"cpu": "1", "memory": memory}, CpuIdle: true, StartupCpuBoost: true},
	}}
}

// push builds the image and uploads it.
func (h serviceHandler) push(ctx context.Context, spec serviceSpec) (digest string, err error) {
	if h.worker.Path == "" {
		return "", errors.New("there's no worker to upload")
	}
	goarch, err := worker.Check(h.worker.Path)
	if err != nil {
		return "", err
	}
	if goarch != "amd64" {
		return "", fmt.Errorf("%s is for %s, and Cloud Run needs amd64", h.worker.Path, goarch)
	}
	binary, err := os.ReadFile(h.worker.Path)
	if err != nil {
		return "", err
	}
	settings := busker.Broker{Bus: busker.Bus{Name: h.Deployment, Driver: "pubsub", With: spec.With}}
	for _, name := range slices.Sorted(maps.Keys(spec.Routes)) {
		settings.Routes = append(settings.Routes, spec.Routes[name])
	}
	raw, err := json.Marshal(settings)
	if err != nil {
		return "", err
	}
	i, err := image.Build(goarch, binary, raw)
	if err != nil {
		return "", err
	}
	return i.Digest(), h.registry().Push(ctx, i)
}

func (h serviceHandler) Create(ctx context.Context, desired busker.Resource) error {
	return h.deploy(ctx, desired, &run.GoogleCloudRunV2Service{})
}

func (h serviceHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	live, err := h.service(ctx)
	if err != nil {
		return err
	}
	if live == nil {
		return errors.New("someone has deleted it since the plan")
	}
	return h.deploy(ctx, desired, live)
}

func (h serviceHandler) deploy(ctx context.Context, desired busker.Resource, s *run.GoogleCloudRunV2Service) error {
	spec, err := kit.SpecOf[serviceSpec](desired)
	if err != nil {
		return err
	}
	digest, err := h.push(ctx, spec)
	if err != nil {
		return err
	}
	given, err := secretAccessHandler{h.session}.List(ctx, h.Deployment)
	if err != nil {
		return err
	}
	var secrets []string
	for _, g := range given {
		secrets = append(secrets, g.Name)
	}
	h.shape(s, spec, digest, secrets)
	api := h.run.Projects.Locations.Services
	if err := h.retry(ctx, func() error {
		var op *run.GoogleLongrunningOperation
		var err error
		if s.Name == "" {
			op, err = api.Create(h.locationPath(), s).ServiceId(desired.Name).Context(ctx).Do()
		} else {
			op, err = api.Patch(s.Name, s).Context(ctx).Do()
		}
		if err != nil {
			return err
		}
		return h.wait(ctx, op)
	}); err != nil {
		return err
	}
	return h.setPolicy(ctx, servicesURL+h.servicePath(), gcpkit.Grant(invokerRole, accountEmail(h.Scope)))
}

func (h serviceHandler) Delete(ctx context.Context, _ busker.Resource) error {
	op, err := h.run.Projects.Locations.Services.Delete(h.servicePath()).Context(ctx).Do()
	if err != nil {
		return gcpkit.Gone(err)
	}
	return h.wait(ctx, op)
}

func (h serviceHandler) wait(ctx context.Context, op *run.GoogleLongrunningOperation) error {
	for deadline := time.Now().Add(10 * time.Minute); !op.Done; {
		if time.Now().After(deadline) {
			return errors.New("Cloud Run hasn't finished after 10 minutes")
		}
		var err error
		if op, err = h.run.Projects.Locations.Operations.Wait(op.Name, &run.GoogleLongrunningWaitOperationRequest{Timeout: "30s"}).Context(ctx).Do(); err != nil {
			return err
		}
	}
	if op.Error != nil {
		return errors.New(op.Error.Message)
	}
	return nil
}
