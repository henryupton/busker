// Package gcpkit has what the Google Cloud modules share.
package gcpkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/api/transport"
	transporthttp "google.golang.org/api/transport/http"

	"github.com/henryupton/busker/internal/pause"
	"github.com/henryupton/busker/reconcile"
)

var (
	projectPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{4,28}[a-z0-9]$`)
	regionPattern  = regexp.MustCompile(`^[a-z]+(-[a-z]+)+[0-9]+$`)
	labelPattern   = regexp.MustCompile(`^[\p{Ll}\p{Lo}\p{N}_-]{0,63}$`)
	keyPattern     = regexp.MustCompile(`^[\p{Ll}\p{Lo}][\p{Ll}\p{Lo}\p{N}_-]{0,62}$`)
)

// ValidatePlace checks the two settings that say where a deployment lives.
func ValidatePlace(project, region string) error {
	switch {
	case project == "":
		return errors.New("project is required")
	case !projectPattern.MatchString(project):
		return fmt.Errorf("project %q isn't a project ID, which has lower-case letters, digits and hyphens", project)
	case region == "":
		return errors.New("region is required")
	case !regionPattern.MatchString(region):
		return fmt.Errorf("region %q isn't a Google Cloud region", region)
	}
	return nil
}

// CheckLabels reports a label that Google Cloud won't take.
func CheckLabels(labels map[string]string) error {
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		switch {
		case k == OwnerLabel:
			return fmt.Errorf("label %q is busker's own", k)
		case strings.HasPrefix(k, googlePrefix):
			return fmt.Errorf("label %q starts %s, which Google keeps for itself", k, googlePrefix)
		case !keyPattern.MatchString(k) || !labelPattern.MatchString(labels[k]):
			return fmt.Errorf("label %s: %q: Google Cloud only allows lower-case letters, digits, _ and - in a label, and 63 characters", k, labels[k])
		}
	}
	return nil
}

const (
	SecretStore = "gcp-secretmanager:" // starts a reference to a secret
	OwnerLabel  = "busker-deployment"

	googlePrefix = "goog-" // starts the labels that Google adds
)

// Scope is where a deployment lives.
type Scope struct{ Project, Region, Deployment string }

// Labels adds the ownership label to a resource's own.
func (s Scope) Labels(labels map[string]string) map[string]string {
	out := map[string]string{OwnerLabel: s.Deployment}
	maps.Copy(out, labels)
	return out
}

// Unlabel checks a resource belongs to this deployment and returns its other labels. Google
// adds some of its own.
func (s Scope) Unlabel(kind, name string, labels map[string]string) (map[string]string, error) {
	if labels[OwnerLabel] != s.Deployment {
		return nil, reconcile.ErrNotOurs{Kind: kind, Name: name}
	}
	out := map[string]string{}
	for k, v := range labels {
		if k != OwnerLabel && !strings.HasPrefix(k, googlePrefix) {
			out[k] = v
		}
	}
	return out, nil
}

// SecretPath takes a secret's name, or its full path if it's in another project.
func SecretPath(project, name string) string {
	if strings.HasPrefix(name, "projects/") {
		return name
	}
	return "projects/" + project + "/secrets/" + name
}

// LastPart is what follows the last slash in a path.
func LastPart(path string) string { return path[strings.LastIndex(path, "/")+1:] }

// IsStatus reports whether Google answered with one of these HTTP statuses.
func IsStatus(err error, codes ...int) bool {
	var g *googleapi.Error
	return errors.As(err, &g) && slices.Contains(codes, g.Code)
}

// Gone turns "it doesn't exist" into success.
func Gone(err error) error {
	if IsStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

const scope = "https://www.googleapis.com/auth/cloud-platform"

// NewClient makes an HTTP client with the usual Google credentials. It tries again when
// Google is busy.
func NewClient(ctx context.Context, project string) (*http.Client, error) {
	creds, err := transport.Creds(ctx, option.WithScopes(scope))
	if err != nil {
		return nil, err
	}
	options := []option.ClientOption{option.WithCredentials(creds)}
	var file struct{ Type string }
	if json.Unmarshal(creds.JSON, &file) == nil && file.Type == "authorized_user" {
		options = append(options, option.WithQuotaProject(project)) // a person's credentials might not have one
	}
	client, _, err := transporthttp.NewClient(ctx, options...)
	if err != nil {
		return nil, err
	}
	client.Transport = Patient(client.Transport)
	return client, nil
}

// Patient tries again when Google is busy.
func Patient(next http.RoundTripper) http.RoundTripper { return patient{next} }

type patient struct{ next http.RoundTripper }

const tries = 6

func (p patient) RoundTrip(req *http.Request) (*http.Response, error) {
	for try := 1; ; try++ {
		resp, err := p.next.RoundTrip(req)
		if err != nil || try == tries || resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusServiceUnavailable {
			return resp, err
		}
		if req.Body != nil && req.GetBody == nil {
			return resp, nil // it can't be sent twice
		}
		resp.Body.Close()
		if err := pause.For(req.Context(), 250*time.Millisecond<<try); err != nil {
			return nil, err
		}
		req = req.Clone(req.Context())
		if req.GetBody != nil {
			if req.Body, err = req.GetBody(); err != nil {
				return nil, err
			}
		}
	}
}

// Policy says who can do what with one resource. Each service's API has the same shape for
// it but its own Go type, so these calls go straight to the API.
type Policy struct {
	Version  int       `json:"version,omitempty"`
	Etag     string    `json:"etag,omitempty"`
	Bindings []Binding `json:"bindings,omitempty"`
}

type Binding struct {
	Role      string          `json:"role"`
	Members   []string        `json:"members"`
	Condition json.RawMessage `json:"condition,omitempty"`
}

// Grant is a policy that gives one role to one service account, or to nobody if it's "".
func Grant(role, email string) Policy {
	if email == "" {
		return Policy{}
	}
	return Policy{Bindings: []Binding{{Role: role, Members: []string{"serviceAccount:" + email}}}}
}

// Grantee undoes Grant. ok is false if the policy says anything else.
func (p Policy) Grantee(role string) (email string, ok bool) {
	if len(p.Bindings) == 0 {
		return "", true
	}
	b := p.Bindings[0]
	if len(p.Bindings) > 1 || len(b.Members) != 1 || b.Role != role || len(b.Condition) > 0 {
		return "", false
	}
	return strings.CutPrefix(b.Members[0], "serviceAccount:")
}

// Has reports whether the policy gives a member a role without conditions.
func (p Policy) Has(role, member string) bool {
	return slices.ContainsFunc(p.Bindings, func(b Binding) bool {
		return b.Role == role && len(b.Condition) == 0 && slices.Contains(b.Members, member)
	})
}

// With returns the policy with a member added to a role, or taken away.
func (p Policy) With(role, member string, granted bool) Policy {
	out := Policy{Version: p.Version, Etag: p.Etag}
	for _, b := range p.Bindings {
		if b.Role == role && len(b.Condition) == 0 {
			b.Members = slices.DeleteFunc(slices.Clone(b.Members), func(m string) bool { return m == member })
		}
		if len(b.Members) > 0 {
			out.Bindings = append(out.Bindings, b)
		}
	}
	if granted {
		out.Bindings = append(out.Bindings, Binding{Role: role, Members: []string{member}})
	}
	return out
}

// GetPolicy takes a resource's address, such as https://pubsub.googleapis.com/v1/projects/p/topics/t.
func GetPolicy(ctx context.Context, client *http.Client, resource string) (Policy, error) {
	return policy(ctx, client, http.MethodGet, resource+":getIamPolicy?options.requestedPolicyVersion=3", nil)
}

// SetPolicy fails if the policy has an etag and someone else has changed it since.
func SetPolicy(ctx context.Context, client *http.Client, resource string, p Policy) error {
	raw, err := json.Marshal(map[string]Policy{"policy": p})
	if err != nil {
		return err
	}
	_, err = policy(ctx, client, http.MethodPost, resource+":setIamPolicy", raw)
	return err
}

func policy(ctx context.Context, client *http.Client, method, url string, body []byte) (Policy, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return Policy{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return Policy{}, err
	}
	defer resp.Body.Close()
	if err := googleapi.CheckResponse(resp); err != nil {
		return Policy{}, err
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return Policy{}, err
	}
	var out Policy
	err = json.Unmarshal(raw, &out)
	return out, err
}
