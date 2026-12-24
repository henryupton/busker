package awsworker

import (
	"context"
	"net/url"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// roleHandler manages the role the function runs as. Its own policy covers what every
// deployment needs, and accessHandler adds what the destinations need.
type roleHandler struct{ *Worker }

const basePolicy = "worker"

var workerTrust = awskit.Document(awskit.Statement{Effect: "Allow", Principal: map[string]string{"Service": "lambda.amazonaws.com"}, Action: "sts:AssumeRole"})

func (h roleHandler) document(spec roleSpec) string {
	return awskit.Document(append(slices.Clone(spec.Reads),
		awskit.Statement{Sid: "DeadLetter", Effect: "Allow", Action: "sqs:SendMessage", Resource: h.ARN("sqs", busker.Prefix(h.Deployment)+"*")},
		awskit.Statement{Sid: "Log", Effect: "Allow", Action: []string{"logs:CreateLogStream", "logs:PutLogEvents"}, Resource: h.ARN("logs", "log-group:"+logGroupName(h.Deployment)+":*")},
	)...)
}

func (h roleHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	if ok, err := h.hasRole(ctx); err != nil || !ok {
		return nil, err
	}
	name := FunctionName(deployment)
	role, err := h.iam.GetRole(ctx, &iam.GetRoleInput{RoleName: &name}) // the list leaves out tags
	if err != nil {
		return nil, awskit.Gone(err)
	}
	if _, err := h.Labels("worker-role", name, awskit.IAMTags(role.Role.Tags)); err != nil {
		return nil, err
	}
	trust, err := url.QueryUnescape(aws.ToString(role.Role.AssumeRolePolicyDocument))
	if err != nil {
		return nil, err
	}
	doc, err := h.rolePolicy(ctx, basePolicy)
	if err != nil {
		return nil, err
	}
	var spec roleSpec
	for _, s := range awskit.ReadDocument(doc) {
		if s.Sid != "DeadLetter" && s.Sid != "Log" {
			spec.Reads = append(spec.Reads, s)
		}
	}
	spec.Drift = kit.Drift(map[string]bool{
		"trust":       awskit.SameJSON(trust, workerTrust),
		"permissions": awskit.SameJSON(doc, h.document(spec)),
	})
	return []busker.Resource{kit.Resource("worker-role", name, spec)}, nil
}

// hasRole looks for the worker's role by its path. Asking for a role that doesn't exist needs
// permission for every role, because AWS can't tell what its path would have been.
func (w *Worker) hasRole(ctx context.Context) (bool, error) {
	pages := iam.NewListRolesPaginator(w.iam, &iam.ListRolesInput{PathPrefix: aws.String(w.IAMPath())})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return false, err
		}
		for _, r := range page.Roles {
			if *r.RoleName == FunctionName(w.Deployment) {
				return true, nil
			}
		}
	}
	return false, nil
}

// rolePolicy reads one of the policies inside the worker's role, or "" if it isn't there.
func (w *Worker) rolePolicy(ctx context.Context, policy string) (string, error) {
	out, err := w.iam.GetRolePolicy(ctx, &iam.GetRolePolicyInput{RoleName: aws.String(FunctionName(w.Deployment)), PolicyName: &policy})
	if err != nil {
		return "", awskit.Gone(err)
	}
	return url.QueryUnescape(aws.ToString(out.PolicyDocument))
}

func (h roleHandler) Create(ctx context.Context, desired busker.Resource) error {
	if _, err := h.iam.CreateRole(ctx, &iam.CreateRoleInput{
		RoleName: &desired.Name, Path: aws.String(h.IAMPath()), AssumeRolePolicyDocument: &workerTrust, Tags: awskit.ToIAMTags(h.Tags(nil)),
		Description: aws.String("Lets busker's worker read events and deliver them"),
	}); err != nil {
		return err
	}
	return h.put(ctx, desired)
}

func (h roleHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	if _, err := h.iam.UpdateAssumeRolePolicy(ctx, &iam.UpdateAssumeRolePolicyInput{RoleName: &desired.Name, PolicyDocument: &workerTrust}); err != nil {
		return err
	}
	return h.put(ctx, desired)
}

func (h roleHandler) put(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[roleSpec](desired)
	if err != nil {
		return err
	}
	_, err = h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &desired.Name, PolicyName: aws.String(basePolicy), PolicyDocument: aws.String(h.document(spec))})
	h.roleChanged()
	return err
}

func (h roleHandler) Delete(ctx context.Context, live busker.Resource) error {
	if _, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &live.Name, PolicyName: aws.String(basePolicy)}); awskit.Gone(err) != nil {
		return err
	}
	_, err := h.iam.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &live.Name})
	return awskit.Gone(err)
}

// accessHandler manages the policies, inside the worker's role, for the queues it
// sends to and the secrets it reads.
type accessHandler struct{ *Worker }

func (h accessHandler) document(spec accessSpec) string {
	var out []awskit.Statement
	if len(spec.Queues) > 0 {
		out = append(out, awskit.Statement{Sid: "Send", Effect: "Allow", Action: "sqs:SendMessage", Resource: spec.Queues})
	}
	if len(spec.Secrets) > 0 {
		var arns []string
		for _, s := range spec.Secrets {
			if !strings.HasPrefix(s, "arn:") {
				s = h.ARN("secretsmanager", "secret:"+s+"-??????") // AWS adds six characters of its own
			}
			arns = append(arns, s)
		}
		out = append(out, awskit.Statement{Sid: "ReadSecrets", Effect: "Allow", Action: "secretsmanager:GetSecretValue", Resource: arns})
	}
	return awskit.Document(out...)
}

// List leaves the spec empty if someone has edited the policy, so that it's put back. The
// name says what should be in it, but only for the settings in use.
func (h accessHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	if ok, err := h.hasRole(ctx); err != nil || !ok {
		return nil, err
	}
	var out []busker.Resource
	in := &iam.ListRolePoliciesInput{RoleName: aws.String(FunctionName(deployment))}
	for {
		page, err := h.iam.ListRolePolicies(ctx, in)
		if err != nil {
			return nil, awskit.Gone(err)
		}
		for _, name := range page.PolicyNames {
			if !strings.HasPrefix(name, "access-") {
				continue
			}
			doc, err := h.rolePolicy(ctx, name)
			if err != nil {
				return nil, err
			}
			out = append(out, kit.Resource("worker-access", name, h.parse(doc)))
		}
		if in.Marker = page.Marker; in.Marker == nil {
			return out, nil
		}
	}
}

// parse undoes document.
func (h accessHandler) parse(doc string) accessSpec {
	var spec accessSpec
	for _, s := range awskit.ReadDocument(doc) {
		list, _ := s.Resource.([]any)
		for _, item := range list {
			arn, _ := item.(string)
			if s.Sid == "Send" {
				spec.Queues = append(spec.Queues, arn)
				continue
			}
			name, ours := strings.CutPrefix(arn, h.ARN("secretsmanager", "secret:"))
			if short, cut := strings.CutSuffix(name, "-??????"); ours && cut {
				arn = short
			}
			spec.Secrets = append(spec.Secrets, arn)
		}
	}
	if !awskit.SameJSON(doc, h.document(spec)) {
		return accessSpec{}
	}
	return spec
}

func (h accessHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[accessSpec](desired)
	if err != nil {
		return err
	}
	_, err = h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{
		RoleName: aws.String(FunctionName(h.Deployment)), PolicyName: &desired.Name, PolicyDocument: aws.String(h.document(spec)),
	})
	h.roleChanged()
	return err
}

func (h accessHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	return h.Create(ctx, desired)
}

func (h accessHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: aws.String(FunctionName(h.Deployment)), PolicyName: &live.Name})
	return awskit.Gone(err)
}
