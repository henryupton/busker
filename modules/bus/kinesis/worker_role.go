package kinesis

import (
	"context"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// workerRoleHandler manages the role the function runs as. Its own policy covers what every
// deployment needs, and workerAccessHandler adds what the destinations need.
type workerRoleHandler struct{ *session }

const basePolicy = "worker"

var workerTrust = awskit.Document(awskit.Statement{Effect: "Allow", Principal: map[string]string{"Service": "lambda.amazonaws.com"}, Action: "sts:AssumeRole"})

func (h workerRoleHandler) document(spec workerRoleSpec) string {
	streams := h.streamARN(busker.Prefix(h.Deployment) + "*")
	statements := []awskit.Statement{
		{Sid: "Read", Effect: "Allow", Resource: streams, Action: []string{
			"kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:DescribeStreamConsumer",
			"kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:ListShards", "kinesis:SubscribeToShard",
		}},
		{Sid: "DeadLetter", Effect: "Allow", Action: "sqs:SendMessage", Resource: h.ARN("sqs", busker.Prefix(h.Deployment)+"*")},
		{Sid: "Log", Effect: "Allow", Action: []string{"logs:CreateLogStream", "logs:PutLogEvents"}, Resource: h.ARN("logs", "log-group:"+logGroupName(h.Deployment)+":*")},
	}
	if spec.Key != "" {
		statements = append(statements, awskit.Statement{Sid: "Decrypt", Effect: "Allow", Action: "kms:Decrypt", Resource: spec.Key})
	}
	return awskit.Document(statements...)
}

func (h workerRoleHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	if ok, err := h.hasRole(ctx); err != nil || !ok {
		return nil, err
	}
	name := functionName(deployment)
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
	var spec workerRoleSpec
	for _, s := range awskit.ReadDocument(doc) {
		if s.Sid == "Decrypt" {
			spec.Key, _ = s.Resource.(string)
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
func (s *session) hasRole(ctx context.Context) (bool, error) {
	pages := iam.NewListRolesPaginator(s.iam, &iam.ListRolesInput{PathPrefix: aws.String(s.IAMPath())})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return false, err
		}
		for _, r := range page.Roles {
			if *r.RoleName == functionName(s.Deployment) {
				return true, nil
			}
		}
	}
	return false, nil
}

// rolePolicy reads one of the policies inside the worker's role, or "" if it isn't there.
func (s *session) rolePolicy(ctx context.Context, policy string) (string, error) {
	out, err := s.iam.GetRolePolicy(ctx, &iam.GetRolePolicyInput{RoleName: aws.String(functionName(s.Deployment)), PolicyName: &policy})
	if err != nil {
		return "", awskit.Gone(err)
	}
	return url.QueryUnescape(aws.ToString(out.PolicyDocument))
}

func (h workerRoleHandler) Create(ctx context.Context, desired busker.Resource) error {
	if _, err := h.iam.CreateRole(ctx, &iam.CreateRoleInput{
		RoleName: &desired.Name, Path: aws.String(h.IAMPath()), AssumeRolePolicyDocument: &workerTrust, Tags: awskit.ToIAMTags(h.Tags(nil)),
		Description: aws.String("Lets busker's worker read streams and deliver events"),
	}); err != nil {
		return err
	}
	return h.put(ctx, desired)
}

func (h workerRoleHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	if _, err := h.iam.UpdateAssumeRolePolicy(ctx, &iam.UpdateAssumeRolePolicyInput{RoleName: &desired.Name, PolicyDocument: &workerTrust}); err != nil {
		return err
	}
	return h.put(ctx, desired)
}

func (h workerRoleHandler) put(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[workerRoleSpec](desired)
	if err != nil {
		return err
	}
	_, err = h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &desired.Name, PolicyName: aws.String(basePolicy), PolicyDocument: aws.String(h.document(spec))})
	h.roleChanged()
	return err
}

func (h workerRoleHandler) Delete(ctx context.Context, live busker.Resource) error {
	if _, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &live.Name, PolicyName: aws.String(basePolicy)}); awskit.Gone(err) != nil {
		return err
	}
	_, err := h.iam.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &live.Name})
	return awskit.Gone(err)
}

// workerAccessHandler manages the policies, inside the worker's role, for the queues it
// sends to and the secrets it reads.
type workerAccessHandler struct{ *session }

func (h workerAccessHandler) document(spec workerAccessSpec) string {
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
func (h workerAccessHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	if ok, err := h.hasRole(ctx); err != nil || !ok {
		return nil, err
	}
	var out []busker.Resource
	in := &iam.ListRolePoliciesInput{RoleName: aws.String(functionName(deployment))}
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
func (h workerAccessHandler) parse(doc string) workerAccessSpec {
	var spec workerAccessSpec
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
		return workerAccessSpec{}
	}
	return spec
}

func (h workerAccessHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[workerAccessSpec](desired)
	if err != nil {
		return err
	}
	_, err = h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{
		RoleName: aws.String(functionName(h.Deployment)), PolicyName: &desired.Name, PolicyDocument: aws.String(h.document(spec)),
	})
	h.roleChanged()
	return err
}

func (h workerAccessHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	return h.Create(ctx, desired)
}

func (h workerAccessHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: aws.String(functionName(h.Deployment)), PolicyName: &live.Name})
	return awskit.Gone(err)
}
