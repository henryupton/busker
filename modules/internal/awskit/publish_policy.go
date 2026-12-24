package awskit

import (
	"context"
	"net/url"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/iam/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/kit"
)

// PublishPolicyHandler grants publish rights with a managed policy attached to the role.
// An inline policy would be simpler, but AWS can't search for those.
type PublishPolicyHandler struct {
	Scope
	IAM *iam.Client

	Document func(bus string, sources []string) string        // what a role may do
	Read     func([]Statement) (bus string, sources []string) // undoes Document
}

type PublishPolicySpec struct {
	Role    string   `json:"role"`
	Bus     string   `json:"bus"`
	Sources []string `json:"sources"`
	Drift   string   `json:"drift"`
}

// PublishPolicyName is different for each role, because a role can have several sources.
func PublishPolicyName(deployment, role string) string {
	return busker.Name(deployment, 128, "publish", LastPart(role))
}

func (h PublishPolicyHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	var found []types.Policy
	pages := iam.NewListPoliciesPaginator(h.IAM, &iam.ListPoliciesInput{Scope: types.PolicyScopeTypeLocal, PathPrefix: aws.String(h.IAMPath())})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		found = append(found, page.Policies...)
	}
	return kit.Each(ctx, found, h.describe)
}

func (h PublishPolicyHandler) describe(ctx context.Context, p types.Policy) (*busker.Resource, error) {
	policy, err := h.IAM.GetPolicy(ctx, &iam.GetPolicyInput{PolicyArn: p.Arn}) // the list leaves out tags
	if err != nil {
		return nil, Gone(err)
	}
	if _, err := h.Labels("publish-policy", *p.PolicyName, IAMTags(policy.Policy.Tags)); err != nil {
		return nil, err
	}
	version, err := h.IAM.GetPolicyVersion(ctx, &iam.GetPolicyVersionInput{PolicyArn: p.Arn, VersionId: policy.Policy.DefaultVersionId})
	if err != nil {
		return nil, Gone(err)
	}
	doc, err := url.QueryUnescape(aws.ToString(version.PolicyVersion.Document))
	if err != nil {
		return nil, err
	}
	roles, err := h.attached(ctx, *p.Arn)
	if err != nil {
		return nil, err
	}
	var spec PublishPolicySpec
	spec.Bus, spec.Sources = h.Read(ReadDocument(doc))
	if len(roles) > 0 {
		role, err := h.IAM.GetRole(ctx, &iam.GetRoleInput{RoleName: &roles[0]})
		if err != nil {
			return nil, err
		}
		spec.Role = *role.Role.Arn
	}
	spec.Drift = kit.Drift(map[string]bool{
		"other roles": len(roles) < 2,
		"permissions": SameJSON(doc, h.Document(spec.Bus, spec.Sources)),
	})
	r := kit.Resource("publish-policy", *p.PolicyName, spec)
	return &r, nil
}

func (h PublishPolicyHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[PublishPolicySpec](desired)
	if err != nil {
		return err
	}
	out, err := h.IAM.CreatePolicy(ctx, &iam.CreatePolicyInput{
		PolicyName: &desired.Name, Path: aws.String(h.IAMPath()), Tags: ToIAMTags(h.Tags(nil)),
		PolicyDocument: aws.String(h.Document(spec.Bus, spec.Sources)),
	})
	if err != nil {
		return err
	}
	_, err = h.IAM.AttachRolePolicy(ctx, &iam.AttachRolePolicyInput{RoleName: aws.String(LastPart(spec.Role)), PolicyArn: out.Policy.Arn})
	return err
}

func (h PublishPolicyHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[PublishPolicySpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[PublishPolicySpec](desired)
	if err != nil {
		return err
	}
	arn := h.IAMARN("policy", desired.Name)
	if was.Bus != want.Bus || !slices.Equal(was.Sources, want.Sources) || strings.Contains(was.Drift, "permissions") {
		// IAM keeps five versions of a policy and refuses a sixth.
		if err := h.dropVersions(ctx, arn, 4); err != nil {
			return err
		}
		if _, err := h.IAM.CreatePolicyVersion(ctx, &iam.CreatePolicyVersionInput{
			PolicyArn: &arn, SetAsDefault: true, PolicyDocument: aws.String(h.Document(want.Bus, want.Sources)),
		}); err != nil {
			return err
		}
	}
	roles, err := h.attached(ctx, arn)
	if err != nil {
		return err
	}
	name := LastPart(want.Role)
	if !slices.Contains(roles, name) {
		if _, err := h.IAM.AttachRolePolicy(ctx, &iam.AttachRolePolicyInput{RoleName: &name, PolicyArn: &arn}); err != nil {
			return err
		}
	}
	return h.detach(ctx, arn, slices.DeleteFunc(roles, func(r string) bool { return r == name }))
}

func (h PublishPolicyHandler) Delete(ctx context.Context, live busker.Resource) error {
	arn := h.IAMARN("policy", live.Name)
	roles, err := h.attached(ctx, arn)
	if err != nil {
		return Gone(err)
	}
	if err := h.detach(ctx, arn, roles); err != nil {
		return err
	}
	if err := h.dropVersions(ctx, arn, 1); err != nil {
		return err
	}
	_, err = h.IAM.DeletePolicy(ctx, &iam.DeletePolicyInput{PolicyArn: &arn})
	return Gone(err)
}

// attached lists the names of roles the policy is attached to.
func (h PublishPolicyHandler) attached(ctx context.Context, arn string) ([]string, error) {
	var out []string
	pages := iam.NewListEntitiesForPolicyPaginator(h.IAM, &iam.ListEntitiesForPolicyInput{PolicyArn: &arn, EntityFilter: types.EntityTypeRole})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, r := range page.PolicyRoles {
			out = append(out, *r.RoleName)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (h PublishPolicyHandler) detach(ctx context.Context, arn string, roles []string) error {
	for _, r := range roles {
		if _, err := h.IAM.DetachRolePolicy(ctx, &iam.DetachRolePolicyInput{RoleName: &r, PolicyArn: &arn}); Gone(err) != nil {
			return err
		}
	}
	return nil
}

// dropVersions deletes the oldest versions until keep are left. It never deletes the one in use.
func (h PublishPolicyHandler) dropVersions(ctx context.Context, arn string, keep int) error {
	out, err := h.IAM.ListPolicyVersions(ctx, &iam.ListPolicyVersionsInput{PolicyArn: &arn}) // at most five, so one page
	if err != nil {
		return Gone(err)
	}
	slices.SortFunc(out.Versions, func(a, b types.PolicyVersion) int { return a.CreateDate.Compare(*b.CreateDate) })
	left := len(out.Versions)
	for _, v := range out.Versions {
		if left <= keep {
			break
		}
		if v.IsDefaultVersion {
			continue
		}
		if _, err := h.IAM.DeletePolicyVersion(ctx, &iam.DeletePolicyVersionInput{PolicyArn: &arn, VersionId: v.VersionId}); Gone(err) != nil {
			return err
		}
		left--
	}
	return nil
}
