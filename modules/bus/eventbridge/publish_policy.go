package eventbridge

import (
	"context"
	"net/url"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/iam/types"

	"github.com/henryupton/busker"
)

// publishPolicyHandler grants publish rights with a managed policy attached to the role.
// An inline policy would be simpler, but AWS can't search for those.
type publishPolicyHandler struct{ *session }

func (h publishPolicyHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	var found []types.Policy
	pages := iam.NewListPoliciesPaginator(h.iam, &iam.ListPoliciesInput{Scope: types.PolicyScopeTypeLocal, PathPrefix: aws.String(h.iamPath())})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		found = append(found, page.Policies...)
	}
	return each(ctx, found, h.describe)
}

func (h publishPolicyHandler) describe(ctx context.Context, p types.Policy) (*busker.Resource, error) {
	policy, err := h.iam.GetPolicy(ctx, &iam.GetPolicyInput{PolicyArn: p.Arn}) // the list leaves out tags
	if err != nil {
		return nil, gone(err)
	}
	if _, err := h.labels("publish-policy", *p.PolicyName, iamTags(policy.Policy.Tags)); err != nil {
		return nil, err
	}
	version, err := h.iam.GetPolicyVersion(ctx, &iam.GetPolicyVersionInput{PolicyArn: p.Arn, VersionId: policy.Policy.DefaultVersionId})
	if err != nil {
		return nil, gone(err)
	}
	doc, err := url.QueryUnescape(aws.ToString(version.PolicyVersion.Document))
	if err != nil {
		return nil, err
	}
	roles, err := h.attached(ctx, *p.Arn)
	if err != nil {
		return nil, err
	}
	var spec publishPolicySpec
	if s := readDocument(doc); len(s) > 0 {
		spec.Bus, spec.Sources = busInPattern(s[0].Resource), sourcesIn(s[0])
	}
	if len(roles) > 0 {
		role, err := h.iam.GetRole(ctx, &iam.GetRoleInput{RoleName: &roles[0]})
		if err != nil {
			return nil, err
		}
		spec.Role = *role.Role.Arn
	}
	spec.Drift = drift(map[string]bool{
		"other roles": len(roles) < 2,
		"permissions": sameJSON(doc, publishDocument(h.busPattern(spec.Bus), spec.Sources)),
	})
	r := resource("publish-policy", *p.PolicyName, spec)
	return &r, nil
}

func (h publishPolicyHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := specOf[publishPolicySpec](desired)
	if err != nil {
		return err
	}
	out, err := h.iam.CreatePolicy(ctx, &iam.CreatePolicyInput{
		PolicyName: &desired.Name, Path: aws.String(h.iamPath()), Tags: toIAMTags(h.tags(nil)),
		PolicyDocument: aws.String(publishDocument(h.busPattern(spec.Bus), spec.Sources)),
	})
	if err != nil {
		return err
	}
	_, err = h.iam.AttachRolePolicy(ctx, &iam.AttachRolePolicyInput{RoleName: aws.String(lastPart(spec.Role)), PolicyArn: out.Policy.Arn})
	return err
}

func (h publishPolicyHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := specOf[publishPolicySpec](live)
	if err != nil {
		return err
	}
	want, err := specOf[publishPolicySpec](desired)
	if err != nil {
		return err
	}
	arn := h.iamARN("policy", desired.Name)
	if was.Bus != want.Bus || !slices.Equal(was.Sources, want.Sources) || strings.Contains(was.Drift, "permissions") {
		// IAM keeps five versions of a policy and refuses a sixth.
		if err := h.dropVersions(ctx, arn, 4); err != nil {
			return err
		}
		if _, err := h.iam.CreatePolicyVersion(ctx, &iam.CreatePolicyVersionInput{
			PolicyArn: &arn, SetAsDefault: true, PolicyDocument: aws.String(publishDocument(h.busPattern(want.Bus), want.Sources)),
		}); err != nil {
			return err
		}
	}
	roles, err := h.attached(ctx, arn)
	if err != nil {
		return err
	}
	name := lastPart(want.Role)
	if !slices.Contains(roles, name) {
		if _, err := h.iam.AttachRolePolicy(ctx, &iam.AttachRolePolicyInput{RoleName: &name, PolicyArn: &arn}); err != nil {
			return err
		}
	}
	return h.detach(ctx, arn, slices.DeleteFunc(roles, func(r string) bool { return r == name }))
}

func (h publishPolicyHandler) Delete(ctx context.Context, live busker.Resource) error {
	arn := h.iamARN("policy", live.Name)
	roles, err := h.attached(ctx, arn)
	if err != nil {
		return gone(err)
	}
	if err := h.detach(ctx, arn, roles); err != nil {
		return err
	}
	if err := h.dropVersions(ctx, arn, 1); err != nil {
		return err
	}
	_, err = h.iam.DeletePolicy(ctx, &iam.DeletePolicyInput{PolicyArn: &arn})
	return gone(err)
}

// attached lists the names of roles the policy is attached to.
func (h publishPolicyHandler) attached(ctx context.Context, arn string) ([]string, error) {
	var out []string
	pages := iam.NewListEntitiesForPolicyPaginator(h.iam, &iam.ListEntitiesForPolicyInput{PolicyArn: &arn, EntityFilter: types.EntityTypeRole})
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

func (h publishPolicyHandler) detach(ctx context.Context, arn string, roles []string) error {
	for _, r := range roles {
		if _, err := h.iam.DetachRolePolicy(ctx, &iam.DetachRolePolicyInput{RoleName: &r, PolicyArn: &arn}); gone(err) != nil {
			return err
		}
	}
	return nil
}

// dropVersions deletes the oldest versions until keep are left. It never deletes the one in use.
func (h publishPolicyHandler) dropVersions(ctx context.Context, arn string, keep int) error {
	out, err := h.iam.ListPolicyVersions(ctx, &iam.ListPolicyVersionsInput{PolicyArn: &arn}) // at most five, so one page
	if err != nil {
		return gone(err)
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
		if _, err := h.iam.DeletePolicyVersion(ctx, &iam.DeletePolicyVersionInput{PolicyArn: &arn, VersionId: v.VersionId}); gone(err) != nil {
			return err
		}
		left--
	}
	return nil
}

// busPattern matches a bus by name, whatever its generated ID.
func (s *session) busPattern(name string) string { return s.arn("events", "event-busv2/"+name+"/*") }

// busInPattern undoes busPattern.
func busInPattern(pattern string) string {
	_, rest, _ := strings.Cut(pattern, "event-busv2/")
	return strings.TrimSuffix(rest, "/*")
}

func iamTags(tags []types.Tag) map[string]string {
	out := map[string]string{}
	for _, t := range tags {
		out[*t.Key] = *t.Value
	}
	return out
}

func toIAMTags(tags map[string]string) []types.Tag {
	var out []types.Tag
	for k, v := range tags {
		out = append(out, types.Tag{Key: &k, Value: &v})
	}
	return out
}
