package eventbridge

import (
	"context"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/iam/types"

	"github.com/henryupton/busker"
)

// deliveryRoleHandler manages the roles EventBridge uses to deliver.
type deliveryRoleHandler struct{ *session }

const deliverPolicy = "deliver"

func (h deliveryRoleHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	var found []types.Role
	pages := iam.NewListRolesPaginator(h.iam, &iam.ListRolesInput{PathPrefix: aws.String(h.iamPath())})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		found = append(found, page.Roles...)
	}
	return each(ctx, found, h.describe)
}

func (h deliveryRoleHandler) describe(ctx context.Context, r types.Role) (*busker.Resource, error) {
	role, err := h.iam.GetRole(ctx, &iam.GetRoleInput{RoleName: r.RoleName}) // the list leaves out tags
	if err != nil {
		return nil, gone(err)
	}
	if _, err := h.labels("delivery-role", *r.RoleName, iamTags(role.Role.Tags)); err != nil {
		return nil, err
	}
	trust, err := url.QueryUnescape(aws.ToString(role.Role.AssumeRolePolicyDocument))
	if err != nil {
		return nil, err
	}
	var doc string
	policy, err := h.iam.GetRolePolicy(ctx, &iam.GetRolePolicyInput{RoleName: r.RoleName, PolicyName: aws.String(deliverPolicy)})
	if gone(err) != nil {
		return nil, err
	}
	if err == nil {
		if doc, err = url.QueryUnescape(aws.ToString(policy.PolicyDocument)); err != nil {
			return nil, err
		}
	}
	spec := h.parse(doc)
	spec.Drift = drift(map[string]bool{
		"permissions": sameJSON(doc, h.document(spec)),
		"trust":       sameJSON(trust, trustDocument),
	})
	out := resource("delivery-role", *r.RoleName, spec)
	return &out, nil
}

func (h deliveryRoleHandler) document(spec deliveryRoleSpec) string {
	target := spec.Target
	if spec.Port == "http" {
		target = h.arn("events", "api-destination/"+spec.Target+"/*")
	}
	return deliverDocument(spec.Port, target, h.arn("sqs", spec.DeadLetter))
}

// parse undoes document.
func (h deliveryRoleHandler) parse(doc string) deliveryRoleSpec {
	s := readDocument(doc)
	if len(s) != 2 {
		return deliveryRoleSpec{}
	}
	spec := deliveryRoleSpec{Port: "aws-sqs", Target: s[0].Resource, DeadLetter: arnField(s[1].Resource, 5)}
	if s[0].Action == "events:InvokeApiDestination" {
		spec.Port, spec.Target = "http", nameInARN(s[0].Resource)
	}
	return spec
}

func (h deliveryRoleHandler) Create(ctx context.Context, desired busker.Resource) error {
	if _, err := h.iam.CreateRole(ctx, &iam.CreateRoleInput{
		RoleName: &desired.Name, Path: aws.String(h.iamPath()), AssumeRolePolicyDocument: &trustDocument, Tags: toIAMTags(h.tags(nil)),
		Description: aws.String("Lets EventBridge deliver events for busker"),
	}); err != nil {
		return err
	}
	return h.put(ctx, desired)
}

func (h deliveryRoleHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	if _, err := h.iam.UpdateAssumeRolePolicy(ctx, &iam.UpdateAssumeRolePolicyInput{RoleName: &desired.Name, PolicyDocument: &trustDocument}); err != nil {
		return err
	}
	return h.put(ctx, desired)
}

// iamDelay is how long to give IAM to spread a new role. EventBridge can't use the role
// before then, and each failed delivery uses up one of the event's attempts.
const iamDelay = 15 * time.Second

func (h deliveryRoleHandler) put(ctx context.Context, desired busker.Resource) error {
	spec, err := specOf[deliveryRoleSpec](desired)
	if err != nil {
		return err
	}
	_, err = h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &desired.Name, PolicyName: aws.String(deliverPolicy), PolicyDocument: aws.String(h.document(spec))})
	h.roleReady = time.Now().Add(iamDelay)
	return err
}

func (h deliveryRoleHandler) Delete(ctx context.Context, live busker.Resource) error {
	if _, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &live.Name, PolicyName: aws.String(deliverPolicy)}); gone(err) != nil {
		return err
	}
	_, err := h.iam.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &live.Name})
	return gone(err)
}
