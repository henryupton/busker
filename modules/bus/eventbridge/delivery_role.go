package eventbridge

import (
	"context"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/iam/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// deliveryRoleHandler manages the roles EventBridge uses to deliver.
type deliveryRoleHandler struct{ *session }

const deliverPolicy = "deliver"

func (h deliveryRoleHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	var found []types.Role
	pages := iam.NewListRolesPaginator(h.iam, &iam.ListRolesInput{PathPrefix: aws.String(h.IAMPath())})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		found = append(found, page.Roles...)
	}
	return kit.Each(ctx, found, h.describe)
}

func (h deliveryRoleHandler) describe(ctx context.Context, r types.Role) (*busker.Resource, error) {
	role, err := h.iam.GetRole(ctx, &iam.GetRoleInput{RoleName: r.RoleName}) // the list leaves out tags
	if err != nil {
		return nil, awskit.Gone(err)
	}
	if _, err := h.Labels("delivery-role", *r.RoleName, awskit.IAMTags(role.Role.Tags)); err != nil {
		return nil, err
	}
	trust, err := url.QueryUnescape(aws.ToString(role.Role.AssumeRolePolicyDocument))
	if err != nil {
		return nil, err
	}
	var doc string
	policy, err := h.iam.GetRolePolicy(ctx, &iam.GetRolePolicyInput{RoleName: r.RoleName, PolicyName: aws.String(deliverPolicy)})
	if awskit.Gone(err) != nil {
		return nil, err
	}
	if err == nil {
		if doc, err = url.QueryUnescape(aws.ToString(policy.PolicyDocument)); err != nil {
			return nil, err
		}
	}
	spec := h.parse(doc)
	spec.Drift = kit.Drift(map[string]bool{
		"permissions": awskit.SameJSON(doc, h.document(spec)),
		"trust":       awskit.SameJSON(trust, trustDocument),
	})
	out := kit.Resource("delivery-role", *r.RoleName, spec)
	return &out, nil
}

func (h deliveryRoleHandler) document(spec deliveryRoleSpec) string {
	target := spec.Target
	if spec.Port == "http" {
		target = h.ARN("events", "api-destination/"+spec.Target+"/*")
	}
	return deliverDocument(spec.Port, target, h.ARN("sqs", spec.DeadLetter))
}

// parse undoes document.
func (h deliveryRoleHandler) parse(doc string) deliveryRoleSpec {
	s := awskit.ReadDocument(doc)
	if len(s) != 2 {
		return deliveryRoleSpec{}
	}
	target, _ := s[0].Resource.(string)
	deadLetter, _ := s[1].Resource.(string)
	spec := deliveryRoleSpec{Port: "aws-sqs", Target: target, DeadLetter: awskit.ARNField(deadLetter, 5)}
	if s[0].Action == "events:InvokeApiDestination" {
		spec.Port, spec.Target = "http", nameInARN(target)
	}
	return spec
}

func (h deliveryRoleHandler) Create(ctx context.Context, desired busker.Resource) error {
	if _, err := h.iam.CreateRole(ctx, &iam.CreateRoleInput{
		RoleName: &desired.Name, Path: aws.String(h.IAMPath()), AssumeRolePolicyDocument: &trustDocument, Tags: awskit.ToIAMTags(h.Tags(nil)),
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
	spec, err := kit.SpecOf[deliveryRoleSpec](desired)
	if err != nil {
		return err
	}
	_, err = h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &desired.Name, PolicyName: aws.String(deliverPolicy), PolicyDocument: aws.String(h.document(spec))})
	h.roleReady = time.Now().Add(iamDelay)
	return err
}

func (h deliveryRoleHandler) Delete(ctx context.Context, live busker.Resource) error {
	if _, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &live.Name, PolicyName: aws.String(deliverPolicy)}); awskit.Gone(err) != nil {
		return err
	}
	_, err := h.iam.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &live.Name})
	return awskit.Gone(err)
}
