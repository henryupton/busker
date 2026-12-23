// Package awsiam lets an AWS IAM role publish as a source.
package awsiam

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/henryupton/busker"
)

func init() { busker.RegisterSource("aws-iam", Source{}) }

type Source struct{}

type Config struct {
	RoleARN string `json:"role_arn" jsonschema_description:"The ARN of the IAM role that publishes as this source."`
}

// Wildcards are left out, because they'd let other roles publish as this source.
var roleARN = regexp.MustCompile(`^arn:aws[a-z-]*:iam::[0-9]{12}:role/([!-)+->@-~]+/)?[\w+=,.@-]+$`)

func (c Config) Validate() error {
	if c.RoleARN == "" {
		return errors.New("role_arn is required")
	}
	if !roleARN.MatchString(c.RoleARN) {
		return fmt.Errorf("role_arn %q isn't an IAM role ARN", c.RoleARN)
	}
	return nil
}

func (Source) Describe() busker.Description { return busker.Description{Config: Config{}} }

func (Source) Principal(s busker.Source) (busker.Principal, error) {
	c, err := busker.DecodeWith[Config](s.With)
	return busker.Principal{Kind: "aws-iam", ID: c.RoleARN}, err
}
