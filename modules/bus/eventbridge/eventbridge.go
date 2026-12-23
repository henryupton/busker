// Package eventbridge brokers events with an Amazon EventBridge Custom Event Bus.
package eventbridge

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/henryupton/busker"
)

type Bus struct{}

// Config names the account so that check works offline and plan can refuse the wrong credentials.
type Config struct {
	Region    string `json:"region"`
	AccountID string `json:"account_id"`
}

var (
	regionPattern  = regexp.MustCompile(`^[a-z]{2}(-[a-z]+)+-[0-9]+$`)
	accountPattern = regexp.MustCompile(`^[0-9]{12}$`)
)

func (c Config) Validate() error {
	switch {
	case c.Region == "":
		return errors.New("region is required")
	case !regionPattern.MatchString(c.Region):
		return fmt.Errorf("region %q isn't an AWS Region", c.Region)
	case c.AccountID == "":
		return errors.New("account_id is required")
	case !accountPattern.MatchString(c.AccountID):
		return errors.New("account_id must be 12 digits, in quotes") // unquoted, YAML drops a leading zero
	}
	return nil
}

func (Bus) Describe() busker.Description {
	return busker.Description{
		Config:       Config{},
		Capabilities: []string{"ordering", "rate-limit"},
		Principals:   []string{"aws-iam"},
		Ports:        []string{"http", "aws-sqs"},
	}
}
