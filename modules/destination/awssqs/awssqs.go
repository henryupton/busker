// Package awssqs sends events to an Amazon SQS queue you already have.
package awssqs

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/henryupton/busker"
)

func init() { busker.RegisterDestination("aws-sqs", Destination{}) }

type Destination struct{}

type Config struct {
	ARN string `json:"arn" jsonschema_description:"The ARN of a queue you already have."`
}

var queueARN = regexp.MustCompile(`^arn:aws[a-z-]*:sqs:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]+(\.fifo)?$`)

func (c Config) Validate() error {
	if c.ARN == "" {
		return errors.New("arn is required")
	}
	if !queueARN.MatchString(c.ARN) {
		return fmt.Errorf("arn %q isn't an SQS queue ARN", c.ARN)
	}
	return nil
}

func (Destination) Describe() busker.Description { return busker.Description{Config: Config{}} }

func (Destination) Endpoint(d busker.Destination) (busker.Endpoint, error) {
	c, err := busker.DecodeWith[Config](d.With)
	return busker.Endpoint{Port: "aws-sqs", Address: c.ARN}, err
}
