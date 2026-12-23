package awssqs

import (
	"context"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
)

func init() { busker.RegisterSender("aws-sqs", sender{}) }

// client is made once, on first use, so that every delivery shares its connections.
var client = sync.OnceValues(func() (*sqs.Client, error) {
	cfg, err := config.LoadDefaultConfig(context.Background())
	return sqs.NewFromConfig(cfg), err
})

type sender struct{}

func (sender) Send(ctx context.Context, to busker.Endpoint, _ string, m busker.Message) error {
	c, err := client()
	if err != nil {
		return err
	}
	return awskit.SendTo(ctx, c, to.Address, input(m))
}

func input(m busker.Message) *sqs.SendMessageInput {
	in := &sqs.SendMessageInput{MessageBody: aws.String(string(m.Body))}
	if m.Group != "" { // only a FIFO queue takes these
		in.MessageGroupId, in.MessageDeduplicationId = aws.String(awskit.SafeID(m.Group)), aws.String(awskit.SafeID(m.ID))
	}
	return in
}
