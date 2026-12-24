package awskit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// SQS allows only these characters in a message group or a deduplication ID, and 128 of them.
var idPattern = regexp.MustCompile("^[!-~]{1,128}$")

// SafeID returns id if SQS and EventBridge would accept it, and a hash of it if not.
func SafeID(id string) string {
	if idPattern.MatchString(id) {
		return id
	}
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}

// SendTo works out a queue's URL from its ARN, which saves needing permission to look it up,
// and points the client at the queue's Region.
func SendTo(ctx context.Context, client *sqs.Client, queueARN string, in *sqs.SendMessageInput) error {
	region := ARNField(queueARN, 3)
	end, err := sqs.NewDefaultEndpointResolverV2().ResolveEndpoint(ctx, sqs.EndpointParameters{Region: &region})
	if err != nil {
		return err
	}
	url := end.URI.JoinPath(ARNField(queueARN, 4), ARNField(queueARN, 5)).String()
	body := notInSQS.Replace(*in.MessageBody)
	in.QueueUrl, in.MessageBody = &url, &body
	_, err = client.SendMessage(ctx, in, func(o *sqs.Options) { o.Region = region })
	return err
}

// SQS refuses these two characters. A JSON string can hold them escaped instead.
var notInSQS = strings.NewReplacer("\uFFFE", `\ufffe`, "\uFFFF", `\uffff`)

// SendBody sends a plain message to any queue.
func SendBody(client *sqs.Client) func(ctx context.Context, queueARN, body string) error {
	return func(ctx context.Context, queueARN, body string) error {
		return SendTo(ctx, client, queueARN, &sqs.SendMessageInput{MessageBody: &body})
	}
}
