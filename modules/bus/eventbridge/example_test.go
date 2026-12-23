package eventbridge_test

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/bus/eventbridge"
)

func ExampleNewPublisher() {
	publish := func(ctx context.Context, busARN string) error {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return err
		}
		event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
		if err != nil {
			return err
		}
		return eventbridge.NewPublisher(cfg, busARN).Publish(ctx, event)
	}
	if err := publish(context.Background(), "the ARN that busker apply prints"); err != nil {
		fmt.Println(err)
	}
}
