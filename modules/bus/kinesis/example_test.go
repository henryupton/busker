package kinesis_test

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/bus/kinesis"
)

func ExampleNewPublisher() {
	publish := func(ctx context.Context) error {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return err
		}
		event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
		if err != nil {
			return err
		}
		return kinesis.NewPublisher(cfg, "111111111111", "prod").Publish(ctx, event)
	}
	if err := publish(context.Background()); err != nil {
		fmt.Println(err)
	}
}
