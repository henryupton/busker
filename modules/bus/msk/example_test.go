package msk_test

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/bus/msk"
)

func ExampleNewPublisher() {
	publish := func(ctx context.Context, brokers string) error {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return err
		}
		publisher := msk.NewPublisher(cfg, brokers, "prod")
		defer publisher.Close()

		event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
		if err != nil {
			return err
		}
		return publisher.Publish(ctx, event)
	}
	if err := publish(context.Background(), "b-1.events.example.com:9098,b-2.events.example.com:9098"); err != nil {
		fmt.Println(err)
	}
}
