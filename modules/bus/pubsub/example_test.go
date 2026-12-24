package pubsub_test

import (
	"context"
	"fmt"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/bus/pubsub"
)

func ExampleNewPublisher() {
	publish := func(ctx context.Context) error {
		publisher, err := pubsub.NewPublisher(ctx, "my-project", "us-central1", "prod")
		if err != nil {
			return err
		}
		event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
		if err != nil {
			return err
		}
		return publisher.Publish(ctx, event)
	}
	if err := publish(context.Background()); err != nil {
		fmt.Println(err)
	}
}
