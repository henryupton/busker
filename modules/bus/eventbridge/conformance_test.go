//go:build live

package eventbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/conformance"
	"github.com/henryupton/busker/modules/internal/awstest"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, newHarness(t))
}

// harness adds to awstest.Sink what's particular to EventBridge.
type harness struct {
	*awstest.Sink
	module Bus
	arn    string
}

func newHarness(t *testing.T) *harness {
	f, module := setUp(t)
	h := &harness{Sink: awstest.NewSink(t, f), module: module}
	t.Cleanup(func() { awstest.Destroy(t, module, h.Broker()) }) // in case the suite stopped early
	return h
}

func (h *harness) Module() busker.BusModule { return h.module }

func (h *harness) busARN(ctx context.Context) (string, error) {
	var err error
	if h.arn == "" {
		h.arn, err = findBus(ctx, eventbridgev2.NewFromConfig(h.Config), h.Account, busker.Name(h.Deployment, 256, "bus"))
	}
	return h.arn, err
}

func (h *harness) PublishAs(ctx context.Context, source string, e busker.Event) error {
	arn, err := h.busARN(ctx)
	if err != nil {
		return err
	}
	return NewPublisher(h.As(source), arn).Publish(ctx, e)
}

func (h *harness) Forge(ctx context.Context, source string, e busker.Event) error {
	arn, err := h.busARN(ctx)
	if err != nil {
		return err
	}
	in, err := entry(e)
	if err != nil {
		return err
	}
	in.Metadata["ce-source"] = source
	out, err := eventbridgev2.NewFromConfig(h.As(source)).PutRawEvents(ctx, &eventbridgev2.PutRawEventsInput{EventBusArn: &arn, Entries: []types.PutRawEventsRequestEntry{in}})
	if err == nil && out.FailedEntryCount > 0 {
		err = fmt.Errorf("%s: %s", *out.Entries[0].ErrorCode, *out.Entries[0].ErrorMessage)
	}
	return err
}

func (h *harness) DeadLetters(ctx context.Context, route string) ([]conformance.DeadLetter, error) {
	bodies, err := h.Drain(ctx, busker.Name(h.Deployment, 75, route, "dead"))
	var out []conformance.DeadLetter
	for _, b := range bodies {
		var record struct {
			RetryAttempts  int
			FailedMessages []struct{ DeduplicationID string }
		}
		if err := json.Unmarshal([]byte(b), &record); err != nil {
			return nil, err
		}
		for _, m := range record.FailedMessages {
			_, id, _ := strings.Cut(m.DeduplicationID, "/")
			out = append(out, conformance.DeadLetter{EventID: id, Attempts: record.RetryAttempts + 1})
		}
	}
	return out, err
}
