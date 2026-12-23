package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/henryupton/busker"
)

func publishCommand() *cobra.Command {
	var source, eventType, subject, data string
	cmd := &cobra.Command{
		Use:   "publish <directory>",
		Short: "Publish one event, for testing",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, b, err := load(args[0])
			if err != nil {
				return err
			}
			if err := canPublish(b, source, eventType); err != nil {
				return err
			}
			body, err := readData(data)
			if err != nil {
				return err
			}
			e, err := busker.NewEvent(source, eventType, subject, body)
			if err != nil {
				return err
			}
			bus, _ := busker.LookupBus(b.Bus.Driver) // load has checked it exists
			p, err := bus.Publisher(cmd.Context(), b.Bus)
			if err != nil {
				return err
			}
			if err := p.Publish(cmd.Context(), e); err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Published event %s.\n", e.ID)
			return err
		},
	}
	cmd.Flags().StringVar(&source, "source", "", "the source's name")
	cmd.Flags().StringVar(&eventType, "type", "", "one of the source's event types")
	cmd.Flags().StringVar(&subject, "subject", "", "what the event is about, such as an invoice ID")
	cmd.Flags().StringVar(&data, "data", "{}", "the event's data as JSON, or @file to read it from a file")
	for _, name := range []string{"source", "type", "subject"} {
		if err := cmd.MarkFlagRequired(name); err != nil {
			panic(err) // only if the flag doesn't exist
		}
	}
	return cmd
}

func canPublish(b busker.Broker, source, eventType string) error {
	i := slices.IndexFunc(b.Sources, func(s busker.Source) bool { return s.Name == source })
	switch {
	case i < 0:
		return fmt.Errorf("source %q has no file in sources/", source)
	case !b.Sources[i].Enabled:
		return fmt.Errorf("source %q is turned off", source)
	case !slices.Contains(b.Sources[i].Events, eventType):
		return fmt.Errorf("source %q doesn't declare event %q", source, eventType)
	}
	return nil
}

func readData(data string) (json.RawMessage, error) {
	raw := []byte(data)
	if name, ok := strings.CutPrefix(data, "@"); ok {
		var err error
		if raw, err = os.ReadFile(name); err != nil {
			return nil, err
		}
	}
	if !json.Valid(raw) {
		return nil, errors.New("--data isn't valid JSON")
	}
	return raw, nil
}
