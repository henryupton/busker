package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/engine"
	"github.com/henryupton/busker/internal/worker"
)

func planCommand() *cobra.Command {
	var workerFile string
	cmd := &cobra.Command{
		Use:   "plan <directory>",
		Short: "Show what apply would change",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, _, err := plan(cmd, args[0], false, workers(workerFile))
			return err
		},
	}
	workerFlag(cmd, &workerFile)
	return cmd
}

func workerFlag(cmd *cobra.Command, file *string) {
	cmd.Flags().StringVar(file, "worker-binary", "", "a Linux build of this busker, for a bus that needs one to deliver events")
}

func applyCommand() *cobra.Command {
	return changing(&cobra.Command{Use: "apply <directory>", Short: "Make the cloud match the directory"}, false)
}

func destroyCommand() *cobra.Command {
	return changing(&cobra.Command{Use: "destroy <directory>", Short: "Remove everything the directory's deployment owns"}, true)
}

// changing adds the arguments and behaviour that apply and destroy share.
func changing(cmd *cobra.Command, teardown bool) *cobra.Command {
	var yes, allowDataLoss bool
	var workerFile string
	if !teardown {
		workerFlag(cmd, &workerFile)
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "don't ask before applying")
	cmd.Flags().BoolVar(&allowDataLoss, "allow-data-loss", false, "allow removing resources that hold events")
	cmd.Args = cobra.ExactArgs(1)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		find := workers(workerFile)
		b, steps, err := plan(cmd, args[0], teardown, find)
		if err != nil {
			return err
		}
		changes := engine.Changes(steps)
		if len(changes) == 0 {
			return nil
		}
		if !allowDataLoss {
			if err := engine.CheckDataLoss(steps); err != nil {
				return err
			}
		}
		if !yes {
			if err := confirm(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout()); err != nil {
				return err
			}
		}
		if b.Worker.Version != "" {
			if b.Worker, err = find.Fetch(cmd.Context(), b.Worker); err != nil {
				return err
			}
		}
		if err := engine.Apply(cmd.Context(), b, steps, allowDataLoss); err != nil {
			var partial *busker.ApplyError
			if errors.As(err, &partial) && len(partial.Done) > 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "\nStopped partway. These were applied, and running it again carries on from here:\n%s", lines(partial.Done))
			}
			return err
		}
		noun := "changes"
		if len(changes) == 1 {
			noun = "change"
		}
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Applied %d %s.\n", len(changes), noun); err != nil || teardown {
			return err
		}
		report, err := engine.Report(cmd.Context(), b, steps)
		if err != nil {
			return err
		}
		_, err = fmt.Fprint(cmd.OutOrStdout(), report)
		return err
	}
	return cmd
}

// plan checks the directory, works out the changes and prints them.
func plan(cmd *cobra.Command, dir string, teardown bool, find worker.Finder) (busker.Broker, []engine.Step, error) {
	_, b, err := load(dir)
	if err != nil {
		return b, nil, err
	}
	b.Teardown = teardown
	bus, _ := busker.LookupBus(b.Bus.Driver) // load has checked it exists
	if _, ok := bus.(busker.Consumer); ok && !teardown {
		if b.Worker, err = find.Find(); err != nil {
			return b, nil, err
		}
	}
	steps, err := engine.Plan(cmd.Context(), b)
	if err != nil {
		return b, nil, err
	}
	_, err = fmt.Fprint(cmd.OutOrStdout(), render(engine.Changes(steps)))
	return b, steps, err
}

var errNoAnswer = errors.New("nobody answered, so nothing was applied. Pass --yes to skip the question")

// confirm returns nil only if someone answers yes.
func confirm(ctx context.Context, in io.Reader, out io.Writer) error {
	if f, ok := in.(*os.File); ok {
		if info, err := f.Stat(); err != nil || info.Mode()&os.ModeCharDevice == 0 {
			return errNoAnswer // input is a pipe or a file, so there's no one to ask
		}
	}
	if _, err := fmt.Fprint(out, "Apply these changes? [y/N] "); err != nil {
		return err
	}
	answer := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(in).ReadString('\n')
		answer <- line
	}()
	select {
	case <-ctx.Done():
		return errors.New("interrupted, so nothing was applied")
	case line := <-answer:
		switch strings.ToLower(strings.TrimSpace(line)) {
		case "y", "yes":
			return nil
		}
		if line == "" {
			return errNoAnswer
		}
		return errors.New("nothing applied")
	}
}
