package cli

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/compile"
	"github.com/henryupton/busker/internal/config"
)

func checkCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "check <directory>",
		Short: "Check a broker directory without calling a cloud",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, b, err := load(args[0])
			if err != nil {
				return err
			}
			files := 1 + len(b.Sources) + len(b.Destinations) + len(b.Routes)
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "ok: %d files\n", files)
			return err
		},
	}
}

// load reads and checks a broker directory. The error has one line per problem.
func load(dir string) (config.Dir, busker.Broker, error) {
	d, errs := config.Load(dir)
	if len(errs) > 0 {
		return d, busker.Broker{}, errors.Join(errs...)
	}
	b, errs := compile.Compile(d)
	return d, b, errors.Join(errs...)
}
