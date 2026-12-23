package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/henryupton/busker/internal/topology"
)

func topologyCommand() *cobra.Command {
	var out string
	cmd := &cobra.Command{
		Use:   "topology <directory>",
		Short: "Draw the sources, destinations and subscriptions as a web page",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			d, b, err := load(args[0])
			if err != nil {
				return err
			}
			page, err := topology.Render(topology.Build(d, b))
			if err != nil {
				return err
			}
			if err := os.WriteFile(out, []byte(page), 0o644); err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s.\n", out)
			return err
		},
	}
	cmd.Flags().StringVar(&out, "out", "topology.html", "the file to write")
	return cmd
}
