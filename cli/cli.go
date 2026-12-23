// Package cli is the busker command line. A custom build imports its modules and calls Main.
package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

// Version is set when a release is built.
var Version = "dev"

// Main runs the command line and exits.
func Main() {
	if err := root().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func root() *cobra.Command {
	cmd := &cobra.Command{
		Use:           "busker",
		Short:         "Declare who publishes events, where they can go, and which go where",
		Version:       Version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	cmd.SetVersionTemplate("busker {{.Version}}\n")
	cmd.AddCommand(checkCommand())
	return cmd
}
