// Package cli is the busker command line. A custom build imports its modules and calls Main.
package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/spf13/cobra"
)

// Version is set when a release is built. go install sets the module's version instead.
var Version = ""

func version() string {
	if Version != "" {
		return Version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "unknown"
}

// Main runs the command line and exits. The first interrupt cancels the work, so that
// apply can report what it had done. A second one kills the process.
func Main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	if err := root().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func root() *cobra.Command {
	cmd := &cobra.Command{
		Use:           "busker",
		Short:         "Declare who publishes events, where they can go, and which go where",
		Version:       version(),
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	cmd.SetVersionTemplate("busker {{.Version}}\n")
	cmd.AddCommand(checkCommand(), planCommand(), applyCommand(), destroyCommand(), publishCommand(), topologyCommand(), schemaCommand(), workerCommand())
	return cmd
}
