package cli

import (
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"runtime/debug"
	"strings"

	"github.com/spf13/cobra"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/deliver"
	"github.com/henryupton/busker/internal/worker"
)

// workerCommand is hidden, because it's for the bus's infrastructure to run and not people.
func workerCommand() *cobra.Command {
	return &cobra.Command{
		Use:    "worker <file>",
		Short:  "Deliver events, using the settings that apply wrote",
		Hidden: true,
		Args:   cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			slog.SetDefault(slog.New(slog.NewJSONHandler(cmd.OutOrStdout(), nil)))
			raw, err := os.ReadFile(args[0])
			if err != nil {
				return err
			}
			b, err := worker.Read(raw)
			if err != nil {
				return fmt.Errorf("%s: %w", args[0], err)
			}
			bus, _ := busker.LookupBus(b.Bus.Driver)
			c, ok := bus.(busker.Consumer)
			if !ok {
				return fmt.Errorf("bus driver %q doesn't use a worker", b.Bus.Driver)
			}
			d, err := deliver.New(b.Routes)
			if err != nil {
				return err
			}
			return c.Consume(cmd.Context(), b, d.Deliver)
		},
	}
}

// workers looks for a build of the busker that's running now.
func workers(file string) worker.Finder {
	f := worker.Finder{File: file, Package: "github.com/henryupton/busker/cmd/busker"}
	if Version != "" {
		f.Release = strings.TrimPrefix(Version, "v")
		return f
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		f.Package = info.Path
		if info.Main.Path == "github.com/henryupton/busker" {
			f.Release = release(info.Main.Version)
		}
	}
	return f
}

var (
	releasePattern = regexp.MustCompile(`^v([0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?)$`)
	commitPattern  = regexp.MustCompile(`[0-9]{14}-[0-9a-f]{12}$`) // Go's version for a commit that has no tag
)

// release is a version without its v, or "" if GitHub has no release for it.
func release(version string) string {
	m := releasePattern.FindStringSubmatch(version)
	if m == nil || commitPattern.MatchString(version) {
		return ""
	}
	return m[1]
}
