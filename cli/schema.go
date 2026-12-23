package cli

import (
	"encoding/json"
	"strings"

	"github.com/spf13/cobra"

	"github.com/henryupton/busker/internal/schema"
)

func schemaCommand() *cobra.Command {
	return &cobra.Command{
		Use:       "schema <" + strings.Join(schema.Kinds, "|") + ">",
		Short:     "Print the JSON Schema for one kind of file, for your editor",
		Args:      cobra.MatchAll(cobra.ExactArgs(1), cobra.OnlyValidArgs),
		ValidArgs: schema.Kinds,
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := schema.For(args[0])
			if err != nil {
				return err
			}
			out := json.NewEncoder(cmd.OutOrStdout())
			out.SetEscapeHTML(false)
			out.SetIndent("", "  ")
			return out.Encode(s)
		},
	}
}
