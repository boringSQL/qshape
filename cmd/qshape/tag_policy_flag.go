package main

import (
	"fmt"

	"github.com/spf13/cobra"
)

func addTagPolicyFileFlag(cmd *cobra.Command, target *string) {
	cmd.Flags().StringVar(target, "tag-policy-file", "", "JSON tag classification policy override")
	cmd.Flags().StringVar(target, "policy-file", "", "deprecated alias for --tag-policy-file")
	if err := cmd.Flags().MarkHidden("policy-file"); err != nil {
		panic(err)
	}
	prev := cmd.PreRunE
	cmd.PreRunE = func(c *cobra.Command, args []string) error {
		if prev != nil {
			if err := prev(c, args); err != nil {
				return err
			}
		}
		if c.Flags().Changed("policy-file") {
			fmt.Fprintln(c.ErrOrStderr(), "flag --policy-file is deprecated; use --tag-policy-file")
		}
		return nil
	}
}
