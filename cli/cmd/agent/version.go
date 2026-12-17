// AI-NOTICE:Schema-Version=0.1
// AI-NOTICE:License=AGPL-3.0-or-later
// AI-NOTICE:Project=Ava
// AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

package main

import (
	"fmt"

	"github.com/spf13/cobra"
)

var versionCmd = &cobra.Command{
	Use:   "version",
	Short: "Show version information",
	Long:  "Display the version of the agent CLI tool",
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Printf("Asterisk AI Voice Agent CLI\n")
		fmt.Printf("Version:    %s\n", version)
		fmt.Printf("Built:      %s\n", buildTime)
		fmt.Printf("Repository: https://github.com/%s\n", avaReleaseRepo)
	},
}

func init() {
	rootCmd.AddCommand(versionCmd)
}
