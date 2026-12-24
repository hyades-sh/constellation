// Command constellation sets up and inspects a Constellation installation.
package main

import (
	"os"

	"github.com/kemalcanbora/constellation/internal/cli"
)

func main() {
	if err := cli.NewRootCommand().Execute(); err != nil {
		os.Exit(1) // cobra has already printed the error
	}
}
