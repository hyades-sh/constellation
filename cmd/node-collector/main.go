// Command node-collector reports passive Linux node metrics as JSON lines.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/kemalcanbora/constellation/internal/nodecollector"
)

func main() {
	rounds := flag.Int("rounds", 0, "five-second windows (0 runs continuously)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := nodecollector.Run(ctx, os.Stdout, *rounds); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
