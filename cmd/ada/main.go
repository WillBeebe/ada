// Command ada runs Catena's headless core Mater host across projection
// (release reading + pinned Memoria watcher), rebuildable local memory,
// durable obligation, in-process conformance, Sui inspection, and Ada Tatrix
// autonomous experiment supervision.
//
// Core CLI logic lives in github.com/WillBeebe/ada/internal/adacli. Optional
// capabilities live in separate nested modules with zero root import:
//   - conversation: github.com/WillBeebe/ada/conversation/cmd/ada (AV)
//   - live adapter drills (eventum, nectere, adapters):
//     github.com/WillBeebe/ada/adapters/nectere/cmd/ada (AN)
//   - full combined profile: github.com/WillBeebe/ada/bundle/cmd/ada (AF)
package main

import (
	"context"
	"os"

	"github.com/WillBeebe/ada/internal/adacli"
)

func main() {
	name := "ada"
	var args []string
	if len(os.Args) > 0 {
		name = os.Args[0]
		args = os.Args[1:]
	}
	os.Exit(runCLI(context.Background(), adacli.Options{
		Name:   name,
		Args:   args,
		Stdin:  os.Stdin,
		Stdout: os.Stdout,
		Stderr: os.Stderr,
	}, adacli.Hooks{}))
}

func runCLI(ctx context.Context, opts adacli.Options, hooks adacli.Hooks) int {
	return adacli.Run(ctx, opts, hooks)
}
