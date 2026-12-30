// Command ada builds the full compatibility Ada distribution (AF), statically
// composing core Ada CLI modes (A) with both optional capability hooks:
//   - conversation: github.com/WillBeebe/ada/conversation/cli (AV)
//   - live adapter drills: github.com/WillBeebe/ada/adapters/nectere/cli (AN)
//
// This entrypoint contains no init() registration, no process loader, no
// duplicate CLI implementation, no business decisions, and no direct imports
// of ada-conversation, nectere, or the Sui observer module AO.
package main

import (
	"context"
	"os"

	ancli "github.com/WillBeebe/ada/adapters/nectere/cli"
	convcli "github.com/WillBeebe/ada/conversation/cli"
	"github.com/WillBeebe/ada/internal/adacli"
)

func bundleHooks() adacli.Hooks {
	return adacli.Hooks{
		Conversation: convcli.Hook(),
		Adapters:     ancli.Hook(),
	}
}

func main() {
	name := "ada"
	var args []string
	if len(os.Args) > 0 {
		name = os.Args[0]
		args = os.Args[1:]
	}
	os.Exit(adacli.Run(context.Background(), adacli.Options{
		Name:   name,
		Args:   args,
		Stdin:  os.Stdin,
		Stdout: os.Stdout,
		Stderr: os.Stderr,
	}, bundleHooks()))
}
