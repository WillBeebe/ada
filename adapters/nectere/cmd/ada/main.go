// Command ada builds the optional Ada adapter-bridge profile (AN), statically
// composing core Ada CLI modes with the live adapter drill capability only
// ("eventum", "nectere", and "adapters"). Note that "-mode=eventum" executes
// the live review-host demonstration backed by a real local Nectere ReviewHost
// over authenticated loopback HTTP, not a pure-Eventum offline mode.
//
// The conversation capability is intentionally absent so this distribution
// never depends on ada-conversation or ada/conversation.
package main

import (
	"context"
	"os"

	ancli "github.com/WillBeebe/ada/adapters/nectere/cli"
	"github.com/WillBeebe/ada/internal/adacli"
)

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
	}, adacli.Hooks{
		Adapters: ancli.Hook(),
	}))
}
