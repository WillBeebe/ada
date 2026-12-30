// Command ada builds the optional Ada voice-only profile (AV), statically
// composing core Ada CLI modes with the conversation capability only.
// Live adapter drill modes (eventum, nectere, adapters) are intentionally
// absent so this distribution never depends on Nectere or ada/adapters/nectere.
package main

import (
	"context"
	"os"

	convcli "github.com/WillBeebe/ada/conversation/cli"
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
		Conversation: convcli.Hook(),
	}))
}
