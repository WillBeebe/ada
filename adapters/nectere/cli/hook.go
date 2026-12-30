// Package cli registers the optional Ada live adapter drill CLI modes
// (eventum, nectere, adapters) with github.com/WillBeebe/ada/internal/adacli.
// It lives outside adapters/nectere's own internal/ directory so the
// compatibility distribution (github.com/WillBeebe/ada/bundle) can compose it
// statically alongside core and conversation hooks without init() registration
// or exposing Nectere types inside adacli.
//
// Note: the "-mode=eventum" demonstration itself opens a real local Nectere
// ReviewHost over authenticated loopback HTTP for its A02 paired-proof drill
// and is not a pure-Eventum offline mode; the reusable Eventum adapter library
// without Nectere remains in github.com/WillBeebe/ada/adapters/eventum.
package cli

import (
	"context"
	"io"

	"github.com/WillBeebe/ada/internal/adacli"
)

// Hook returns a fresh adapter-drills capability hook registering the live
// "eventum", "nectere", and "adapters" CLI modes with adacli.Run.
func Hook() *adacli.AdapterDrillsHook {
	return &adacli.AdapterDrillsHook{
		Modes: []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters},
		Run: func(ctx context.Context, out io.Writer, mode, stateDir string) error {
			switch mode {
			case adacli.ModeEventum:
				return runEventumAdapter(ctx, out, stateDir)
			case adacli.ModeNectere:
				return runNectereAdapter(ctx, out, stateDir)
			case adacli.ModeAdapters:
				return runAdapters(ctx, out, stateDir)
			default:
				return adacli.UnknownModeError(mode)
			}
		},
	}
}
