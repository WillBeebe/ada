// Package adacli provides the testable CLI entrypoint and narrow optional
// capability hooks for the Ada command.
//
// Core flag handling and dispatch know only mode names and capability
// availability — never ada-conversation, nectere, or concrete hook flag
// structs. First-party nested modules under github.com/WillBeebe/ada compose
// this package statically under Go's standard internal-package rule; there is
// no init() registration, environment-loaded code, launcher, or plugin
// discovery.
package adacli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
)

// Core and optional CLI mode names recognized by the Ada command dispatcher.
const (
	ModeDemo         = "demo"
	ModeWake         = "wake"
	ModeWatch        = "watch"
	ModeConformance  = "conformance"
	ModeEventum      = "eventum"
	ModeNectere      = "nectere"
	ModeAdapters     = "adapters"
	ModeTatrix       = "tatrix"
	ModeConversation = "conversation"
	ModeSelf         = "self"

	// ConversationFlagPrefix is the required prefix for flags bound by an
	// optional ConversationHook.
	ConversationFlagPrefix = "conv-"

	// modeListUsage preserves the canonical -mode help text order.
	modeListUsage = "demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self"
)

// Process exit codes returned by Run.
const (
	ExitOK    = 0
	ExitError = 1
	ExitUsage = 2
)

// Sentinel errors returned when inspecting or validating hooks and capabilities.
var (
	ErrCapabilityUnavailable = errors.New("unavailable")
	ErrHookCollision         = errors.New("hook collision")
	ErrInvalidHook           = errors.New("invalid hook")
)

// ConversationHook supplies the optional "-mode=conversation" capability (AV).
// BindFlags receives a fresh per-invocation FlagSet (never flag.CommandLine)
// and must bind only flags prefixed with ConversationFlagPrefix without setting
// secret defaults. Run executes only when the user selects conversation mode
// after validation and parsing succeed.
type ConversationHook struct {
	BindFlags func(fs *flag.FlagSet)
	Run       func(ctx context.Context, out io.Writer) error
}

// AdapterDrillsHook supplies optional live adapter drill modes (AN):
// a non-empty subset of ModeEventum, ModeNectere, and ModeAdapters.
// Run receives the invocation context, output stream, selected mode name, and
// state directory.
type AdapterDrillsHook struct {
	Modes []string
	Run   func(ctx context.Context, out io.Writer, mode, stateDir string) error
}

// Hooks declares the only two optional capabilities accepted by Run.
// The zero value configures the headless core CLI with neither capability.
type Hooks struct {
	Conversation *ConversationHook
	Adapters     *AdapterDrillsHook
}

// IsCoreMode reports whether mode is a built-in headless core mode.
func IsCoreMode(mode string) bool {
	switch mode {
	case ModeDemo, ModeWake, ModeWatch, ModeConformance, ModeTatrix, ModeSelf:
		return true
	default:
		return false
	}
}

// IsOptionalDrillMode reports whether mode is one of the fixed optional live
// adapter drill modes ("eventum", "nectere", "adapters").
func IsOptionalDrillMode(mode string) bool {
	switch mode {
	case ModeEventum, ModeNectere, ModeAdapters:
		return true
	default:
		return false
	}
}

// Flavor returns the build-flavor label derived strictly from the supplied
// optional hooks: "core", "voice", "bridge", or "full".
func (h Hooks) Flavor() string {
	hasConv := h.Conversation != nil
	hasAdapters := h.Adapters != nil
	switch {
	case hasConv && hasAdapters:
		return "full"
	case hasConv:
		return "voice"
	case hasAdapters:
		return "bridge"
	default:
		return "core"
	}
}

// AvailableModes returns the installed optional and core mode names in
// canonical CLI order.
func (h Hooks) AvailableModes() []string {
	drills := installedDrillSet(h.Adapters)
	out := make([]string, 0, 10)
	for _, m := range canonicalModes() {
		switch {
		case IsCoreMode(m):
			out = append(out, m)
		case m == ModeConversation:
			if h.Conversation != nil {
				out = append(out, m)
			}
		case IsOptionalDrillMode(m):
			if drills[m] {
				out = append(out, m)
			}
		}
	}
	return out
}

// MissingModes returns the known optional mode names not supplied by h, in
// canonical CLI order.
func (h Hooks) MissingModes() []string {
	drills := installedDrillSet(h.Adapters)
	var out []string
	for _, m := range canonicalModes() {
		if m == ModeConversation && h.Conversation == nil {
			out = append(out, m)
		} else if IsOptionalDrillMode(m) && !drills[m] {
			out = append(out, m)
		}
	}
	return out
}

func (h Hooks) installedOptionalModes() []string {
	drills := installedDrillSet(h.Adapters)
	var out []string
	for _, m := range canonicalModes() {
		if (m == ModeConversation && h.Conversation != nil) || (IsOptionalDrillMode(m) && drills[m]) {
			out = append(out, m)
		}
	}
	return out
}

func (h Hooks) capabilitySummary() string {
	installed := h.installedOptionalModes()
	missing := h.MissingModes()
	instText := "none"
	if len(installed) > 0 {
		instText = strings.Join(installed, ", ")
	}
	if len(missing) == 0 {
		return "optional modes installed: " + instText
	}
	return fmt.Sprintf("optional modes installed: %s; unavailable: %s", instText, strings.Join(missing, ", "))
}

// UnknownModeError returns the canonical error for an unrecognized -mode value.
func UnknownModeError(mode string) error {
	return fmt.Errorf("ada: unknown -mode %q (want %s)", mode, modeListUsage)
}

func canonicalModes() []string {
	return []string{
		ModeDemo,
		ModeWake,
		ModeWatch,
		ModeConformance,
		ModeEventum,
		ModeNectere,
		ModeAdapters,
		ModeTatrix,
		ModeConversation,
		ModeSelf,
	}
}

func installedDrillSet(h *AdapterDrillsHook) map[string]bool {
	if h == nil {
		return nil
	}
	seen := make(map[string]bool, len(h.Modes))
	for _, m := range h.Modes {
		if IsOptionalDrillMode(m) {
			seen[m] = true
		}
	}
	return seen
}

func validateHooks(h Hooks) (map[string]bool, error) {
	if h.Conversation != nil {
		if h.Conversation.BindFlags == nil {
			return nil, fmt.Errorf("%w: conversation hook missing BindFlags", ErrInvalidHook)
		}
		if h.Conversation.Run == nil {
			return nil, fmt.Errorf("%w: conversation hook missing Run", ErrInvalidHook)
		}
	}
	if h.Adapters == nil {
		return nil, nil
	}
	if h.Adapters.Run == nil {
		return nil, fmt.Errorf("%w: adapter drills hook missing Run", ErrInvalidHook)
	}
	if len(h.Adapters.Modes) == 0 {
		return nil, fmt.Errorf("%w: adapter drills hook must register at least one mode", ErrInvalidHook)
	}
	drills := make(map[string]bool, len(h.Adapters.Modes))
	for _, m := range h.Adapters.Modes {
		if m == "" || strings.TrimSpace(m) != m {
			return nil, fmt.Errorf("%w: adapter drill mode %q must be non-empty without surrounding whitespace", ErrInvalidHook, m)
		}
		if IsCoreMode(m) {
			return nil, fmt.Errorf("%w: adapter drill mode %q collides with core mode", ErrHookCollision, m)
		}
		if m == ModeConversation {
			return nil, fmt.Errorf("%w: adapter drill mode %q collides with conversation mode", ErrHookCollision, m)
		}
		if !IsOptionalDrillMode(m) {
			return nil, fmt.Errorf("%w: adapter drill mode %q is not permitted (want eventum|nectere|adapters)", ErrInvalidHook, m)
		}
		if drills[m] {
			return nil, fmt.Errorf("%w: duplicate adapter drill mode %q", ErrHookCollision, m)
		}
		drills[m] = true
	}
	return drills, nil
}

func unavailableModeError(mode string) error {
	if mode == ModeConversation {
		return fmt.Errorf("ada: %w: mode %q is not installed in this build (install/build github.com/WillBeebe/ada/conversation/cmd/ada or github.com/WillBeebe/ada/bundle/cmd/ada)", ErrCapabilityUnavailable, mode)
	}
	return fmt.Errorf("ada: %w: mode %q is not installed in this build (install/build github.com/WillBeebe/ada/adapters/nectere/cmd/ada or github.com/WillBeebe/ada/bundle/cmd/ada)", ErrCapabilityUnavailable, mode)
}

func unavailableConversationFlagError(flagName string) error {
	return fmt.Errorf("ada: %w: conversation capability is not installed in this build (flag -%s requires github.com/WillBeebe/ada/conversation/cmd/ada or github.com/WillBeebe/ada/bundle/cmd/ada)", ErrCapabilityUnavailable, flagName)
}
