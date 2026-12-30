package adacli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"
)

const (
	// DefaultTimeout is the default -timeout flag value (applied to tatrix and
	// conversation modes).
	DefaultTimeout = 10 * time.Minute

	// CoreModeTimeout is the effective deadline applied to modes other than
	// tatrix and conversation, preserving the baseline cmd/ada/main.go contract.
	CoreModeTimeout = 30 * time.Second
)

// Options configures a single invocation of Run.
type Options struct {
	// Name is the program name rendered in usage output (defaults to "ada").
	Name string
	// Args are the command-line arguments excluding argv[0].
	Args []string
	// Stdin, Stdout, and Stderr are the explicit process streams.
	// Nil Stdout or Stderr default to io.Discard.
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// DefaultTimeout overrides the default -timeout flag value when > 0
	// (defaults to DefaultTimeout).
	DefaultTimeout time.Duration
	// CoreTimeout overrides the effective deadline applied to modes other than
	// tatrix and conversation when > 0 (defaults to CoreModeTimeout).
	CoreTimeout time.Duration
	// Signals configures OS signals bound via signal.NotifyContext.
	// A nil slice defaults to []os.Signal{os.Interrupt}. An explicit non-nil
	// empty slice disables signal registration so only ctx cancellation applies.
	Signals []os.Signal
}

// Run parses flags on a fresh local FlagSet, validates optional hooks
// (rejecting collisions before any work), enforces capability availability
// without writing state directories or printing secret defaults, applies
// timeout and signal/cancellation scoping, and dispatches the selected mode.
func Run(ctx context.Context, opts Options, hooks Hooks) int {
	return runWithCore(ctx, opts, newBuiltinCore(), hooks)
}

type coreHandlers struct {
	bindFlags func(fs *flag.FlagSet)
	stateDir  func() string
	runMode   func(ctx context.Context, out io.Writer, mode string, receipt bool, stateDir string) error
	runTatrix func(ctx context.Context, out io.Writer, args []string) error
	runSelf   func(ctx context.Context, out io.Writer, stateDir string, args []string) error
}

func newBuiltinCore() coreHandlers {
	var tatrixOpts tatrixCLIOptions
	var selfOpts selfCLIOptions
	return coreHandlers{
		bindFlags: func(fs *flag.FlagSet) {
			tatrixOpts = tatrixCLIOptions{}
			selfOpts = selfCLIOptions{}
			bindTatrixFlags(fs, &tatrixOpts)
			bindSelfFlags(fs, &selfOpts)
		},
		stateDir: func() string { return tatrixOpts.StateDir },
		runMode:  RunCoreMode,
		runTatrix: func(ctx context.Context, out io.Writer, args []string) error {
			return runTatrixArgs(ctx, out, tatrixOpts, args)
		},
		runSelf: func(ctx context.Context, out io.Writer, stateDir string, args []string) error {
			return runLocalSelf(ctx, out, selfOpts, stateDir, args)
		},
	}
}

func runWithCore(ctx context.Context, opts Options, core coreHandlers, hooks Hooks) int {
	if ctx == nil {
		ctx = context.Background()
	}
	name := opts.Name
	if name == "" {
		name = "ada"
	}
	out := opts.Stdout
	if out == nil {
		out = io.Discard
	}
	errOut := opts.Stderr
	if errOut == nil {
		errOut = io.Discard
	}
	defTimeout := opts.DefaultTimeout
	if defTimeout <= 0 {
		defTimeout = DefaultTimeout
	}
	coreTimeout := opts.CoreTimeout
	if coreTimeout <= 0 {
		coreTimeout = CoreModeTimeout
	}
	signals := opts.Signals
	if signals == nil {
		signals = []os.Signal{os.Interrupt}
	}

	drillModes, err := validateHooks(hooks)
	if err != nil {
		fmt.Fprintf(errOut, "ada: invalid CLI hooks: %v\n", err)
		return ExitError
	}

	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}

	mode := fs.String("mode", ModeDemo, "run mode: "+modeListUsage)
	timeout := fs.Duration("timeout", defTimeout, "Tatrix/conversation deadline (0 disables deadline for watch-jobs or conversation serve)")
	receipt := fs.Bool("receipt", true, "include the synthetic acceptance receipt")

	if err := bindInto(fs, "core", false, core.bindFlags); err != nil {
		fmt.Fprintf(errOut, "ada: invalid core CLI flags: %v\n", err)
		return ExitError
	}
	if hooks.Conversation != nil {
		if err := bindInto(fs, ModeConversation, true, hooks.Conversation.BindFlags); err != nil {
			fmt.Fprintf(errOut, "ada: invalid CLI hooks: %v\n", err)
			return ExitError
		}
	}

	if hooks.Conversation == nil {
		if flagName, found := findUnavailableConversationFlag(fs, opts.Args); found {
			fmt.Fprintln(errOut, unavailableConversationFlagError(flagName))
			return ExitError
		}
	}

	if err := fs.Parse(opts.Args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printUsage(errOut, fs, name, hooks)
			return ExitOK
		}
		fmt.Fprintln(errOut, sanitizeParseError(err))
		printUsage(errOut, fs, name, hooks)
		return ExitUsage
	}

	modeSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "mode" {
			modeSet = true
		}
	})
	args := fs.Args()
	selectedMode := *mode
	selfMode := selectedMode == ModeSelf || (!modeSet && len(args) > 0 && args[0] == ModeSelf)
	if selfMode && selectedMode != ModeSelf {
		args = args[1:]
	}

	// Reject unavailable or unknown modes before creating signal handlers,
	// timers, or touching any state directory.
	switch {
	case selectedMode == ModeTatrix, selfMode, IsCoreMode(selectedMode):
	case selectedMode == ModeConversation:
		if hooks.Conversation == nil {
			fmt.Fprintln(errOut, unavailableModeError(ModeConversation))
			return ExitError
		}
	case IsOptionalDrillMode(selectedMode):
		if !drillModes[selectedMode] {
			fmt.Fprintln(errOut, unavailableModeError(selectedMode))
			return ExitError
		}
	default:
		fmt.Fprintln(errOut, UnknownModeError(selectedMode))
		return ExitError
	}

	effTimeout := *timeout
	if selectedMode != ModeTatrix && selectedMode != ModeConversation {
		effTimeout = coreTimeout
	}

	runCtx := ctx
	if len(signals) > 0 {
		var stopSig context.CancelFunc
		runCtx, stopSig = signal.NotifyContext(runCtx, signals...)
		defer stopSig()
	}
	if effTimeout > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(runCtx, effTimeout)
		defer cancel()
	}

	stateDir := core.stateDir()
	var runErr error
	switch {
	case selectedMode == ModeTatrix:
		runErr = core.runTatrix(runCtx, out, args)
	case selectedMode == ModeConversation:
		runErr = hooks.Conversation.Run(runCtx, out)
	case selfMode:
		var selfArgs []string
		selfArgs, stateDir, runErr = StripStateDirFlag(args, stateDir)
		if runErr == nil {
			runErr = core.runSelf(runCtx, out, stateDir, selfArgs)
		}
	case IsOptionalDrillMode(selectedMode):
		runErr = hooks.Adapters.Run(runCtx, out, selectedMode, stateDir)
	default:
		runErr = core.runMode(runCtx, out, selectedMode, *receipt, stateDir)
	}
	if runErr != nil {
		fmt.Fprintln(errOut, runErr)
		return ExitError
	}
	return ExitOK
}

// StripStateDirFlag extracts -state-dir / --state-dir overrides from positional
// self subcommand arguments up to "--", returning the remaining arguments and
// effective state directory.
func StripStateDirFlag(args []string, stateDir string) ([]string, string, error) {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			out = append(out, args[i:]...)
			break
		}
		if a == "-state-dir" || a == "--state-dir" {
			if i+1 >= len(args) {
				return nil, stateDir, fmt.Errorf("self: flag needs an argument: %s", a)
			}
			stateDir = args[i+1]
			i++
			continue
		}
		if v, ok := strings.CutPrefix(a, "-state-dir="); ok {
			stateDir = v
			continue
		}
		if v, ok := strings.CutPrefix(a, "--state-dir="); ok {
			stateDir = v
			continue
		}
		out = append(out, a)
	}
	return out, stateDir, nil
}

func bindInto(dst *flag.FlagSet, owner string, requireConvPrefix bool, bind func(*flag.FlagSet)) error {
	sub := flag.NewFlagSet(owner, flag.ContinueOnError)
	sub.SetOutput(io.Discard)
	sub.Usage = func() {}

	if err := runIsolatedBind(sub, bind); err != nil {
		return err
	}

	var firstErr error
	sub.VisitAll(func(f *flag.Flag) {
		if firstErr != nil {
			return
		}
		if dst.Lookup(f.Name) != nil {
			firstErr = fmt.Errorf("%w: %s flag -%s collides with an already registered flag", ErrHookCollision, owner, f.Name)
			return
		}
		if requireConvPrefix && (!strings.HasPrefix(f.Name, ConversationFlagPrefix) || len(f.Name) == len(ConversationFlagPrefix)) {
			firstErr = fmt.Errorf("%w: %s flag -%s must begin with %q", ErrHookCollision, owner, f.Name, ConversationFlagPrefix)
			return
		}
	})
	if firstErr != nil {
		return firstErr
	}

	sub.VisitAll(func(f *flag.Flag) {
		dst.Var(f.Value, f.Name, f.Usage)
		registered := dst.Lookup(f.Name)
		registered.DefValue = f.DefValue
		if shouldRedactDefault(registered.Name, registered.DefValue) {
			registered.DefValue = ""
		}
	})
	return nil
}

func runIsolatedBind(sub *flag.FlagSet, bind func(*flag.FlagSet)) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if msg, ok := r.(string); ok && strings.Contains(msg, "flag redefined") {
				err = fmt.Errorf("%w: %s", ErrHookCollision, msg)
				return
			}
			panic(r)
		}
	}()
	bind(sub)
	return nil
}

type boolFlag interface {
	IsBoolFlag() bool
}

func isBoolFlag(f *flag.Flag) bool {
	bf, ok := f.Value.(boolFlag)
	return ok && bf.IsBoolFlag()
}

// findUnavailableConversationFlag scans leading flag tokens before the first
// positional argument, "--", help flag, or unknown non-conversation flag,
// returning the bare flag name (never its value) if a "-conv-*" flag is found.
func findUnavailableConversationFlag(fs *flag.FlagSet, args []string) (string, bool) {
	for i := 0; i < len(args); i++ {
		s := args[i]
		if len(s) < 2 || s[0] != '-' {
			return "", false
		}
		numMinuses := 1
		if s[1] == '-' {
			numMinuses++
			if len(s) == 2 {
				return "", false
			}
		}
		name := s[numMinuses:]
		if len(name) == 0 || name[0] == '-' || name[0] == '=' {
			return "", false
		}
		hasValue := false
		if eq := strings.IndexByte(name, '='); eq >= 0 {
			name = name[:eq]
			hasValue = true
		}
		if name == "h" || name == "help" {
			return "", false
		}
		if strings.HasPrefix(name, ConversationFlagPrefix) && len(name) > len(ConversationFlagPrefix) {
			return name, true
		}
		f := fs.Lookup(name)
		if f == nil {
			return "", false
		}
		if !isBoolFlag(f) && !hasValue {
			i++
		}
	}
	return "", false
}

func shouldRedactDefault(name, defValue string) bool {
	if defValue == "" {
		return false
	}
	return isSecretFlagName(name) || hasURLUserinfo(defValue)
}

func isSecretFlagName(name string) bool {
	lower := strings.ToLower(name)
	for _, marker := range []string{
		"token",
		"secret",
		"password",
		"passwd",
		"credential",
		"apikey",
		"api-key",
		"private-key",
		"auth",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func hasURLUserinfo(s string) bool {
	_, rest, ok := strings.Cut(s, "://")
	if !ok {
		return false
	}
	authority := rest
	if idx := strings.IndexAny(rest, "/?#"); idx >= 0 {
		authority = rest[:idx]
	}
	return strings.ContainsRune(authority, '@')
}

func printUsage(w io.Writer, fs *flag.FlagSet, name string, hooks Hooks) {
	type savedDefault struct {
		f   *flag.Flag
		val string
	}
	var saved []savedDefault
	fs.VisitAll(func(f *flag.Flag) {
		if shouldRedactDefault(f.Name, f.DefValue) {
			saved = append(saved, savedDefault{f: f, val: f.DefValue})
			f.DefValue = ""
		}
	})
	defer func() {
		for _, s := range saved {
			s.f.DefValue = s.val
		}
	}()

	fmt.Fprintf(w, "Usage of %s:\n", name)
	fmt.Fprintf(w, "Build flavor: %s (%s)\n", hooks.Flavor(), hooks.capabilitySummary())
	fs.SetOutput(w)
	defer fs.SetOutput(io.Discard)
	fs.PrintDefaults()
}

func sanitizeParseError(err error) string {
	msg := err.Error()
	for _, marker := range []string{" for flag -", " for -"} {
		if idx := strings.Index(msg, marker); idx >= 0 {
			rest := msg[idx+len(marker):]
			name, _, _ := strings.Cut(rest, ":")
			if isSecretFlagName(name) {
				return fmt.Sprintf("invalid value for flag -%s (value redacted)", name)
			}
		}
	}
	return msg
}
