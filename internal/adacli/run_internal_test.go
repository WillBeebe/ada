package adacli

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

type fakeCore struct {
	stateDir   string
	graph      string
	enableSelf bool

	calls       int
	lastMode    string
	lastReceipt bool
	lastState   string
	lastArgs    []string
	onRun       func(ctx context.Context, out io.Writer) error
}

func (f *fakeCore) handlers() coreHandlers {
	return coreHandlers{
		bindFlags: func(fs *flag.FlagSet) {
			f.stateDir = ""
			f.graph = ""
			f.enableSelf = false
			fs.StringVar(&f.stateDir, "state-dir", "", "state dir")
			fs.StringVar(&f.graph, "graph", "", "graph")
			fs.BoolVar(&f.enableSelf, "enable-self", false, "enable self")
		},
		stateDir: func() string { return f.stateDir },
		runMode: func(ctx context.Context, out io.Writer, mode string, receipt bool, stateDir string) error {
			f.calls++
			f.lastMode = mode
			f.lastReceipt = receipt
			f.lastState = stateDir
			if f.onRun != nil {
				return f.onRun(ctx, out)
			}
			_, err := io.WriteString(out, "mode:"+mode+"\n")
			return err
		},
		runTatrix: func(ctx context.Context, out io.Writer, args []string) error {
			f.calls++
			f.lastMode = ModeTatrix
			f.lastState = f.stateDir
			f.lastArgs = slices.Clone(args)
			if f.onRun != nil {
				return f.onRun(ctx, out)
			}
			_, err := io.WriteString(out, "tatrix:"+strings.Join(args, ",")+"\n")
			return err
		},
		runSelf: func(ctx context.Context, out io.Writer, stateDir string, args []string) error {
			f.calls++
			f.lastMode = ModeSelf
			f.lastState = stateDir
			f.lastArgs = slices.Clone(args)
			if f.onRun != nil {
				return f.onRun(ctx, out)
			}
			_, err := io.WriteString(out, "self:"+strings.Join(args, ",")+"\n")
			return err
		},
	}
}

func TestRunDefaultsLocalFlagSetAndDispatch(t *testing.T) {
	beforeCmdLine := 0
	flag.CommandLine.VisitAll(func(*flag.Flag) { beforeCmdLine++ })

	fc := &fakeCore{}
	var stdout, stderr bytes.Buffer
	code := runWithCore(t.Context(), Options{
		Name:    "ada-test",
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, fc.handlers(), Hooks{})
	if code != ExitOK || stdout.String() != "mode:demo\n" || stderr.Len() != 0 {
		t.Fatalf("default run code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if fc.lastMode != ModeDemo || !fc.lastReceipt || fc.calls != 1 {
		t.Fatalf("unexpected default core call: %+v", fc)
	}

	// Second independent invocation must not leak state from the first.
	stdout.Reset()
	stderr.Reset()
	code = runWithCore(t.Context(), Options{
		Args:    []string{"-mode=wake", "-receipt=false", "-state-dir=s1"},
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, fc.handlers(), Hooks{})
	if code != ExitOK || fc.lastMode != ModeWake || fc.lastReceipt || fc.lastState != "s1" {
		t.Fatalf("second run code=%d core=%+v stderr=%q", code, fc, stderr.String())
	}

	afterCmdLine := 0
	flag.CommandLine.VisitAll(func(*flag.Flag) { afterCmdLine++ })
	if afterCmdLine != beforeCmdLine {
		t.Fatalf("flag.CommandLine mutated: before=%d after=%d", beforeCmdLine, afterCmdLine)
	}
	if flag.CommandLine.Lookup("mode") != nil {
		t.Fatal("flag.CommandLine unexpectedly gained -mode")
	}
}

func TestRunSelfShorthandAndTatrixPositionals(t *testing.T) {
	cases := []struct {
		name      string
		args      []string
		wantMode  string
		wantState string
		wantArgs  []string
		wantCode  int
	}{
		{
			name:      "self_positional_shorthand",
			args:      []string{"self", "--enable-self", "-state-dir=sd1", "identity"},
			wantMode:  ModeSelf,
			wantState: "sd1",
			wantArgs:  []string{"--enable-self", "identity"},
			wantCode:  ExitOK,
		},
		{
			name:      "self_positional_overrides_leading_state_dir",
			args:      []string{"-state-dir=sd0", "self", "--state-dir", "sd2", "why", "ref-1"},
			wantMode:  ModeSelf,
			wantState: "sd2",
			wantArgs:  []string{"why", "ref-1"},
			wantCode:  ExitOK,
		},
		{
			name:      "self_positional_keeps_double_dash",
			args:      []string{"self", "--", "-state-dir=literal"},
			wantMode:  ModeSelf,
			wantState: "",
			wantArgs:  []string{"--", "-state-dir=literal"},
			wantCode:  ExitOK,
		},
		{
			name:      "self_explicit_mode",
			args:      []string{"-mode=self", "-state-dir=sd3", "identity"},
			wantMode:  ModeSelf,
			wantState: "sd3",
			wantArgs:  []string{"identity"},
			wantCode:  ExitOK,
		},
		{
			name:      "explicit_mode_demo_does_not_trigger_self_shorthand",
			args:      []string{"-mode=demo", "self"},
			wantMode:  ModeDemo,
			wantState: "",
			wantCode:  ExitOK,
		},
		{
			name:     "self_missing_state_dir_arg",
			args:     []string{"self", "-state-dir"},
			wantCode: ExitError,
		},
		{
			name:      "tatrix_positional_subcommand_after_mode",
			args:      []string{"-mode=tatrix", "plan", "-graph", "g.json", "-state-dir=ts1"},
			wantMode:  ModeTatrix,
			wantState: "",
			wantArgs:  []string{"plan", "-graph", "g.json", "-state-dir=ts1"},
			wantCode:  ExitOK,
		},
		{
			name:      "tatrix_positional_subcommand_after_flags",
			args:      []string{"-mode=tatrix", "-state-dir=ts2", "status"},
			wantMode:  ModeTatrix,
			wantState: "ts2",
			wantArgs:  []string{"status"},
			wantCode:  ExitOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCore{}
			var stdout, stderr bytes.Buffer
			code := runWithCore(t.Context(), Options{
				Args:    tc.args,
				Stdout:  &stdout,
				Stderr:  &stderr,
				Signals: []os.Signal{},
			}, fc.handlers(), Hooks{})
			if code != tc.wantCode {
				t.Fatalf("code=%d want %d (stdout=%q stderr=%q)", code, tc.wantCode, stdout.String(), stderr.String())
			}
			if tc.wantCode != ExitOK {
				if fc.calls != 0 || stderr.Len() == 0 {
					t.Fatalf("expected error without core call: calls=%d stderr=%q", fc.calls, stderr.String())
				}
				return
			}
			if fc.lastMode != tc.wantMode || fc.lastState != tc.wantState || !slices.Equal(fc.lastArgs, tc.wantArgs) {
				t.Fatalf("got mode=%q state=%q args=%v; want mode=%q state=%q args=%v",
					fc.lastMode, fc.lastState, fc.lastArgs, tc.wantMode, tc.wantState, tc.wantArgs)
			}
		})
	}
}

func TestRunTimeoutCancellationAndSignal(t *testing.T) {
	t.Run("core_mode_uses_core_timeout_not_10m_or_0", func(t *testing.T) {
		fc := &fakeCore{}
		var gotRem time.Duration
		var hasDeadline bool
		fc.onRun = func(ctx context.Context, _ io.Writer) error {
			dl, ok := ctx.Deadline()
			hasDeadline = ok
			gotRem = time.Until(dl)
			return nil
		}
		code := runWithCore(t.Context(), Options{
			Args:    []string{"-mode=demo", "-timeout=0"},
			Signals: []os.Signal{},
		}, fc.handlers(), Hooks{})
		if code != ExitOK || !hasDeadline || gotRem <= 0 || gotRem > CoreModeTimeout+time.Second {
			t.Fatalf("code=%d hasDeadline=%v rem=%v", code, hasDeadline, gotRem)
		}
	})

	t.Run("tatrix_timeout_zero_disables_deadline", func(t *testing.T) {
		fc := &fakeCore{}
		var hasDeadline bool
		fc.onRun = func(ctx context.Context, _ io.Writer) error {
			_, hasDeadline = ctx.Deadline()
			return nil
		}
		code := runWithCore(context.Background(), Options{
			Args:    []string{"-mode=tatrix", "-timeout=0"},
			Signals: []os.Signal{},
		}, fc.handlers(), Hooks{})
		if code != ExitOK || hasDeadline {
			t.Fatalf("code=%d hasDeadline=%v, want false", code, hasDeadline)
		}
	})

	t.Run("conversation_timeout_fires", func(t *testing.T) {
		fc := &fakeCore{}
		var convErr error
		hooks := Hooks{
			Conversation: &ConversationHook{
				BindFlags: func(*flag.FlagSet) {},
				Run: func(ctx context.Context, _ io.Writer) error {
					<-ctx.Done()
					convErr = ctx.Err()
					return convErr
				},
			},
		}
		var stderr bytes.Buffer
		code := runWithCore(t.Context(), Options{
			Args:    []string{"-mode=conversation", "-timeout=25ms"},
			Stderr:  &stderr,
			Signals: []os.Signal{},
		}, fc.handlers(), hooks)
		if code != ExitError || !errors.Is(convErr, context.DeadlineExceeded) {
			t.Fatalf("code=%d convErr=%v stderr=%q", code, convErr, stderr.String())
		}
	})

	t.Run("parent_context_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		fc := &fakeCore{}
		var gotErr error
		fc.onRun = func(rctx context.Context, _ io.Writer) error {
			gotErr = rctx.Err()
			return gotErr
		}
		code := runWithCore(ctx, Options{
			Args:    []string{"-mode=demo"},
			Signals: []os.Signal{},
		}, fc.handlers(), Hooks{})
		if code != ExitError || !errors.Is(gotErr, context.Canceled) {
			t.Fatalf("code=%d gotErr=%v", code, gotErr)
		}
	})

	t.Run("signal_cancels_run_context", func(t *testing.T) {
		entered := make(chan struct{})
		done := make(chan int, 1)
		var gotErr error
		fc := &fakeCore{
			onRun: func(ctx context.Context, _ io.Writer) error {
				close(entered)
				<-ctx.Done()
				gotErr = ctx.Err()
				return gotErr
			},
		}
		go func() {
			done <- runWithCore(t.Context(), Options{
				Args:    []string{"-mode=tatrix", "-timeout=0"},
				Signals: []os.Signal{syscall.SIGUSR1},
			}, fc.handlers(), Hooks{})
		}()
		<-entered
		proc, err := os.FindProcess(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		if err := proc.Signal(syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
		select {
		case code := <-done:
			if code != ExitError || !errors.Is(gotErr, context.Canceled) {
				t.Fatalf("code=%d gotErr=%v", code, gotErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for SIGUSR1 cancellation")
		}
	})
}

func TestRunCoreFlagCollisionAndCoreSecretDefault(t *testing.T) {
	fc := &fakeCore{}
	badCore := fc.handlers()
	badCore.bindFlags = func(fs *flag.FlagSet) { fs.String("mode", "", "") }
	var stderr bytes.Buffer
	if code := runWithCore(t.Context(), Options{Stderr: &stderr, Signals: []os.Signal{}}, badCore, Hooks{}); code != ExitError || !strings.Contains(stderr.String(), "hook collision") {
		t.Fatalf("core flag collision code=%d stderr=%q", code, stderr.String())
	}

	// Flag value starting with -conv- must not be misclassified as a -conv-* flag.
	var stdout bytes.Buffer
	stderr.Reset()
	code := runWithCore(t.Context(), Options{
		Args:    []string{"-mode=demo", "-state-dir", "-conv-literal-value"},
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, fc.handlers(), Hooks{})
	if code != ExitOK || fc.lastState != "-conv-literal-value" {
		t.Fatalf("flag value starting with -conv- misclassified: code=%d state=%q stderr=%q", code, fc.lastState, stderr.String())
	}

	// Core secret-named flag default is also redacted in usage output.
	const coreCanary = "core-nectere-token-canary"
	secCore := fc.handlers()
	origBind := secCore.bindFlags
	secCore.bindFlags = func(fs *flag.FlagSet) {
		origBind(fs)
		fs.String("nectere-token", coreCanary, "token")
	}
	stdout.Reset()
	stderr.Reset()
	code = runWithCore(t.Context(), Options{
		Args:    []string{"-h"},
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, secCore, Hooks{})
	if code != ExitOK || strings.Contains(stderr.String(), coreCanary) {
		t.Fatalf("core -h leaked secret default: code=%d stderr=%q", code, stderr.String())
	}
}
