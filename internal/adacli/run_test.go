package adacli_test

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/ada/internal/adacli"
)

func TestRunDispatchesSuppliedHooksWithExactArguments(t *testing.T) {
	var convMode, convTok string
	var convLive bool
	var convCalls, adapCalls int
	var gotAdapMode, gotAdapState string

	hooks := adacli.Hooks{
		Conversation: &adacli.ConversationHook{
			BindFlags: func(fs *flag.FlagSet) {
				convMode, convTok, convLive = "local", "", false
				fs.StringVar(&convMode, "conv-mode", "local", "mode")
				fs.StringVar(&convTok, "conv-bearer-token", "", "token")
				fs.BoolVar(&convLive, "conv-live", false, "live")
			},
			Run: func(_ context.Context, out io.Writer) error {
				convCalls++
				_, err := io.WriteString(out, "conv:"+convMode+"\n")
				return err
			},
		},
		Adapters: &adacli.AdapterDrillsHook{
			Modes: []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters},
			Run: func(_ context.Context, out io.Writer, mode, stateDir string) error {
				adapCalls++
				gotAdapMode = mode
				gotAdapState = stateDir
				_, err := io.WriteString(out, "adap:"+mode+":"+stateDir+"\n")
				return err
			},
		},
	}

	var stdout, stderr bytes.Buffer
	code := adacli.Run(t.Context(), adacli.Options{
		Args:    []string{"-mode=conversation", "-conv-mode=dry-run", "-conv-live", "-conv-bearer-token=tok123"},
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, hooks)
	if code != adacli.ExitOK || stdout.String() != "conv:dry-run\n" || !convLive || convTok != "tok123" || convCalls != 1 || adapCalls != 0 {
		t.Fatalf("conv dispatch: code=%d out=%q err=%q live=%v calls=(%d,%d)", code, stdout.String(), stderr.String(), convLive, convCalls, adapCalls)
	}

	for _, dm := range []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters} {
		stdout.Reset()
		stderr.Reset()
		code = adacli.Run(t.Context(), adacli.Options{
			Args:    []string{"-mode=" + dm, "-state-dir=sd-" + dm},
			Stdout:  &stdout,
			Stderr:  &stderr,
			Signals: []os.Signal{},
		}, hooks)
		if code != adacli.ExitOK || gotAdapMode != dm || gotAdapState != "sd-"+dm || stdout.String() != "adap:"+dm+":sd-"+dm+"\n" {
			t.Fatalf("adapter %s dispatch: code=%d mode=%q state=%q out=%q err=%q", dm, code, gotAdapMode, gotAdapState, stdout.String(), stderr.String())
		}
	}
	if convCalls != 1 || adapCalls != 3 {
		t.Fatalf("unexpected call totals: conv=%d adap=%d", convCalls, adapCalls)
	}
}

func TestRunRejectsHookCollisionsAndInvalidHooksBeforeWork(t *testing.T) {
	noopConv := &adacli.ConversationHook{
		BindFlags: func(fs *flag.FlagSet) { fs.String("conv-mode", "local", "mode") },
		Run:       func(context.Context, io.Writer) error { return nil },
	}
	noopAdapters := &adacli.AdapterDrillsHook{
		Modes: []string{adacli.ModeEventum},
		Run:   func(context.Context, io.Writer, string, string) error { return nil },
	}

	cases := []struct {
		name  string
		hooks adacli.Hooks
		want  string
	}{
		{
			name:  "conv_missing_bind",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{Run: noopConv.Run}},
			want:  "missing BindFlags",
		},
		{
			name:  "conv_missing_run",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{BindFlags: noopConv.BindFlags}},
			want:  "missing Run",
		},
		{
			name: "conv_collides_with_mode",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{
				BindFlags: func(fs *flag.FlagSet) { fs.String("mode", "", "") },
				Run:       noopConv.Run,
			}},
			want: "hook collision",
		},
		{
			name: "conv_collides_with_state_dir",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{
				BindFlags: func(fs *flag.FlagSet) { fs.String("state-dir", "", "") },
				Run:       noopConv.Run,
			}},
			want: "hook collision",
		},
		{
			name: "conv_duplicate_flag_in_hook",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{
				BindFlags: func(fs *flag.FlagSet) {
					fs.String("conv-dup", "", "")
					fs.String("conv-dup", "", "")
				},
				Run: noopConv.Run,
			}},
			want: "hook collision",
		},
		{
			name: "conv_missing_prefix",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{
				BindFlags: func(fs *flag.FlagSet) { fs.String("rogue", "", "") },
				Run:       noopConv.Run,
			}},
			want: "must begin with",
		},
		{
			name: "conv_empty_prefix_suffix",
			hooks: adacli.Hooks{Conversation: &adacli.ConversationHook{
				BindFlags: func(fs *flag.FlagSet) { fs.String("conv-", "", "") },
				Run:       noopConv.Run,
			}},
			want: "must begin with",
		},
		{
			name:  "adapters_missing_run",
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{Modes: []string{adacli.ModeEventum}}},
			want:  "missing Run",
		},
		{
			name:  "adapters_empty_modes",
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{Run: noopAdapters.Run}},
			want:  "at least one mode",
		},
		{
			name:  "adapters_duplicate_mode",
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{Modes: []string{adacli.ModeEventum, adacli.ModeEventum}, Run: noopAdapters.Run}},
			want:  "duplicate adapter drill mode",
		},
		{
			name:  "adapters_collides_with_core",
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{Modes: []string{adacli.ModeDemo}, Run: noopAdapters.Run}},
			want:  "collides with core mode",
		},
		{
			name:  "adapters_collides_with_conversation",
			hooks: adacli.Hooks{Conversation: noopConv, Adapters: &adacli.AdapterDrillsHook{Modes: []string{adacli.ModeConversation}, Run: noopAdapters.Run}},
			want:  "collides with conversation mode",
		},
		{
			name:  "adapters_disallowed_mode",
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{Modes: []string{"rogue"}, Run: noopAdapters.Run}},
			want:  "not permitted",
		},
		{
			name:  "adapters_whitespace_mode",
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{Modes: []string{" eventum"}, Run: noopAdapters.Run}},
			want:  "whitespace",
		},
	}

	missingState := filepath.Join(t.TempDir(), "must-not-exist")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := adacli.Run(t.Context(), adacli.Options{
				Args:    []string{"-mode=demo", "-state-dir=" + missingState},
				Stdout:  &stdout,
				Stderr:  &stderr,
				Signals: []os.Signal{},
			}, tc.hooks)
			if code != adacli.ExitError || stdout.Len() != 0 || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("code=%d stdout=%q stderr=%q (want %q)", code, stdout.String(), stderr.String(), tc.want)
			}
			if _, err := os.Stat(missingState); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("state dir created on invalid hook: err=%v", err)
			}
		})
	}
}

func TestRunUnavailableCapabilitiesNoSecretsNoStateDirWrites(t *testing.T) {
	const secret = "canary-cli-secret-998877"
	missingState := filepath.Join(t.TempDir(), "must-not-exist")

	cases := []struct {
		name     string
		args     []string
		hooks    adacli.Hooks
		wantCode int
		wantText string
	}{
		{
			name:     "conv_mode_unavailable",
			args:     []string{"-mode=conversation", "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: `ada: unavailable: mode "conversation" is not installed`,
		},
		{
			name:     "conv_mode_plus_flag_eq_secret",
			args:     []string{"-mode=conversation", "-conv-bearer-token=" + secret, "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: "flag -conv-bearer-token requires",
		},
		{
			name:     "conv_flag_double_dash_space_secret",
			args:     []string{"--conv-bearer-token", secret, "-mode=conversation"},
			wantCode: adacli.ExitError,
			wantText: "flag -conv-bearer-token requires",
		},
		{
			name:     "conv_flag_after_bool_flag_without_mode",
			args:     []string{"-receipt", "-conv-live", "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: "flag -conv-live requires",
		},
		{
			name:     "conv_flag_in_demo_mode",
			args:     []string{"-mode=demo", "-conv-mode=local", "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: "flag -conv-mode requires",
		},
		{
			name:     "conv_flag_before_self",
			args:     []string{"-conv-asr-auth-token=" + secret, "self"},
			wantCode: adacli.ExitError,
			wantText: "flag -conv-asr-auth-token requires",
		},
		{
			name:     "conv_mode_after_double_dash",
			args:     []string{"-mode=conversation", "--", "-conv-bearer-token=" + secret},
			wantCode: adacli.ExitError,
			wantText: `mode "conversation" is not installed`,
		},
		{
			name:     "eventum_unavailable",
			args:     []string{"-mode=eventum", "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: `ada: unavailable: mode "eventum" is not installed`,
		},
		{
			name:     "nectere_unavailable",
			args:     []string{"-mode=nectere", "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: `ada: unavailable: mode "nectere" is not installed`,
		},
		{
			name:     "adapters_unavailable",
			args:     []string{"-mode=adapters", "-state-dir=" + missingState},
			wantCode: adacli.ExitError,
			wantText: `ada: unavailable: mode "adapters" is not installed`,
		},
		{
			name: "adapters_subset_rejects_unregistered",
			args: []string{"-mode=nectere", "-state-dir=" + missingState},
			hooks: adacli.Hooks{Adapters: &adacli.AdapterDrillsHook{
				Modes: []string{adacli.ModeEventum},
				Run:   func(context.Context, io.Writer, string, string) error { return nil },
			}},
			wantCode: adacli.ExitError,
			wantText: `mode "nectere" is not installed`,
		},
		{
			name:     "unknown_non_conv_flag_remains_usage_error",
			args:     []string{"-bogus-flag=" + secret},
			wantCode: adacli.ExitUsage,
			wantText: "flag provided but not defined: -bogus-flag",
		},
		{
			name:     "unknown_mode_preserves_canonical_error",
			args:     []string{"-mode=unknown"},
			wantCode: adacli.ExitError,
			wantText: `ada: unknown -mode "unknown" (want demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self)`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := adacli.Run(t.Context(), adacli.Options{
				Args:    tc.args,
				Stdout:  &stdout,
				Stderr:  &stderr,
				Signals: []os.Signal{},
			}, tc.hooks)
			if code != tc.wantCode || stdout.Len() != 0 {
				t.Fatalf("code=%d (want %d) stdout=%q stderr=%q", code, tc.wantCode, stdout.String(), stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantText) {
				t.Fatalf("stderr=%q missing %q", stderr.String(), tc.wantText)
			}
			if strings.Contains(stderr.String(), secret) || strings.Contains(stdout.String(), secret) {
				t.Fatalf("secret leaked: stdout=%q stderr=%q", stdout.String(), stderr.String())
			}
			if tc.wantCode == adacli.ExitError && strings.Contains(stderr.String(), "flag provided but not defined") {
				t.Fatalf("unavailable capability misreported as unknown flag: %q", stderr.String())
			}
			if _, err := os.Stat(missingState); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("state dir unexpectedly touched: err=%v", err)
			}
		})
	}

	// -h before -conv-flag still shows help cleanly without leaking the secret.
	var stdout, stderr bytes.Buffer
	code := adacli.Run(t.Context(), adacli.Options{
		Args:    []string{"-h", "-conv-bearer-token=" + secret},
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, adacli.Hooks{})
	if code != adacli.ExitOK || stdout.Len() != 0 || strings.Contains(stderr.String(), secret) {
		t.Fatalf("-h before -conv-flag: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "Build flavor: core") {
		t.Fatalf("core help missing flavor line: %q", stderr.String())
	}
}

type failingSecretValue struct{}

func (failingSecretValue) String() string   { return "default-secret-val" }
func (failingSecretValue) Set(string) error { return errors.New("bad") }

func TestRunRedactsSecretDefaultsAndParseErrors(t *testing.T) {
	const (
		tokCanary = "hook-default-token-canary"
		urlCanary = "http://alice:urlpass-canary@127.0.0.1:9999"
		badCanary = "bad-passed-secret-canary"
	)
	hooks := adacli.Hooks{
		Conversation: &adacli.ConversationHook{
			BindFlags: func(fs *flag.FlagSet) {
				fs.String("conv-bearer-token", tokCanary, "bearer token")
				fs.String("conv-llm-endpoint", urlCanary, "llm endpoint")
				fs.String("conv-arm", "S0", "capture arm")
				fs.Var(failingSecretValue{}, "conv-api-key", "api key")
			},
			Run: func(context.Context, io.Writer) error { return nil },
		},
	}

	var stdout, stderr bytes.Buffer
	code := adacli.Run(t.Context(), adacli.Options{
		Name:    "ada-voice",
		Args:    []string{"-h"},
		Stdout:  &stdout,
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, hooks)
	if code != adacli.ExitOK || stdout.Len() != 0 {
		t.Fatalf("-h code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	for _, secret := range []string{tokCanary, "urlpass-canary", "default-secret-val"} {
		if strings.Contains(stderr.String(), secret) {
			t.Fatalf("-h leaked secret %q:\n%s", secret, stderr.String())
		}
	}
	if !strings.Contains(stderr.String(), `(default "S0")`) || !strings.Contains(stderr.String(), "Build flavor: voice") {
		t.Fatalf("-h missing non-secret default or flavor:\n%s", stderr.String())
	}

	stderr.Reset()
	code = adacli.Run(t.Context(), adacli.Options{
		Args:    []string{"-conv-api-key=" + badCanary},
		Stderr:  &stderr,
		Signals: []os.Signal{},
	}, hooks)
	if code != adacli.ExitUsage || strings.Contains(stderr.String(), badCanary) || strings.Contains(stderr.String(), tokCanary) || !strings.Contains(stderr.String(), "value redacted") {
		t.Fatalf("parse error on secret flag: code=%d stderr=%q", code, stderr.String())
	}
}

func TestHooksFlavorAvailabilityAndStaticBoundaries(t *testing.T) {
	if (adacli.Hooks{}).Flavor() != "core" {
		t.Fatalf("zero Hooks flavor = %q, want core", (adacli.Hooks{}).Flavor())
	}
	conv := &adacli.ConversationHook{
		BindFlags: func(*flag.FlagSet) {},
		Run:       func(context.Context, io.Writer) error { return nil },
	}
	adap := &adacli.AdapterDrillsHook{
		Modes: []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters},
		Run:   func(context.Context, io.Writer, string, string) error { return nil },
	}
	if (adacli.Hooks{Conversation: conv}).Flavor() != "voice" {
		t.Fatal("want voice")
	}
	if (adacli.Hooks{Adapters: adap}).Flavor() != "bridge" {
		t.Fatal("want bridge")
	}
	full := adacli.Hooks{Conversation: conv, Adapters: adap}
	if full.Flavor() != "full" || len(full.MissingModes()) != 0 || len(full.AvailableModes()) != 10 {
		t.Fatalf("full flavor=%q avail=%v missing=%v", full.Flavor(), full.AvailableModes(), full.MissingModes())
	}
	coreMissing := (adacli.Hooks{}).MissingModes()
	wantMissing := []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters, adacli.ModeConversation}
	if !slices.Equal(coreMissing, wantMissing) {
		t.Fatalf("core missing=%v want %v", coreMissing, wantMissing)
	}

	// Hooks must contain strictly the two optional inputs: Conversation and Adapters.
	ht := reflect.TypeFor[adacli.Hooks]()
	if ht.NumField() != 2 || ht.Field(0).Name != "Conversation" || ht.Field(1).Name != "Adapters" {
		t.Fatalf("Hooks fields changed: count=%d", ht.NumField())
	}

	// Production files in internal/adacli:
	// - hooks.go and run.go remain stdlib-only with no os/exec or os.Getenv/LookupEnv/Environ.
	// - All production files forbid init(), flag.CommandLine, plugin, unsafe, C,
	//   optional Ada/AC/Nectere packages, sharedstore, pgwire, mater/checkpoint,
	//   fencedstaging, and catena-labs.
	forbiddenSubstrings := []string{
		"github.com/WillBeebe/ada-conversation",
		"github.com/WillBeebe/nectere",
		"github.com/WillBeebe/ada/conversation",
		"github.com/WillBeebe/ada/adapters/nectere",
		"sharedstore",
		"pgwire",
		"mater/checkpoint",
		"fencedstaging",
		"catena-labs",
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		isHookDispatch := name == "hooks.go" || name == "run.go"
		for _, imp := range file.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if path == "C" || path == "plugin" || path == "unsafe" {
				t.Errorf("%s imports disallowed package %q", name, path)
			}
			if isHookDispatch {
				first, _, _ := strings.Cut(path, "/")
				if strings.Contains(first, ".") || path == "os/exec" {
					t.Errorf("%s imports disallowed package %q", name, path)
				}
			}
			for _, bad := range forbiddenSubstrings {
				if strings.Contains(path, bad) {
					t.Errorf("%s imports forbidden package %q (matched %q)", name, path, bad)
				}
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncDecl:
				if x.Recv == nil && x.Name.Name == "init" {
					t.Errorf("%s defines forbidden init()", name)
				}
			case *ast.SelectorExpr:
				if id, ok := x.X.(*ast.Ident); ok {
					if isHookDispatch && id.Name == "os" && (x.Sel.Name == "Getenv" || x.Sel.Name == "LookupEnv" || x.Sel.Name == "Environ") {
						t.Errorf("%s calls forbidden os.%s", name, x.Sel.Name)
					}
					if id.Name == "flag" && x.Sel.Name == "CommandLine" {
						t.Errorf("%s references forbidden flag.CommandLine", name)
					}
				}
			}
			return true
		})
	}
}
