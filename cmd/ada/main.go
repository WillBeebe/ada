// Command ada runs Catena's Mater host across projection (release reading +
// pinned Memoria watcher), rebuildable local memory, durable obligation,
// in-process conformance, live local Eventum/Nectere adapter verification,
// Ada Tatrix autonomous experiment supervision, and local Ada Conversation
// host modes.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/decision"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

const (
	firstPin  = "7cd14ecc0c8ea67696f491fdfcd4a08654ec0b91e50cb087bff6e51477417dbf"
	secondPin = "798280f7923e1fa61cb5ec0323d2cb353987d81cbd773138079f26da4bc3b023"
)

func main() {
	mode := flag.String("mode", "demo", "run mode: demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self")
	timeout := flag.Duration("timeout", 10*time.Minute, "Tatrix/conversation deadline (0 disables deadline for watch-jobs or conversation serve)")
	receipt := flag.Bool("receipt", true, "include the synthetic acceptance receipt")
	var tatrixOpts tatrixCLIOptions
	bindTatrixFlags(flag.CommandLine, &tatrixOpts)
	convOpts := defaultConversationCLIOptions()
	bindConversationFlags(flag.CommandLine, &convOpts)
	var selfOpts selfCLIOptions
	bindSelfFlags(flag.CommandLine, &selfOpts)
	flag.Parse()

	modeSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "mode" {
			modeSet = true
		}
	})
	args := flag.Args()
	selfMode := *mode == "self" || (!modeSet && len(args) > 0 && args[0] == "self")
	if selfMode && *mode != "self" {
		args = args[1:]
	}

	if *mode != "tatrix" && *mode != "conversation" {
		*timeout = 30 * time.Second
	}
	baseCtx, stopSig := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stopSig()
	ctx := baseCtx
	var cancel context.CancelFunc
	if *timeout > 0 {
		ctx, cancel = context.WithTimeout(baseCtx, *timeout)
		defer cancel()
	}

	var err error
	switch {
	case *mode == "tatrix":
		err = runTatrixArgs(ctx, os.Stdout, tatrixOpts, flag.Args())
	case *mode == "conversation":
		err = runConversationHost(ctx, os.Stdout, convOpts)
	case selfMode:
		var selfArgs []string
		selfArgs, tatrixOpts.StateDir, err = stripStateDirFlag(args, tatrixOpts.StateDir)
		if err == nil {
			err = runLocalSelf(ctx, os.Stdout, selfOpts, tatrixOpts.StateDir, selfArgs)
		}
	default:
		err = run(ctx, *mode, *receipt, tatrixOpts.StateDir)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func defaultLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     16,
		MaxBytes:     8192,
		PassTimeout:  time.Second,
		Reconcile:    time.Minute,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
}

func openMemoryHost(stateDir string) (*ada.MemoryHost, error) {
	if stateDir != "" {
		return ada.OpenMemoryHost(filepath.Join(stateDir, "memory"), "demo", "ada")
	}
	return ada.NewMemoryHost("demo", "ada")
}

func run(ctx context.Context, mode string, receipt bool, stateDir string) error {
	return runTo(ctx, os.Stdout, mode, receipt, stateDir)
}

func runTo(ctx context.Context, out io.Writer, mode string, receipt bool, stateDir string) error {
	switch mode {
	case "demo":
		return runDemo(ctx, out, receipt, stateDir)
	case "wake":
		return runWake(ctx, out, receipt, stateDir)
	case "watch":
		return runWatch(ctx, out)
	case "conformance":
		return runConformance(ctx, out, stateDir)
	case "eventum":
		return runEventumAdapter(ctx, out, stateDir)
	case "nectere":
		return runNectereAdapter(ctx, out, stateDir)
	case "adapters":
		return runAdapters(ctx, out, stateDir)
	case "conversation":
		return runConversationHost(ctx, out, defaultConversationCLIOptions())
	default:
		return fmt.Errorf("ada: unknown -mode %q (want demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self)", mode)
	}
}

func runDemo(ctx context.Context, out io.Writer, receipt bool, stateDir string) error {
	limits := defaultLimits()
	mh, err := openMemoryHost(stateDir)
	if err != nil {
		return err
	}
	aud, gen, err := ada.SeedDemoReleaseMemory(ctx, mh, receipt)
	if err != nil {
		return err
	}
	reader, err := mh.NewReadingView(aud, limits)
	if err != nil {
		return err
	}
	if err := replayProjection(ctx, out, reader, gen.Pin); err != nil {
		return err
	}
	return runWatch(ctx, out)
}

func runWake(ctx context.Context, out io.Writer, receipt bool, stateDir string) error {
	mh, err := openMemoryHost(stateDir)
	if err != nil {
		return err
	}
	aud, gen, err := ada.SeedDemoReleaseMemory(ctx, mh, receipt)
	if err != nil {
		return err
	}
	fw, err := mh.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]any{
		"mode":       "wake",
		"generation": gen.ID,
		"pin":        gen.Pin,
		"digest":     gen.Report.LogicalDigest,
		"reading":    fw,
	})
}

func runWatch(ctx context.Context, out io.Writer) error {
	room, err := ada.NewRoom(os.DirFS("testdata"), "demo", "test", 1, 2, defaultLimits())
	if err != nil {
		return err
	}
	return replayProjection(ctx, out, room, firstPin, secondPin)
}

func runConformance(ctx context.Context, out io.Writer, stateDir string) error {
	// 1. Compatibility golden vectors (3)
	if decision.Version(nil...) != "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b" ||
		decision.Version([]string{}...) != "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945" ||
		decision.Version("x", "<t>&") != "457214b5e9b2c8fa2cc24f943199d41a044eb55b11e48e7bc27c3313f90cd4ae" {
		return errors.New("conformance: compatibility golden vector mismatch")
	}

	// 2. Effect recovery truth table (20 rows)
	matrix := []struct {
		lookup effect.Lookup
		want   [4]effect.Disposition
	}{
		{effect.Applied, [4]effect.Disposition{effect.RecordApplied, effect.RecordApplied, effect.RecordApplied, effect.RecordApplied}},
		{effect.Rejected, [4]effect.Disposition{effect.RecordRejected, effect.RecordRejected, effect.RecordRejected, effect.RecordRejected}},
		{effect.Pending, [4]effect.Disposition{effect.Observe, effect.Observe, effect.Observe, effect.Observe}},
		{effect.ProvenAbsent, [4]effect.Disposition{effect.Hold, effect.Hold, effect.RetrySame, effect.RetrySame}},
		{effect.Uncertain, [4]effect.Disposition{effect.Hold, effect.Hold, effect.Hold, effect.RetrySame}},
	}
	for _, row := range matrix {
		for j, want := range row.want {
			r := effect.Replay{GateCurrent: j >= 2, DurableDeduplication: j%2 == 1}
			got := ada.ClassifyObligationRecovery(row.lookup, r)
			if cmp := effect.Compare(got, want, "cli-conformance"); !cmp.Match {
				return fmt.Errorf("conformance: recovery mismatch for %s %+v: got %q want %q", row.lookup, r, got, want)
			}
		}
	}

	// 3. Memory host build + wake + instant revocation
	mh, err := openMemoryHost(stateDir)
	if err != nil {
		return err
	}
	aud, gen, err := ada.SeedDemoReleaseMemory(ctx, mh, true)
	if err != nil {
		return err
	}
	fw, err := mh.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384})
	if err != nil || fw.Build != 18 || fw.Acceptance != "confirmed" || fw.Review != "unknown" {
		return fmt.Errorf("conformance: unexpected memory first wake: %+v err=%v", fw, err)
	}

	// 4. Durable Obligation lifecycle + outbox delivery
	obDir := ""
	if stateDir != "" {
		obDir = filepath.Join(stateDir, "obligation")
	}
	obScope := mater.Scope{Tenant: "demo", Application: "ada-conformance", Subject: "seat-a", Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(obDir, obScope, 100)
	if err != nil {
		return err
	}
	manifest := mater.ProfileManifest{
		Scope:             obScope,
		ProfileVersion:    "v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		Limits:            defaultLimits(),
		PermittedEvidence: []string{"intake-log"},
		AllowedRights:     []string{"plan", "dispatch"},
	}
	rx := ada.NewMemoryReceiver(true, 10)
	oh, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         store,
		Manifest:      manifest,
		Receiver:      rx,
		ModelVersion:  "demo-v1",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		return err
	}
	reqKey := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "conf-req-1"}
	reqBind := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "audit", BodyDigest: "sha256:conf"}
	reqSpec := ada.IntakeSpec{SlotName: "audit-slot", ActionKind: "verify", Payload: "build-18", MaxCost: 20, InputDigest: "sha256:in"}
	if _, _, err := oh.Submit(reqKey, reqBind, reqSpec); err != nil {
		return err
	}
	runDone := make(chan error, 1)
	go func() { runDone <- oh.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for len(store.Slots()) == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	gate, err := mater.NewWindowGate("evidence")
	if err != nil {
		return err
	}
	if err := gate.RecordFinal("evidence"); err != nil {
		return err
	}
	proof := mater.NewPurposeProof(obScope, reqBind.Purpose, reqSpec.InputDigest)
	outcomes, err := oh.DispatchPlanned(ctx, gate, proof)
	if err != nil {
		return err
	}
	if err := oh.Drain(ctx); err != nil {
		return err
	}
	if err := <-runDone; err != nil {
		return err
	}

	return json.NewEncoder(out).Encode(map[string]any{
		"mode":            "conformance",
		"compatibility":   "3/3",
		"recoveryMatrix":  "20/20",
		"memoryPin":       gen.Pin,
		"memoryBuild":     fw.Build,
		"obligationSlots": len(store.Slots()),
		"dispatchedCount": len(outcomes),
		"budgetAvailable": store.Budget().Available(),
		"status":          "ok",
	})
}

type projectionRunner[T any] interface {
	Run(context.Context) error
	Drain(context.Context) error
	Approve(string)
	Published() <-chan struct{}
	Current() (T, bool)
}

func replayProjection[T any](ctx context.Context, out io.Writer, v projectionRunner[T], pins ...string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- v.Run(ctx) }()
	for _, pin := range pins {
		v.Approve(pin)
		select {
		case <-v.Published():
			value, ok := v.Current()
			if !ok {
				return fmt.Errorf("approval changed while reading")
			}
			if err := json.NewEncoder(out).Encode(value); err != nil {
				return err
			}
		case err := <-finished:
			return fmt.Errorf("stopped before publication: %w", err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return v.Drain(ctx)
}

func stripStateDirFlag(args []string, stateDir string) ([]string, string, error) {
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

type roRevocationStore struct{ inner self.RevocationStore }

func (roRevocationStore) PutRevocation(context.Context, self.RevocationRecord) error {
	return self.NewError(self.DiagUnavailable, "read-only self session", self.ErrUnavailable)
}

func (r roRevocationStore) ListRevocations(ctx context.Context, s self.Subject, p string) ([]self.RevocationRecord, error) {
	return r.inner.ListRevocations(ctx, s, p)
}

func (r roRevocationStore) RevocationWatermark(ctx context.Context, s self.Subject, p string) (string, error) {
	return r.inner.RevocationWatermark(ctx, s, p)
}

type selfHostSessionFile struct {
	Schema         int                     `json:"schema"`
	Binding        self.ReadingBinding     `json:"binding"`
	HostState      self.HostState          `json:"hostState"`
	Ledger         self.LiveLedgerSnapshot `json:"ledger"`
	LedgerIsolated bool                    `json:"ledgerIsolated,omitempty"`
	Limits         self.Limits             `json:"limits"`
}

func checkNoSymlink(path string, wantDir bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return self.NewError(self.DiagUnavailable, "self inspection requires an initialized host state directory", self.ErrUnavailable)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	if wantDir {
		if !info.IsDir() {
			return self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
		}
	} else if !info.Mode().IsRegular() {
		return self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	return nil
}

func readLocalSelfSession(sessPath string, now time.Time) (selfHostSessionFile, [sha256.Size]byte, error) {
	var zero selfHostSessionFile
	var zeroDig [sha256.Size]byte
	linfo, err := os.Lstat(sessPath)
	if err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "self inspection requires an initialized host state directory", self.ErrUnavailable)
	}
	if !linfo.Mode().IsRegular() {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	if linfo.Size() > int64(self.MaxObjectBytes) {
		return zero, zeroDig, self.NewError(self.DiagBudgetExceeded, "host self session exceeds MaxObjectBytes", self.ErrUnavailable)
	}
	f, err := os.Open(sessPath)
	if err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "open host self session failed", self.ErrUnavailable)
	}
	defer func() { _ = f.Close() }()
	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(self.MaxObjectBytes)+1))
	if err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "read host self session failed", self.ErrUnavailable)
	}
	if len(raw) > self.MaxObjectBytes {
		return zero, zeroDig, self.NewError(self.DiagBudgetExceeded, "host self session exceeds MaxObjectBytes", self.ErrUnavailable)
	}
	var sf selfHostSessionFile
	if err := self.DecodeStrictJSON(raw, &sf); err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "invalid host self session", self.ErrUnavailable)
	}
	if sf.Schema != self.SchemaVersion {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "unsupported host self session schema", self.ErrUnavailable)
	}
	if sf.Binding.ValidUntil.IsZero() || !now.UTC().Before(sf.Binding.ValidUntil.UTC()) {
		return zero, zeroDig, self.NewError(self.DiagPinChanged, "host self session binding expired", self.ErrConflict)
	}
	return sf, sha256.Sum256(raw), nil
}

// localSelfSessionGuard coordinates read-only CLI inspection with an external
// host process that atomically replaces stateDir/self-session.json via rename
// while holding LOCK_EX on stateDir/self-session.lock (never unlinked).
type localSelfSessionGuard struct {
	mu            sync.Mutex
	stateDir      string
	lockPath      string
	sessPath      string
	hasInitial    bool
	initialDigest [sha256.Size]byte
	current       *selfHostSessionFile
	extras        map[string]pinnedOptionalFile
}

func acquireSharedSessionLock(ctx context.Context, lockPath string) (*os.File, error) {
	if linfo, err := os.Lstat(lockPath); err == nil {
		if !linfo.Mode().IsRegular() {
			return nil, self.NewError(self.DiagUnavailable, "invalid host self session lock path", self.ErrUnavailable)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, self.NewError(self.DiagUnavailable, "stat host self session lock failed", self.ErrUnavailable)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, self.NewError(self.DiagUnavailable, "open host self session lock failed", self.ErrUnavailable)
	}
	linfo, lerr := os.Lstat(lockPath)
	finfo, ferr := f.Stat()
	if lerr != nil || ferr != nil || !linfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, self.NewError(self.DiagUnavailable, "host self session lock changed or symlinked", self.ErrUnavailable)
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = f.Close()
			return nil, self.NewError(self.DiagUnavailable, "lock host self session failed", self.ErrUnavailable)
		}
		timer := time.NewTimer(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = f.Close()
			return nil, self.NewError(self.DiagOutcomeUncertain, "timed out waiting for host self session lock", self.ErrOutcomeUncertain)
		case <-timer.C:
		}
	}
}

func (g *localSelfSessionGuard) run(ctx context.Context, fn func(selfHostSessionFile) error) error {
	if err := ctx.Err(); err != nil {
		return self.NewError(self.DiagUnavailable, "self session cancelled", self.ErrUnavailable)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := checkNoSymlink(g.stateDir, true); err != nil {
		return err
	}
	lf, err := acquireSharedSessionLock(ctx, g.lockPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
		_ = lf.Close()
	}()
	sf, dig, err := readLocalSelfSession(g.sessPath, time.Now().UTC())
	if err != nil {
		return err
	}
	if !g.hasInitial {
		g.initialDigest = dig
		g.hasInitial = true
	} else if dig != g.initialDigest {
		return self.NewError(self.DiagPinChanged, "host self session changed during read", self.ErrConflict)
	}
	if err := g.verifyExtrasLocked(); err != nil {
		return err
	}
	g.current = &sf
	defer func() { g.current = nil }()
	return fn(sf)
}

type guardedSelfWriter struct {
	ctx   context.Context
	out   io.Writer
	guard atomic.Pointer[localSelfSessionGuard]
}

func (w *guardedSelfWriter) Write(p []byte) (int, error) {
	g := w.guard.Load()
	if g == nil {
		return 0, self.NewError(self.DiagUnavailable, "self output missing admission guard", self.ErrUnavailable)
	}
	var written int
	err := g.run(w.ctx, func(selfHostSessionFile) error {
		var werr error
		written, werr = w.out.Write(p)
		return werr
	})
	return written, err
}

func runLocalSelf(ctx context.Context, out io.Writer, opts selfCLIOptions, stateDir string, args []string) error {
	gw := &guardedSelfWriter{ctx: ctx, out: out}
	opts.OpenWithOptions = func(openCtx context.Context, parsed selfCLIOptions) (*selfCLISession, error) {
		sess, guard, err := openLocalSelfSessionWithOptions(openCtx, stateDir, parsed)
		if err != nil {
			return nil, err
		}
		gw.guard.Store(guard)
		return sess, nil
	}
	return runSelfArgs(ctx, gw, opts, args)
}

func openLocalSelfSessionWithGuard(ctx context.Context, stateDir string) (*selfCLISession, *localSelfSessionGuard, error) {
	return openLocalSelfSessionWithOptions(ctx, stateDir, selfCLIOptions{EnableSelf: true})
}

func openLocalSelfSessionWithOptions(ctx context.Context, stateDir string, opts selfCLIOptions) (*selfCLISession, *localSelfSessionGuard, error) {
	if strings.TrimSpace(stateDir) == "" {
		return nil, nil, self.NewError(self.DiagUnavailable, "self inspection requires -state-dir with a host-authenticated session", self.ErrUnavailable)
	}
	selfDir := filepath.Join(stateDir, "self")
	sessPath := filepath.Join(stateDir, "self-session.json")
	for _, check := range []struct {
		p   string
		dir bool
	}{
		{stateDir, true},
		{selfDir, true},
		{filepath.Join(selfDir, "heads"), true},
		{filepath.Join(selfDir, "bridge"), true},
		{sessPath, false},
	} {
		if err := checkNoSymlink(check.p, check.dir); err != nil {
			return nil, nil, err
		}
	}
	guard := &localSelfSessionGuard{
		stateDir: stateDir,
		lockPath: filepath.Join(stateDir, "self-session.lock"),
		sessPath: sessPath,
	}
	var sf selfHostSessionFile
	if err := guard.run(ctx, func(loaded selfHostSessionFile) error {
		sf = loaded
		return nil
	}); err != nil {
		return nil, nil, err
	}
	clock := func() time.Time { return time.Now().UTC() }
	store, err := localstore.Open(selfDir, localstore.WithClock(clock))
	if err != nil {
		return nil, nil, err
	}
	pubCfg, err := localstore.NewLocalPublisherConfig(store, nil)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	pubCfg.Clock = clock
	pub, err := self.NewLocalPublisher(pubCfg)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	if opts.EnableSelfDev || opts.EnableSelfReflection {
		return openLocalSelfHostSession(ctx, stateDir, opts, sf, store, pubCfg, pub, guard, clock)
	}
	reader, err := self.NewSelfReader(self.ReaderConfig{
		Flags:          self.FeatureFlags{Enabled: true},
		Generations:    pub.ReadOnly(),
		Revocations:    roRevocationStore{inner: pubCfg.Revocations},
		LedgerIsolated: sf.LedgerIsolated,
		Clock:          clock,
		AdmissionGuard: func(gctx context.Context, _ self.Audience, checkAndEmit func() error) error {
			return guard.run(gctx, func(selfHostSessionFile) error {
				return checkAndEmit()
			})
		},
		LiveHostState: func(context.Context, self.Audience) (self.HostState, error) {
			if guard.current == nil {
				return self.HostState{}, self.NewError(self.DiagOutcomeUncertain, "live host state requested outside admission guard", self.ErrOutcomeUncertain)
			}
			return guard.current.HostState.Clone(), nil
		},
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			if guard.current == nil {
				return self.LiveLedgerSnapshot{}, false, self.NewError(self.DiagOutcomeUncertain, "live ledger requested outside admission guard", self.ErrOutcomeUncertain)
			}
			return guard.current.Ledger.Clone(), guard.current.Ledger.Checkpoint != "", nil
		},
	})
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	exp, err := self.NewSelfExplainer(self.ExplainerConfig{Reader: reader})
	if err != nil {
		_ = reader.Close()
		_ = store.Close()
		return nil, nil, err
	}
	lim := sf.Limits
	if lim == (self.Limits{}) {
		lim = sf.Binding.Limits
	}
	if lim == (self.Limits{}) {
		lim = self.DefaultLimits()
	}
	return &selfCLISession{
		Reader:         reader,
		Explainer:      exp,
		Binding:        sf.Binding,
		LedgerIsolated: sf.LedgerIsolated,
		Limits:         lim,
		Close:          func() error { return errors.Join(reader.Close(), store.Close()) },
	}, guard, nil
}
