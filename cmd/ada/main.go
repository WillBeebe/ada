// Command ada runs Catena's Mater host across projection (release reading +
// pinned Memoria watcher), rebuildable local memory, durable obligation,
// in-process conformance, live local Eventum/Nectere adapter verification,
// Ada Tatrix autonomous experiment supervision, and local Ada Conversation
// host modes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/WillBeebe/ada"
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
	mode := flag.String("mode", "demo", "run mode: demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation")
	timeout := flag.Duration("timeout", 10*time.Minute, "Tatrix/conversation deadline (0 disables deadline for watch-jobs or conversation serve)")
	receipt := flag.Bool("receipt", true, "include the synthetic acceptance receipt")
	var tatrixOpts tatrixCLIOptions
	bindTatrixFlags(flag.CommandLine, &tatrixOpts)
	convOpts := defaultConversationCLIOptions()
	bindConversationFlags(flag.CommandLine, &convOpts)
	flag.Parse()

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
	switch *mode {
	case "tatrix":
		err = runTatrixArgs(ctx, os.Stdout, tatrixOpts, flag.Args())
	case "conversation":
		err = runConversationHost(ctx, os.Stdout, convOpts)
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
		return fmt.Errorf("ada: unknown -mode %q (want demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation)", mode)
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
