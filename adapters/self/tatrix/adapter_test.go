package tatrix_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	selftatrix "github.com/WillBeebe/ada/adapters/self/tatrix"
	adptatrix "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/self"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

func testAud(task string) self.Audience {
	return self.Audience{
		Tenant: "synth-tenant", Subject: "ada-01", Principal: "op-eval",
		Conversation: "conv-s7-1", Purpose: "development_eval", Task: task,
	}
}

func testRef(id, rev, scope string) *self.Ref {
	return &self.Ref{ID: id, Revision: rev, Digest: self.DigestBytes([]byte("ref:" + id + ":" + rev)), ScopeRef: scope}
}

func enabledFlags() self.FeatureFlags {
	return self.FeatureFlags{Enabled: true, DevelopmentReader: true}
}

type fakeRevReader struct {
	recs []self.RevocationRecord
	err  error
}

func (f fakeRevReader) ListRevocations(_ context.Context, _ self.Subject, _ string) ([]self.RevocationRecord, error) {
	if f.err != nil {
		return nil, f.err
	}
	return slices.Clone(f.recs), nil
}

// -----------------------------------------------------------------------------
// Static go/ast read-only guard over ada/adapters/self/tatrix production code.
// -----------------------------------------------------------------------------

var forbiddenImports = []string{
	"os", "os/exec", "os/signal", "net", "net/http", "net/netip", "net/url",
	"database/sql", "syscall", "unsafe", "plugin", "runtime/cgo", "C",
	"github.com/WillBeebe/nectere", "github.com/WillBeebe/eventum",
	"github.com/WillBeebe/pgwire", "github.com/WillBeebe/mater",
}

var forbiddenCallPrefixes = []string{
	"Takeover", "Evaluate", "Promote", "Launch", "Rollback", "Supersede",
	"Run", "Write", "Save", "Put", "Upsert", "SetExperiment", "Reconcile",
	"Confirm", "PinCandidate", "Create", "Remove", "Mkdir", "OpenFile",
	"AuthorizeNode",
}

var forbiddenCallExact = map[string]bool{
	"Plan": true, "Status": true, "Why": true, "Pause": true, "Resume": true,
	"ImportEvidence": true, "ApplyRevisions": true, "RecordLaunch": true,
	"RefreshShardSummary": true, "SeedPortfolio": true, "LoadOrInit": true,
	"AdoptCAS": true, "RollbackCAS": true, "CommitLaunch": true,
	"ClearPendingLaunch": true, "PollOnce": true, "Watch": true,
	"BumpRuntimeEpoch": true, "NewRolloutCoordinator": true, "NewClient": true,
	"NewFeedConsumer": true, "NewOfflineNectereTrial": true,
	"NewVerificationTrial": true, "NewCASStore": true,
	"NewRolloutLedgerStore": true, "ApplyNectereDefaults": true,
	"Advise": true, "Verify": true, "QuarantineTreatment": true,
	"WriteFile": true, "Rename": true, "Chmod": true, "Chown": true,
	"Symlink": true, "Link": true, "Truncate": true, "PutRevocation": true,
}

func checkReadOnlyASTFile(filename string, src any) []string {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, src, parser.ParseComments)
	if err != nil {
		return []string{fmt.Sprintf("%s: parse error: %v", filename, err)}
	}
	var violations []string
	guardedPkgs := map[string]bool{}
	for _, spec := range f.Imports {
		imp, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		alias := ""
		if spec.Name != nil {
			alias = spec.Name.Name
		} else {
			parts := strings.Split(imp, "/")
			alias = parts[len(parts)-1]
		}
		if imp == "github.com/WillBeebe/ada/tatrix" || imp == "github.com/WillBeebe/ada/adapters/tatrix" || imp == "os" {
			guardedPkgs[alias] = true
		}
		if strings.Contains(imp, "catena-labs") {
			violations = append(violations, fmt.Sprintf("%s: forbidden import %q", filename, imp))
			continue
		}
		for _, bad := range forbiddenImports {
			if imp == bad || strings.HasPrefix(imp, bad+"/") {
				violations = append(violations, fmt.Sprintf("%s: forbidden import %q", filename, imp))
			}
		}
	}
	checkName := func(pos token.Pos, name string) {
		if forbiddenCallExact[name] {
			violations = append(violations, fmt.Sprintf("%s:%d: forbidden symbol reference %q", filename, fset.Position(pos).Line, name))
			return
		}
		for _, pfx := range forbiddenCallPrefixes {
			if strings.HasPrefix(name, pfx) {
				violations = append(violations, fmt.Sprintf("%s:%d: forbidden symbol prefix %q (%s)", filename, fset.Position(pos).Line, name, pfx))
				return
			}
		}
	}
	dataFieldNames := map[string]bool{
		"Status": true, "Why": true, "ConfirmedAt": true, "RuntimeEpoch": true,
		"SupersededBy": true, "SupersededByID": true,
		"RollbackStatus": true, "RollbackReason": true, "RollbackRef": true,
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			switch fn := node.Fun.(type) {
			case *ast.SelectorExpr:
				checkName(fn.Sel.Pos(), fn.Sel.Name)
			case *ast.Ident:
				checkName(fn.Pos(), fn.Name)
			}
		case *ast.SelectorExpr:
			if id, ok := node.X.(*ast.Ident); ok && guardedPkgs[id.Name] {
				checkName(node.Sel.Pos(), node.Sel.Name)
				return true
			}
			if !dataFieldNames[node.Sel.Name] {
				checkName(node.Sel.Pos(), node.Sel.Name)
			}
		}
		return true
	})
	return violations
}

func TestTatrixAdapterASTReadOnlyGuard(t *testing.T) {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, de := range entries {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".go") || strings.HasSuffix(de.Name(), "_test.go") {
			continue
		}
		checked++
		if vs := checkReadOnlyASTFile(filepath.Join(dir, de.Name()), nil); len(vs) > 0 {
			t.Fatalf("read-only AST violations in %s:\n- %s", de.Name(), strings.Join(vs, "\n- "))
		}
	}
	if checked < 2 {
		t.Fatalf("expected >= 2 production files checked in adapters/self/tatrix, got %d", checked)
	}
}

func TestTatrixAdapterASTGuardCatchesViolations(t *testing.T) {
	badSnippets := []struct {
		name string
		code string
	}{
		{"import_os_exec", `package p; import _ "os/exec"`},
		{"import_net_http", `package p; import _ "net/http"`},
		{"import_syscall", `package p; import _ "syscall"`},
		{"import_unsafe", `package p; import _ "unsafe"`},
		{"import_os_write", `package p; import "os"; func f() { _ = os.WriteFile("x", nil, 0600) }`},
		{"tatrix_run", `package p; func f(t any) { t.Run(); t.RunWithOptions() }`},
		{"tatrix_plan_pause_resume", `package p; func f(t any) { t.Plan(); t.Pause(); t.Resume() }`},
		{"tatrix_import_apply_rollback", `package p; func f(t any) { t.ImportEvidence(); t.ApplyRevisions(); t.Rollback() }`},
		{"tatrix_cas_mutators", `package p; func f(c any) { c.LoadOrInit(); c.AdoptCAS(); c.RollbackCAS(); c.PinCandidateCAS() }`},
		{"tatrix_portfolio_mutators", `package p; func f(p any) { p.SavePortfolio(); p.SeedPortfolio(); p.RecordLaunch() }`},
		{"handoff_coordinator", `package p; func f(a any) { c := a.NewRolloutCoordinator(); c.LaunchExperiment(); c.ReconcileExperiment(); c.ConfirmCodeFold(); c.ConfirmFlagCleanup(); c.RollbackExperiment(); c.SupersedeExperiment() }`},
		{"client_mutators", `package p; func f(a any) { c := a.NewClient(); c.UpsertExperiment(); c.SetExperimentPct(); c.SetExperimentState(); c.EvaluateExperiments(); c.BumpRuntimeEpoch() }`},
		{"ledger_feed_trials", `package p; func f(a any) { a.NewFeedConsumer(); a.PollOnce(); a.Watch(); a.NewOfflineNectereTrial(); a.NewVerificationTrial(); a.Put(); a.CommitLaunch(); a.ClearPendingLaunch() }`},
		{"takeover_promote", `package p; func f(x any) { x.TakeoverActive(); x.PromoteCandidate() }`},
		{"status_why_locking", `package p; func f(t any) { t.Status(); t.Why() }`},
		{"uncalled_tatrix_status_fn", `package p; import core "github.com/WillBeebe/ada/tatrix"; var _ = core.Status`},
		{"uncalled_handoff_ctor", `package p; import adp "github.com/WillBeebe/ada/adapters/tatrix"; var _ = adp.NewRolloutCoordinator`},
	}
	for _, tc := range badSnippets {
		t.Run(tc.name, func(t *testing.T) {
			if vs := checkReadOnlyASTFile(tc.name+".go", tc.code); len(vs) == 0 {
				t.Fatalf("AST guard failed to catch %s", tc.name)
			}
		})
	}
}

func TestTatrixAdapterDarkByDefaultAndUnavailable(t *testing.T) {
	ctx := context.Background()
	aud := testAud("task-dark")
	t0 := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}

	// Default FeatureFlags{} -> DevelopmentReader is false.
	adp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: self.DefaultFeatureFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries, cov, err := adp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil || len(entries) != 0 || cov.Status != self.CoverageUnavailable || cov.Diagnostic != self.DiagUnavailable {
		t.Fatalf("expected disabled unavailable coverage, got entries=%v cov=%+v err=%v", entries, cov, err)
	}
	if _, _, err := adp.BuildInput(ctx, aud, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable from BuildInput while disabled, got %v", err)
	}
	snap, err := adp.OpenSnapshot(ctx, aud, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil || snap.Pin().Coverage != self.CoverageUnavailable || snap.Pin().Required {
		t.Fatalf("expected optional unavailable SnapshotCut while disabled, got pin=%+v err=%v", snap.Pin(), err)
	}

	// Enabled flag + SourceAvailable=false -> explicit CoverageUnavailable (not empty complete).
	availFalse := false
	unavailAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, SourceAvailable: &availFalse,
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, cov2, err := unavailAdp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil || cov2.Status != self.CoverageUnavailable {
		t.Fatalf("expected CoverageUnavailable when SourceAvailable=false, got cov=%+v err=%v", cov2, err)
	}

	// Missing/invalid limits fail closed; foreign audience fails with NewNotVisibleError.
	if _, _, err := unavailAdp.ReadDevelopment(ctx, aud, self.Limits{}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected invalid limits failure, got %v", err)
	}
	if _, _, err := unavailAdp.ReadDevelopment(ctx, testAud("task-other"), self.DefaultLimits()); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for foreign audience, got %v", err)
	}
}

func TestTatrixAdapterStandaloneModeFullLifecycleAndJSONLoad(t *testing.T) {
	ctx := context.Background()
	aud := testAud("task-standalone")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b"))}

	// Exercise read-only io/fs.FS JSON loaders (zero os writes).
	rawRep, _ := json.Marshal(coretatrix.Report{
		Campaign: "synth-verify-camp",
		Pin:      "eval-pin-standalone-1",
		Entries: []coretatrix.Entry{
			{ID: "n-01-proposed", Status: "waiting", Why: "awaiting human approval"},
			{
				ID: "n-02-prelim-adopt-rec", Status: "selected", Receipt: "rcpt-02", CandidatePin: "pin-02",
				Result: &coretatrix.Result{
					Decision: "adopt", Candidate: "cand-02", Evidence: string(self.DigestBytes([]byte("ev-02"))),
					Reason: "evaluator recommended adopt but no owner receipt exists", Cohort: "eval", HoldoutVerified: false,
					ControlMetrics:   &coretatrix.MetricSummary{Name: "wtu", Mean: 1.25, Unit: "WTU", Samples: 20},
					TreatmentMetrics: &coretatrix.MetricSummary{Name: "wtu", Mean: 1.05, Unit: "WTU", Samples: 20},
				},
			},
			{
				ID: "n-03-failed", Status: "blocked", Receipt: "rcpt-03", CandidatePin: "pin-03",
				Result: &coretatrix.Result{
					Decision: "retire", Evidence: string(self.DigestBytes([]byte("ev-03"))),
					Reason: "failed independent replication; abstentions preserved", Cohort: "eval",
				},
			},
			{
				ID: "n-04-inconclusive", Status: "blocked", Receipt: "rcpt-04", CandidatePin: "pin-04",
				Result: &coretatrix.Result{
					Decision: "inconclusive", Evidence: string(self.DigestBytes([]byte("ev-04"))),
					Reason: "bounded window expired without clear win", Cohort: "eval",
				},
			},
			{
				ID: "n-05-replicated", Status: "selected", Receipt: "rcpt-05", CandidatePin: "pin-05",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "cand-05", Evidence: string(self.DigestBytes([]byte("ev-05"))),
					Reason: "narrowed finding replicated on fresh holdout", Cohort: "eval", HoldoutVerified: true,
				},
			},
			{
				ID: "n-06-adopted", Status: "selected", Receipt: "rcpt-06", CandidatePin: "pin-06",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "cand-06", Evidence: string(self.DigestBytes([]byte("ev-06"))),
					Reason: "narrowed policy confirmed and owner-adopted", Cohort: "prod", HoldoutVerified: true,
				},
			},
			{
				ID: "n-07-withdrawn", Status: "selected", Receipt: "rcpt-07", CandidatePin: "pin-07",
				RollbackStatus: "rolled_back",
				Result:         &coretatrix.Result{Decision: "retire", Evidence: string(self.DigestBytes([]byte("ev-07"))), Reason: "rolled back"},
			},
			{
				ID: "n-08-superseded", Status: "selected", Receipt: "rcpt-08", CandidatePin: "pin-08",
				Result: &coretatrix.Result{Decision: "advance", Candidate: "cand-08", Evidence: string(self.DigestBytes([]byte("ev-08"))), Reason: "replaced by v2"},
			},
		},
	})
	rawStaging, _ := json.Marshal(coretatrix.StagingIndex{
		Version: 4, ControlDigest: "ctrl-v1", ControlPin: "pin-ctrl",
		Pins: map[string]coretatrix.CandidatePin{
			"pin-07": {PinDigest: "pin-07", NodeID: "n-07-withdrawn", Status: coretatrix.PinRolledBack, RollbackReason: "guardrail breach"},
			"pin-08": {PinDigest: "pin-08", NodeID: "n-08-superseded", Status: coretatrix.PinSuperseded},
		},
		RolledBackPins: map[string]string{"pin-07": "guardrail breach"},
	})
	rawPort, _ := json.Marshal(coretatrix.PortfolioState{
		Version: 1, SeedDigest: "seed-1", UpdatedAt: t0, Limits: coretatrix.DefaultPortfolioLimits(),
	})
	memFS := fstest.MapFS{
		"report.json":    {Data: rawRep},
		"staging.json":   {Data: rawStaging},
		"portfolio.json": {Data: rawPort},
	}
	bRep, err := selftatrix.ReadJSONFromFS(memFS, "report.json", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := selftatrix.DecodeStandaloneReportJSON(bRep, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	bStg, _ := selftatrix.ReadJSONFromFS(memFS, "staging.json", 1<<20)
	stg, err := selftatrix.DecodeStagingIndexJSON(bStg, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	bPort, _ := selftatrix.ReadJSONFromFS(memFS, "portfolio.json", 1<<20)
	port, err := selftatrix.DecodePortfolioStateJSON(bPort, 1<<20)
	if err != nil {
		t.Fatal(err)
	}

	cAdopt := testRef("claim-std-adopt", "r1", pk)
	receipt := selftatrix.StandaloneReceipt{
		Audience: aud, Report: rep, Staging: &stg, Portfolio: &port,
		ConfigRef: cfgA, ObservedAt: t0, EvaluatorPin: "eval-pin-standalone-1",
		Population: "go-standard", NarrowedScope: "narrowed standard Go checks",
		ExpiryReason: "window_cap_reached",
		NodeOwnerAdoptionRefs: map[string]self.Ref{
			"n-06-adopted": *testRef("owner-adopt-std-06", "r1", pk),
		},
		NodeNextClaimRefs: map[string]self.Ref{
			"n-06-adopted": *cAdopt,
		},
		NodeCounts: map[string]self.CompetenceCounts{
			"n-03-failed": {Pass: 2, Fail: 6, Abstain: 2, Eligible: 10, Incomplete: 1, Unit: "trials"},
		},
	}

	// Build at cfgB -> historical cfgA entries stay intact AND cfgB requires_revalidation appears!
	adp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(10 * time.Minute),
	}, []selftatrix.StandaloneReceipt{receipt}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries, cov, err := adp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ReadDevelopment(standalone): %v", err)
	}
	if cov.Status != self.CoverageComplete {
		t.Fatalf("expected CoverageComplete, got %+v", cov)
	}
	byID := map[string]self.DevelopmentEntry{}
	stageSet := map[self.DevelopmentStage]int{}
	for _, e := range entries {
		byID[e.ID] = e
		stageSet[e.Stage]++
	}
	if byID["standalone:synth-verify-camp:n-01-proposed"].Stage != self.DevProposed {
		t.Fatalf("n-01 must stay proposed, got %+v", byID["standalone:synth-verify-camp:n-01-proposed"])
	}
	if byID["standalone:synth-verify-camp:n-02-prelim-adopt-rec"].Stage != self.DevTested {
		t.Fatalf("evaluator adopt recommendation without OwnerAdoptionRef must NEVER become adopted, got %+v", byID["standalone:synth-verify-camp:n-02-prelim-adopt-rec"])
	}
	if byID["standalone:synth-verify-camp:n-03-failed"].Stage != self.DevTested {
		t.Fatalf("failed trial must stay tested, got %+v", byID["standalone:synth-verify-camp:n-03-failed"])
	}
	if byID["standalone:synth-verify-camp:n-04-inconclusive"].Stage != self.DevInconclusive {
		t.Fatalf("inconclusive trial must be inconclusive, got %+v", byID["standalone:synth-verify-camp:n-04-inconclusive"])
	}
	if byID["standalone:synth-verify-camp:n-05-replicated"].Stage != self.DevReplicated {
		t.Fatalf("holdout-verified trial without OwnerAdoptionRef must be replicated (not adopted), got %+v", byID["standalone:synth-verify-camp:n-05-replicated"])
	}
	if byID["standalone:synth-verify-camp:n-06-adopted"].Stage != self.DevAdopted {
		t.Fatalf("owner-reported adoption must be adopted, got %+v", byID["standalone:synth-verify-camp:n-06-adopted"])
	}
	if byID["standalone:synth-verify-camp:n-07-withdrawn"].Stage != self.DevWithdrawn {
		t.Fatalf("rolled-back pin must be withdrawn, got %+v", byID["standalone:synth-verify-camp:n-07-withdrawn"])
	}
	if byID["standalone:synth-verify-camp:n-08-superseded"].Stage != self.DevSuperseded {
		t.Fatalf("superseded pin must be superseded, got %+v", byID["standalone:synth-verify-camp:n-08-superseded"])
	}
	if stageSet[self.DevRequiresRevalidation] == 0 {
		t.Fatalf("model swap cfg-a -> cfg-b must emit requires_revalidation, got stages=%v", stageSet)
	}

	// Negative check 1: attempting to adopt an unverified/failed standalone entry fails closed.
	badAdopt := receipt
	badAdopt.Report.Entries = []coretatrix.Entry{{
		ID: "n-fail-adopt", Status: "blocked", Result: &coretatrix.Result{Decision: "retire", Evidence: "ev", Reason: "failed"},
	}}
	badAdopt.NodeOwnerAdoptionRefs = map[string]self.Ref{"n-fail-adopt": *testRef("bad-adopt", "r1", pk)}
	badAdp, _ := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
	}, []selftatrix.StandaloneReceipt{badAdopt}, nil, nil)
	if _, _, err := badAdp.ReadDevelopment(ctx, aud, self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for adopting failed standalone outcome, got %v", err)
	}

	// Negative check 2: NaN metric fails closed.
	nanRec := selftatrix.StandaloneReceipt{
		Audience: aud, ConfigRef: cfgA, ObservedAt: t0,
		Report: coretatrix.Report{
			Campaign: "nan-camp",
			Entries: []coretatrix.Entry{{
				ID: "n-nan", Status: "selected",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "c", Evidence: "ev", Reason: "ok",
					ControlMetrics: &coretatrix.MetricSummary{Name: "m", Mean: math.NaN(), Samples: 5},
				},
			}},
		},
	}
	nanAdp, _ := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
	}, []selftatrix.StandaloneReceipt{nanRec}, nil, nil)
	if _, _, err := nanAdp.ReadDevelopment(ctx, aud, self.DefaultLimits()); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected fail-closed error for NaN metric, got %v", err)
	}

	// Negative check 3: standalone missing evidence or unknown decision never promotes to pass/replicated/adopted.
	noEvRep := selftatrix.StandaloneReceipt{
		Audience: aud, ConfigRef: cfgA, ObservedAt: t0,
		Report: coretatrix.Report{
			Campaign: "noev-camp",
			Entries: []coretatrix.Entry{
				{ID: "n-noev-repl", Status: "selected", Result: &coretatrix.Result{Decision: "advance", Candidate: "c", Evidence: "", HoldoutVerified: true}},
				{ID: "n-unknown-dec", Status: "selected", Result: &coretatrix.Result{Decision: "mystery_verdict", Candidate: "c", Evidence: string(self.DigestBytes([]byte("ev-unk")))}},
			},
		},
	}
	noEvAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
	}, []selftatrix.StandaloneReceipt{noEvRep}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	noEvEntries, _, err := noEvAdp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil || len(noEvEntries) != 2 {
		t.Fatalf("noEv ReadDevelopment: entries=%+v err=%v", noEvEntries, err)
	}
	for _, e := range noEvEntries {
		if e.Stage != self.DevInconclusive {
			t.Fatalf("standalone missing-evidence/unknown-decision promoted to %q: %+v", e.Stage, e)
		}
	}
	noEvAdopt := noEvRep
	noEvAdopt.NodeOwnerAdoptionRefs = map[string]self.Ref{"n-noev-repl": *testRef("ad-noev", "r1", pk)}
	noEvAdoptAdp, _ := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
	}, []selftatrix.StandaloneReceipt{noEvAdopt}, nil, nil)
	if _, _, err := noEvAdoptAdp.ReadDevelopment(ctx, aud, self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for standalone adoption without evidence, got %v", err)
	}
}

func TestTatrixAdapterManagedNectereCohortModeAndProposedStudies(t *testing.T) {
	ctx := context.Background()
	aud := testAud("task-managed")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 17, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}
	cfgB := self.ConfigRef{ID: "cfg-b"}

	ledgerJSON, _ := json.Marshal(adptatrix.RolloutLedger{
		Version: 1,
		Records: map[string]adptatrix.ManagedRolloutRecord{
			"exp-draft":    {ExperimentID: "exp-draft", CurrentState: adptatrix.StateDraft, PolicyRev: "pol-1", UpdatedAt: t0},
			"exp-ramping":  {ExperimentID: "exp-ramping", CurrentState: adptatrix.StateRunning, CurrentPct: 25, PolicyRev: "pol-1", Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0}}, UpdatedAt: t0.Add(time.Minute)},
			"exp-bake":     {ExperimentID: "exp-bake", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, OutcomeClassification: adptatrix.OutcomeWin, PolicyRev: "pol-1", Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0}, adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", Reference: "pol-1", ConfirmedAt: t0.Add(2 * time.Minute)}}, UpdatedAt: t0.Add(2 * time.Minute)},
			"exp-adopted":  {ExperimentID: "exp-adopted", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, OutcomeClassification: adptatrix.OutcomeWin, PolicyRev: "pol-1", AllowedSourceKind: adptatrix.SourceKindProduct, Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0}, adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", Reference: "pol-1", ConfirmedAt: t0.Add(3 * time.Minute)}, adptatrix.StageCodeFold: {Stage: adptatrix.StageCodeFold, Status: "confirmed", Actor: "owner-ops", Reference: "git-sha-abc", ConfirmedAt: t0.Add(3 * time.Minute)}}, UpdatedAt: t0.Add(3 * time.Minute)},
			"exp-nowin":    {ExperimentID: "exp-nowin", CurrentState: adptatrix.StateRolledBack, OutcomeClassification: adptatrix.OutcomeInconclusive, ExpiryReason: "max_duration_sec", PolicyRev: "pol-1", Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageInconclusive: {Stage: adptatrix.StageInconclusive, Status: "returned_to_control", Reference: "max_duration_sec", ConfirmedAt: t0.Add(4 * time.Minute)}}, UpdatedAt: t0.Add(4 * time.Minute)},
			"exp-rollback": {ExperimentID: "exp-rollback", CurrentState: adptatrix.StateRolledBack, OutcomeClassification: adptatrix.OutcomeHarm, RollbackReason: "hard_error_spike", PolicyRev: "pol-1", Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageRollback: {Stage: adptatrix.StageRollback, Status: "rolled_back", Notes: "hard_error_spike", ConfirmedAt: t0.Add(5 * time.Minute)}}, UpdatedAt: t0.Add(5 * time.Minute)},
			"exp-super":    {ExperimentID: "exp-super", CurrentState: adptatrix.StateRolledBack, SupersededBy: "exp-v2", PolicyRev: "pol-1", UpdatedAt: t0.Add(6 * time.Minute)},
			"exp-drift":    {ExperimentID: "exp-drift", CurrentState: adptatrix.StateRunning, CurrentPct: 10, BaselineDigest: "base-2", PolicyRev: "pol-1", Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0}}, UpdatedAt: t0.Add(7 * time.Minute)},
			"exp-opengaps": {ExperimentID: "exp-opengaps", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, OutcomeClassification: adptatrix.OutcomeWin, PolicyRev: "pol-1", Receipts: map[string]adptatrix.StageConfirmation{adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0}}, UpdatedAt: t0.Add(8 * time.Minute)},
		},
	})
	ledger, err := selftatrix.DecodeRolloutLedgerJSON(ledgerJSON, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	statusRamping := adptatrix.ExperimentStatusResponse{
		Experiment: &adptatrix.ExperimentSpec{ID: "exp-ramping", State: adptatrix.StateRunning, TreatmentPct: 25},
		Evaluation: &adptatrix.ExperimentEvaluation{ExperimentID: "exp-ramping", Action: "ramp_up", Reason: "interim positive sequential evaluation"},
	}
	statusDriftJSON, _ := json.Marshal(adptatrix.ExperimentStatusResponse{
		Experiment: &adptatrix.ExperimentSpec{ID: "exp-drift", State: adptatrix.StateRunning, TreatmentPct: 10},
		Evaluation: &adptatrix.ExperimentEvaluation{ExperimentID: "exp-drift", EpochDriftWarning: true, Reason: "runtime epoch changed"},
	})
	statusDrift, err := selftatrix.DecodeExperimentStatusJSON(statusDriftJSON, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	statusOpenGaps := adptatrix.ExperimentStatusResponse{
		Experiment: &adptatrix.ExperimentSpec{ID: "exp-opengaps", State: adptatrix.StateGraduated, TreatmentPct: 100},
		OpenGaps:   2,
	}

	var managed []selftatrix.ManagedCohortRecord
	for id, rec := range ledger.Records {
		mc := selftatrix.ManagedCohortRecord{Audience: aud, Record: rec, ConfigRef: cfgA, ObservedAt: rec.UpdatedAt}
		if id == "exp-ramping" {
			mc.Status = &statusRamping
		}
		if id == "exp-drift" {
			mc.Status = &statusDrift
		}
		if id == "exp-opengaps" {
			mc.Status = &statusOpenGaps
		}
		managed = append(managed, mc)
	}
	study := self.ProposedStudySpec{
		Schema: self.SchemaVersion, ID: "study-human-review-1", Audience: aud,
		QuestionRef: testRef("q-1", "r1", pk), ControlRef: "ctrl-a", TreatmentRef: "trt-b",
		AssignmentEpoch: "ep-1", WorkloadDefinition: "review.go/standard",
		EvidencePermissions: []string{"lbl-eval"}, Metrics: []string{"wtu_consumed_est"},
		StopRules: []string{"hard_error_spike"}, EvaluatorPin: "eval-pin-1",
		HoldoutIdentity: "holdout-1", RollbackCriteria: "revert to ctrl-a",
		HumanReviewOnly: true, ProposedAt: t0.Add(9 * time.Minute),
	}

	adp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(15 * time.Minute),
	}, nil, managed, []self.ProposedStudySpec{study})
	if err != nil {
		t.Fatal(err)
	}
	entries, cov, err := adp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil || cov.Status != self.CoverageComplete {
		t.Fatalf("ReadDevelopment(managed): cov=%+v err=%v", cov, err)
	}
	byID := map[string]self.DevelopmentEntry{}
	for _, e := range entries {
		byID[e.ID] = e
	}
	checks := map[string]self.DevelopmentStage{
		"managed:exp-draft":    self.DevProposed,
		"managed:exp-ramping":  self.DevTested,
		"managed:exp-bake":     self.DevReplicated,
		"managed:exp-adopted":  self.DevAdopted,
		"managed:exp-nowin":    self.DevInconclusive,
		"managed:exp-rollback": self.DevWithdrawn,
		"managed:exp-super":    self.DevSuperseded,
		"managed:exp-drift":    self.DevRequiresRevalidation,
		"managed:exp-opengaps": self.DevInconclusive,
	}
	for id, want := range checks {
		if got, ok := byID[id]; !ok || got.Stage != want {
			t.Fatalf("%s: want stage %q, got ok=%v entry=%+v", id, want, ok, got)
		}
	}
	studies, _, err := adp.ProposedStudies(ctx, aud, self.DefaultLimits())
	if err != nil || len(studies) != 1 || studies[0].ID != study.ID || !studies[0].HumanReviewOnly || studies[0].AuthorizesLaunch() {
		t.Fatalf("unexpected ProposedStudies: %+v err=%v", studies, err)
	}
	// ProposedStudy must never be promoted into ReadDevelopment entries.
	if _, exists := byID[study.ID]; exists {
		t.Fatalf("ProposedStudySpec must never be promoted into DevelopmentEntry list")
	}

	// Anti-promotion guards on managed cohorts: adopting a breached, rollback-action,
	// or zero-pass (fail/abstain) cohort MUST fail closed with ErrUnauthorized.
	badAdoptCases := []struct {
		name string
		rec  selftatrix.ManagedCohortRecord
	}{
		{
			name: "owner_adopt_with_guardrail_breach",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-breach", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-breach", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					OpenGaps:   0,
					Evaluation: &adptatrix.ExperimentEvaluation{Action: "ramp_down", GuardrailBreaches: []string{"hard_error_spike"}, Reason: "hard error spike"},
				},
			},
		},
		{
			name: "owner_adopt_with_rollback_action",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-rb-act", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-rb-act", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					OpenGaps:   0,
					Evaluation: &adptatrix.ExperimentEvaluation{Action: "rollback", Reason: "eval recommended rollback"},
				},
			},
		},
		{
			name: "owner_adopt_with_zero_pass_failing_counts",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-fail-cnt", "r1", pk),
				Counts:           &self.CompetenceCounts{Eligible: 5, Pass: 0, Fail: 5, Unit: "trials"},
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-fail-cnt", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
			},
		},
		{
			name: "owner_adopt_with_abstain_only_counts",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-abs-cnt", "r1", pk),
				Counts:           &self.CompetenceCounts{Eligible: 5, Pass: 0, Abstain: 5, Unit: "trials"},
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-abs-cnt", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
			},
		},
		{
			name: "owner_adopt_with_status_only_inconclusive",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-status-inc", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-status-inc", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					OpenGaps:   0,
					Evaluation: &adptatrix.ExperimentEvaluation{OutcomeClassification: adptatrix.OutcomeInconclusive, Reason: "no clear win"},
				},
			},
		},
		{
			name: "owner_adopt_registration_only_missing_evaluation",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-reg-only", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-reg-only", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
			},
		},
		{
			name: "owner_adopt_with_unknown_eval_outcome",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-unk-out", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-adopt-unk-out", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					OpenGaps:   0,
					Evaluation: &adptatrix.ExperimentEvaluation{OutcomeClassification: "deferred_unknown", Reason: "unclassified"},
				},
			},
		},
		{
			name: "owner_adopt_cross_experiment_evaluation_with_matching_spec",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-cross-exp", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-a", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					Experiment: &adptatrix.ExperimentSpec{ID: "exp-a", State: adptatrix.StateBaking, TreatmentPct: 50},
					OpenGaps:   0,
					Evaluation: &adptatrix.ExperimentEvaluation{ExperimentID: "exp-b", OutcomeClassification: adptatrix.OutcomeWin, Action: "graduate", Reason: "exp-b won"},
				},
			},
		},
		{
			name: "owner_adopt_cross_experiment_evaluation_nil_spec",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-cross-exp-nilspec", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-a", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					Experiment: nil,
					OpenGaps:   0,
					Evaluation: &adptatrix.ExperimentEvaluation{ExperimentID: "exp-b", OutcomeClassification: adptatrix.OutcomeWin, Action: "graduate", Reason: "exp-b won"},
				},
			},
		},
		{
			name: "owner_adopt_cross_experiment_policy_nil_spec",
			rec: selftatrix.ManagedCohortRecord{
				Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
				OwnerAdoptionRef: testRef("adopt-cross-pol", "r1", pk),
				Record: adptatrix.ManagedRolloutRecord{
					ExperimentID: "exp-a", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
					Receipts: map[string]adptatrix.StageConfirmation{
						adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
					},
					UpdatedAt: t0,
				},
				Status: &adptatrix.ExperimentStatusResponse{
					Policy: &adptatrix.ManagementPolicy{ExperimentID: "exp-b", OutcomeClassification: adptatrix.OutcomeWin},
				},
			},
		},
	}
	for _, tc := range badAdoptCases {
		t.Run(tc.name, func(t *testing.T) {
			badAdp, err := selftatrix.NewAdapter(selftatrix.Config{
				Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(time.Minute),
			}, nil, []selftatrix.ManagedCohortRecord{tc.rec}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := badAdp.ReadDevelopment(ctx, aud, self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
				t.Fatalf("%s: expected ErrUnauthorized, got %v", tc.name, err)
			} else {
				var se *self.SuiError
				if !errors.As(err, &se) || se.Code != self.DiagConflict {
					t.Fatalf("%s: expected DiagConflict, got %v", tc.name, err)
				}
			}
		})
	}

	// Cross-experiment Evaluation.ExperimentID mismatch on bake replication (both with
	// matching Status.Experiment and with nil Status.Experiment) MUST fail closed with DiagConflict.
	for _, nilSpec := range []bool{false, true} {
		var expSpec *adptatrix.ExperimentSpec
		if !nilSpec {
			expSpec = &adptatrix.ExperimentSpec{ID: "exp-bake-a", State: adptatrix.StateGraduated, TreatmentPct: 100}
		}
		crossBake := selftatrix.ManagedCohortRecord{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-bake-a", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0,
			},
			Status: &adptatrix.ExperimentStatusResponse{
				Experiment: expSpec,
				Evaluation: &adptatrix.ExperimentEvaluation{ExperimentID: "exp-bake-b", OutcomeClassification: adptatrix.OutcomeWin, Action: "graduate"},
			},
		}
		cbAdp, err := selftatrix.NewAdapter(selftatrix.Config{
			Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(time.Minute),
		}, nil, []selftatrix.ManagedCohortRecord{crossBake}, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = cbAdp.ReadDevelopment(ctx, aud, self.DefaultLimits())
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagConflict || !errors.Is(err, self.ErrConflict) {
			t.Fatalf("crossBake (nilSpec=%v): expected DiagConflict/ErrConflict, got %v", nilSpec, err)
		}
	}

	// Revoked upstream Evaluation.ExperimentID ("exp-rev-b") MUST be pre-filtered silently
	// without surfacing a mismatch error oracle (matches absent world byte-for-byte).
	revCross := selftatrix.ManagedCohortRecord{
		Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
		OwnerAdoptionRef: testRef("adopt-rev-cross", "r1", pk),
		Record: adptatrix.ManagedRolloutRecord{
			ExperimentID: "exp-rev-a", CurrentState: adptatrix.StateBaking, CurrentPct: 50, PolicyRev: "pol-1",
			Receipts: map[string]adptatrix.StageConfirmation{
				adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
			},
			UpdatedAt: t0,
		},
		Status: &adptatrix.ExperimentStatusResponse{
			Experiment: &adptatrix.ExperimentSpec{ID: "exp-rev-a", State: adptatrix.StateBaking, TreatmentPct: 50},
			Evaluation: &adptatrix.ExperimentEvaluation{ExperimentID: "exp-rev-b", OutcomeClassification: adptatrix.OutcomeWin, Action: "graduate"},
		},
	}
	revCrossAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(time.Minute),
		Revocations: []self.RevocationRecord{{
			Schema: self.SchemaVersion, ID: "rev-exp-b", Subject: aud.SubjectID(), Partition: pk,
			SourceID: self.TatrixSourceKey, RecordID: "exp-rev-b", Revision: 1, RevokedAt: t0.Add(time.Second),
		}},
	}, nil, []selftatrix.ManagedCohortRecord{revCross}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rcEntries, rcCov, err := revCrossAdp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil || len(rcEntries) != 0 || rcCov.Status != self.CoverageComplete {
		t.Fatalf("revoked cross-experiment evaluation leaked error or entry: entries=%+v cov=%+v err=%v", rcEntries, rcCov, err)
	}

	// Replication, positive-evidence, and holdout integrity guards on managed cohorts:
	// (a) bakeConfirmed with guardrail breach or zero-pass counts stays DevTested/fail;
	// (b) unconfirmed StateGraduated at 100% without bakeConfirmed or mc.HoldoutID never fabricates bake-holdout;
	// (c) status-only OutcomeInconclusive (even with bakeConfirmed/codeFoldConfirmed) stays DevInconclusive;
	// (d) registration-only cohort with nil Status + nil Counts stays DevProposed (not verified DevTested);
	// (e) bakeConfirmed(+codeFoldConfirmed) without positive independent evidence stays DevInconclusive;
	// (f) unknown Evaluation.OutcomeClassification with bakeConfirmed stays DevInconclusive.
	guardManaged := []selftatrix.ManagedCohortRecord{
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0,
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-bake-breach", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0,
			},
			Status: &adptatrix.ExperimentStatusResponse{
				OpenGaps:   0,
				Evaluation: &adptatrix.ExperimentEvaluation{Action: "ramp_down", GuardrailBreaches: []string{"hard_latency_spike"}, Reason: "latency breach"},
			},
		},
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(time.Second),
			Counts: &self.CompetenceCounts{Eligible: 4, Pass: 0, Fail: 4, Unit: "trials"},
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-bake-zeropass", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0.Add(time.Second),
			},
		},
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(2 * time.Second),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-grad-unconfirmed", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, OutcomeClassification: adptatrix.OutcomeWin, PolicyRev: "pol-1",
				UpdatedAt: t0.Add(2 * time.Second),
			},
		},
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(3 * time.Second),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-bake-status-inc", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
					adptatrix.StageCodeFold:       {Stage: adptatrix.StageCodeFold, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0.Add(3 * time.Second),
			},
			Status: &adptatrix.ExperimentStatusResponse{
				OpenGaps:   0,
				Evaluation: &adptatrix.ExperimentEvaluation{OutcomeClassification: adptatrix.OutcomeInconclusive, Reason: "status inconclusive"},
			},
		},
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(4 * time.Second),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-reg-only-no-eval", CurrentState: adptatrix.StateBaking, CurrentPct: 25, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageRegistration: {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0.Add(4 * time.Second),
			},
		},
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(5 * time.Second),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-codefold-no-positive", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
					adptatrix.StageCodeFold:       {Stage: adptatrix.StageCodeFold, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0.Add(5 * time.Second),
			},
		},
		{
			Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(6 * time.Second),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-bake-unknown-outcome", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, PolicyRev: "pol-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
				},
				UpdatedAt: t0.Add(6 * time.Second),
			},
			Status: &adptatrix.ExperimentStatusResponse{
				OpenGaps:   0,
				Evaluation: &adptatrix.ExperimentEvaluation{OutcomeClassification: "mystery_state", Reason: "unclassified"},
			},
		},
	}
	guardAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(time.Minute),
	}, nil, guardManaged, nil)
	if err != nil {
		t.Fatal(err)
	}
	gbi, _, err := guardAdp.BuildInput(ctx, aud, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildInput(guardManaged): %v", err)
	}
	gByID := map[string]self.DevelopmentRecordInput{}
	for _, r := range gbi.Records {
		gByID[r.Entry.ID] = r
	}
	if r := gByID["managed:exp-bake-breach"]; r.Entry.Stage != self.DevTested || r.Outcome.Disposition != self.DevDispositionFail {
		t.Fatalf("exp-bake-breach promoted instead of preserving fail: stage=%q disp=%q", r.Entry.Stage, r.Outcome.Disposition)
	}
	if r := gByID["managed:exp-bake-zeropass"]; r.Entry.Stage != self.DevTested || r.Outcome.Disposition != self.DevDispositionFail {
		t.Fatalf("exp-bake-zeropass promoted instead of preserving fail: stage=%q disp=%q", r.Entry.Stage, r.Outcome.Disposition)
	}
	if r := gByID["managed:exp-grad-unconfirmed"]; r.Entry.Stage != self.DevTested || r.Entry.HoldoutRef != nil || r.Outcome.HoldoutID != "" {
		t.Fatalf("exp-grad-unconfirmed fabricated holdout or promoted to replicated: entry=%+v outcome=%+v", r.Entry, r.Outcome)
	}
	if r := gByID["managed:exp-bake-status-inc"]; r.Entry.Stage != self.DevInconclusive || r.Outcome.Disposition != self.DevDispositionInconclusive {
		t.Fatalf("exp-bake-status-inc promoted despite status-only inconclusive: stage=%q disp=%q", r.Entry.Stage, r.Outcome.Disposition)
	}
	if r := gByID["managed:exp-reg-only-no-eval"]; r.Entry.Stage != self.DevProposed || r.Outcome.VerifiedIndependent {
		t.Fatalf("exp-reg-only-no-eval fabricated verified trial from registration alone: stage=%q verified=%v", r.Entry.Stage, r.Outcome.VerifiedIndependent)
	}
	if r := gByID["managed:exp-codefold-no-positive"]; r.Entry.Stage != self.DevInconclusive || r.Outcome.Disposition != self.DevDispositionInconclusive {
		t.Fatalf("exp-codefold-no-positive promoted without positive independent evidence: stage=%q disp=%q", r.Entry.Stage, r.Outcome.Disposition)
	}
	if r := gByID["managed:exp-bake-unknown-outcome"]; r.Entry.Stage != self.DevInconclusive || r.Outcome.Disposition != self.DevDispositionInconclusive {
		t.Fatalf("exp-bake-unknown-outcome promoted despite unknown classification: stage=%q disp=%q", r.Entry.Stage, r.Outcome.Disposition)
	}
}

func TestTatrixAdapterC10IsolationRevocationUncertaintyAndProjectionBuilder(t *testing.T) {
	ctx := context.Background()
	audA := testAud("task-a")
	audB := testAud("task-b")
	pkA := audA.PartitionKey()
	t0 := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}

	visibleRec := selftatrix.StandaloneReceipt{
		Audience: audA, ConfigRef: cfgA, ObservedAt: t0,
		Report: coretatrix.Report{
			Campaign: "camp-a", Pin: "pin-a",
			Entries: []coretatrix.Entry{{
				ID: "node-a", Status: "selected", Receipt: "rcpt-a", CandidatePin: "cand-pin-a",
				Result: &coretatrix.Result{Decision: "advance", Candidate: "c-a", Evidence: string(self.DigestBytes([]byte("a"))), Reason: "ok", HoldoutVerified: true},
			}},
		},
	}
	foreignRec := selftatrix.StandaloneReceipt{
		Audience: audB, ConfigRef: cfgA, ObservedAt: t0,
		Report: coretatrix.Report{
			Campaign: "camp-secret-b", Pin: "pin-b",
			Entries: []coretatrix.Entry{{
				ID: "node-b-secret", Status: "selected", Receipt: "rcpt-b", CandidatePin: "cand-pin-b",
				Result: &coretatrix.Result{Decision: "advance", Candidate: "c-b", Evidence: string(self.DigestBytes([]byte("b"))), Reason: "secret"},
			}},
		},
	}
	revokedTrial := selftatrix.StandaloneReceipt{
		Audience: audA, ConfigRef: cfgA, ObservedAt: t0.Add(time.Second),
		NextClaimRef: testRef("claim-rev-root", "r1", pkA),
		Report: coretatrix.Report{
			Campaign: "camp-rev", Pin: "pin-rev",
			Entries: []coretatrix.Entry{{
				ID: "node-rev", Status: "selected", Receipt: "rcpt-rev", CandidatePin: "cand-pin-revoked",
				Result: &coretatrix.Result{Decision: "advance", Candidate: "c-rev", Evidence: string(self.DigestBytes([]byte("r"))), Reason: "revoked", HoldoutVerified: true},
			}},
		},
	}
	revokedDownstream := selftatrix.ManagedCohortRecord{
		Audience: audA, ConfigRef: cfgA, ObservedAt: t0.Add(2 * time.Second),
		PreviousClaimRef: testRef("claim-rev-root", "r1", pkA),
		OwnerAdoptionRef: testRef("adopt-rev-child", "r1", pkA),
		Record: adptatrix.ManagedRolloutRecord{
			ExperimentID: "exp-rev-child", CurrentState: adptatrix.StateGraduated, CurrentPct: 100, OutcomeClassification: adptatrix.OutcomeWin, PolicyRev: "pol-1",
			Receipts: map[string]adptatrix.StageConfirmation{
				adptatrix.StageRegistration:   {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: t0},
				adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", ConfirmedAt: t0},
			},
			UpdatedAt: t0.Add(2 * time.Second),
		},
	}
	revRec := self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-cand-pin", Subject: audA.SubjectID(), Partition: pkA,
		SourceID: self.TatrixSourceKey, RecordID: "cand-pin-revoked", Revision: 1, RevokedAt: t0.Add(3 * time.Second),
	}

	adpWithHidden, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(5 * time.Second),
		RevocationReader: fakeRevReader{recs: []self.RevocationRecord{revRec}},
	}, []selftatrix.StandaloneReceipt{visibleRec, foreignRec, revokedTrial}, []selftatrix.ManagedCohortRecord{revokedDownstream}, nil)
	if err != nil {
		t.Fatal(err)
	}
	adpAbsent, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(5 * time.Second),
	}, []selftatrix.StandaloneReceipt{visibleRec}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	e1, c1, err := adpWithHidden.ReadDevelopment(ctx, audA, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	e2, c2, err := adpAbsent.ReadDevelopment(ctx, audA, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := self.CanonicalJSON(struct {
		E []self.DevelopmentEntry
		C self.SourceCoverage
	}{e1, c1})
	b2, _ := self.CanonicalJSON(struct {
		E []self.DevelopmentEntry
		C self.SourceCoverage
	}{e2, c2})
	if !bytes.Equal(b1, b2) {
		t.Fatalf("C10/C06 leak in ReadDevelopment:\nwith=%s\nabs=%s", b1, b2)
	}

	// OpenSnapshot + ProjectionBuilder + DevelopmentReducer end-to-end parity!
	snap1, err := adpWithHidden.OpenSnapshot(ctx, audA, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer snap1.Close()
	snap2, err := adpAbsent.OpenSnapshot(ctx, audA, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	if snap1.Pin().Digest != snap2.Pin().Digest {
		t.Fatalf("C10/C06 leak in OpenSnapshot Pin digest: %s != %s", snap1.Pin().Digest, snap2.Pin().Digest)
	}

	reg, err := self.NewFacetRegistry(
		self.DefaultFacetReducer(self.FacetIdentity),
		self.DefaultFacetReducer(self.FacetKnowledge),
		self.DefaultFacetReducer(self.FacetIntentions),
		self.DefaultFacetReducer(self.FacetCapabilities),
		self.DefaultFacetReducer(self.FacetRelationships),
		self.DefaultFacetReducer(self.FacetOperations),
		self.NewDevelopmentReducer(self.TatrixSourceKey),
	)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := self.NewProjectionBuilder(reg, "sui-s7-test/v1")
	if err != nil {
		t.Fatal(err)
	}
	cut := self.Cut{
		Subject: audA.SubjectID(), Partition: pkA, ApprovedManifestDigest: self.DigestBytes([]byte("m")),
		MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		ConfigRef: cfgA, AsOf: t0.Add(5 * time.Second),
		SourcePins:          []self.SourcePin{snap1.Pin()},
		RevocationWatermark: "rev:v1:1:abc",
	}
	res1, err := pb.BuildWithOptions(ctx, cut, map[string]self.SnapshotCut{self.TatrixSourceKey: snap1}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions(1): %v", err)
	}
	res2, err := pb.BuildWithOptions(ctx, cut, map[string]self.SnapshotCut{self.TatrixSourceKey: snap2}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions(2): %v", err)
	}
	if err := self.CompareGenerations(res1.Generation, res2.Generation); err != nil {
		t.Fatalf("CompareGenerations failed between hidden/revoked and absent worlds: %v", err)
	}

	// Revocation uncertainty & RevocationReader error fail closed with DiagOutcomeUncertain.
	uncAdp, _ := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
		RevocationUncertain: func(context.Context, self.Audience) (bool, error) { return true, nil },
	}, []selftatrix.StandaloneReceipt{visibleRec}, nil, nil)
	if _, _, err := uncAdp.ReadDevelopment(ctx, audA, self.DefaultLimits()); err == nil {
		t.Fatalf("expected fail-closed error on revocation uncertainty")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagOutcomeUncertain {
			t.Fatalf("expected DiagOutcomeUncertain, got %v", err)
		}
	}
	errRevAdp, _ := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
		RevocationReader: fakeRevReader{err: errors.New("store unreachable")},
	}, []selftatrix.StandaloneReceipt{visibleRec}, nil, nil)
	if _, _, err := errRevAdp.ReadDevelopment(ctx, audA, self.DefaultLimits()); err == nil {
		t.Fatalf("expected fail-closed error when RevocationReader errors")
	}

	// Revoked source matches SourceAvailable=false byte-for-byte across all methods (C10).
	falseVal := false
	unavailAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(5 * time.Second),
		SourceAvailable: &falseVal,
	}, []selftatrix.StandaloneReceipt{visibleRec}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	srcRev := self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-tatrix-src", Subject: audA.SubjectID(), Partition: pkA,
		SourceID: self.TatrixSourceKey, Revision: 1, RevokedAt: t0.Add(3 * time.Second),
	}
	revSrcAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(5 * time.Second),
		RevocationReader: fakeRevReader{recs: []self.RevocationRecord{srcRev}},
	}, []selftatrix.StandaloneReceipt{visibleRec}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ue, uc, uerr := unavailAdp.ReadDevelopment(ctx, audA, self.DefaultLimits())
	re, rc, rerr := revSrcAdp.ReadDevelopment(ctx, audA, self.DefaultLimits())
	if uerr != nil || rerr != nil || len(ue) != 0 || len(re) != 0 || uc != rc {
		t.Fatalf("source revocation diverged from unavailable in ReadDevelopment: unavail=(%v,%+v,%v) rev=(%v,%+v,%v)", ue, uc, uerr, re, rc, rerr)
	}
	_, ubc, uberr := unavailAdp.BuildInput(ctx, audA, self.DefaultLimits())
	_, rbc, rberr := revSrcAdp.BuildInput(ctx, audA, self.DefaultLimits())
	if !errors.Is(uberr, self.ErrUnavailable) || !errors.Is(rberr, self.ErrUnavailable) || ubc != rbc {
		t.Fatalf("source revocation diverged from unavailable in BuildInput: unavail=(%+v,%v) rev=(%+v,%v)", ubc, uberr, rbc, rberr)
	}
	usnap, err := unavailAdp.OpenSnapshot(ctx, audA, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer usnap.Close()
	rsnap, err := revSrcAdp.OpenSnapshot(ctx, audA, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer rsnap.Close()
	if usnap.Pin() != rsnap.Pin() {
		t.Fatalf("source revocation diverged from unavailable in OpenSnapshot Pin: %+v != %+v", usnap.Pin(), rsnap.Pin())
	}

	// Truncation under tight limits reconciles coverage to a single CoveragePartial entry (no Complete+Partial conflict).
	secondRec := visibleRec
	secondRec.ObservedAt = t0.Add(10 * time.Second)
	secondRec.Report.Campaign = "camp-a-2"
	secondRec.Report.Entries = []coretatrix.Entry{{
		ID: "node-a2", Status: "selected", Receipt: "rcpt-a2", CandidatePin: "cand-pin-a2",
		Result: &coretatrix.Result{Decision: "advance", Candidate: "c-a2", Evidence: string(self.DigestBytes([]byte("a2"))), Reason: "ok2", HoldoutVerified: true},
	}}
	truncAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(time.Minute),
	}, []selftatrix.StandaloneReceipt{visibleRec, secondRec}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	tightLim := self.DefaultLimits()
	tightLim.MaxItems = 1
	tsnap, err := truncAdp.OpenSnapshot(ctx, audA, self.TatrixSourceKey, tightLim)
	if err != nil {
		t.Fatal(err)
	}
	defer tsnap.Close()
	tcut := cut
	tcut.AsOf = t0.Add(time.Minute)
	tcut.SourcePins = []self.SourcePin{tsnap.Pin()}
	tres, err := pb.BuildWithOptions(ctx, tcut, map[string]self.SnapshotCut{self.TatrixSourceKey: tsnap}, tightLim, self.BuildOptions{})
	if err != nil {
		t.Fatalf("ProjectionBuilder truncated build failed: %v", err)
	}
	var tf self.DevelopmentFacet
	if err := json.Unmarshal(tres.Payloads[self.FacetDevelopment].CanonicalJSON, &tf); err != nil {
		t.Fatal(err)
	}
	if !tf.Truncated || len(tf.Entries) != 1 || len(tf.Coverage) != 1 || tf.Coverage[0].Status != self.CoveragePartial {
		t.Fatalf("expected single reconciled CoveragePartial on truncated build, got truncated=%v entries=%d cov=%+v", tf.Truncated, len(tf.Entries), tf.Coverage)
	}

	// Defensive deep-copy check: mutating caller structs after NewAdapter does not mutate outputs.
	mutSlice := []selftatrix.StandaloneReceipt{visibleRec}
	safeAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: audA, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(time.Minute),
	}, mutSlice, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	mutSlice[0].Report.Entries[0].Result.Reason = "MUTATED_CALLER"
	gotSafe, _, err := safeAdp.ReadDevelopment(ctx, audA, self.DefaultLimits())
	if err != nil || len(gotSafe) != 1 || strings.Contains(gotSafe[0].ChangeReason, "MUTATED_CALLER") {
		t.Fatalf("caller mutation leaked into Adapter: %+v err=%v", gotSafe, err)
	}
}

func TestTatrixAdapterDerivedRevalidationReplayAndControlDigestSuppression(t *testing.T) {
	ctx := context.Background()
	aud := testAud("task-replay-rev")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 19, 30, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	cfgA := self.ConfigRef{ID: "cfg-a"}
	cfgB := self.ConfigRef{ID: "cfg-b"}
	cfgC := self.ConfigRef{ID: "cfg-c"}

	adoptedRec := selftatrix.StandaloneReceipt{
		Audience: aud, ConfigRef: cfgA, ObservedAt: t0,
		OwnerAdoptionRef: testRef("adopt-replay-a", "r1", pk),
		NextClaimRef:     testRef("claim-replay-a", "r1", pk),
		ControlDigest:    string(self.DigestBytes([]byte("ctrl-replay-ok"))),
		Report: coretatrix.Report{
			Campaign: "camp-replay", Pin: "pin-replay",
			Entries: []coretatrix.Entry{{
				ID: "node-adopted", Status: "selected", Receipt: "rcpt-replay", CandidatePin: "cand-replay",
				Result: &coretatrix.Result{
					Decision: "adopt", Candidate: "c-replay",
					Evidence: string(self.DigestBytes([]byte("ev-replay"))), Reason: "verified", HoldoutVerified: true,
				},
			}},
		},
	}

	// 1. Build cfg-a adopted -> cfg-b once to observe the derived requires_revalidation ID.
	baseAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
	}, []selftatrix.StandaloneReceipt{adoptedRec}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	baseEntries, _, err := baseAdp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	var revalID string
	for _, e := range baseEntries {
		if e.Stage == self.DevRequiresRevalidation {
			revalID = e.ID
		}
	}
	if revalID == "" {
		t.Fatalf("expected derived requires_revalidation entry on cfg-a->cfg-b, got %+v", baseEntries)
	}

	reg, err := self.NewFacetRegistry(
		self.DefaultFacetReducer(self.FacetIdentity),
		self.DefaultFacetReducer(self.FacetKnowledge),
		self.DefaultFacetReducer(self.FacetIntentions),
		self.DefaultFacetReducer(self.FacetCapabilities),
		self.DefaultFacetReducer(self.FacetRelationships),
		self.DefaultFacetReducer(self.FacetOperations),
		self.NewDevelopmentReducer(self.TatrixSourceKey),
	)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := self.NewProjectionBuilder(reg, "sui-s7-replay-test/v1")
	if err != nil {
		t.Fatal(err)
	}

	// 2. Suppress derived revalID via DeniedRefs and via live RevocationReader:
	// verify ReadDevelopment, BuildInput, OpenSnapshot wire bytes, DevelopmentReducer,
	// and ProjectionBuilder NEVER regenerate or serialize revalID.
	for _, mode := range []string{"denied_refs", "live_revocation"} {
		cfg := selftatrix.Config{
			Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		}
		if mode == "denied_refs" {
			cfg.DeniedRefs = []string{revalID}
		} else {
			cfg.RevocationReader = fakeRevReader{recs: []self.RevocationRecord{{
				Schema: self.SchemaVersion, ID: "rev-" + revalID, Subject: aud.SubjectID(), Partition: pk,
				RecordID: revalID, Revision: 1, RevokedAt: t1,
			}}}
		}
		adp, err := selftatrix.NewAdapter(cfg, []selftatrix.StandaloneReceipt{adoptedRec}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		gotEntries, _, err := adp.ReadDevelopment(ctx, aud, self.DefaultLimits())
		if err != nil {
			t.Fatalf("%s ReadDevelopment: %v", mode, err)
		}
		for _, e := range gotEntries {
			if e.ID == revalID || e.Stage == self.DevRequiresRevalidation {
				t.Fatalf("%s: ReadDevelopment regenerated denied reval %q: %+v", mode, revalID, gotEntries)
			}
		}

		// OpenSnapshot must not serialize the denied ID on the wire and must preserve
		// suppression when replayed through DevelopmentReducer and ProjectionBuilder.
		snap, err := adp.OpenSnapshot(ctx, aud, self.TatrixSourceKey, self.DefaultLimits())
		if err != nil {
			t.Fatalf("%s OpenSnapshot: %v", mode, err)
		}
		items, _, _, err := snap.NextPage(ctx, "", 10)
		if err != nil {
			t.Fatalf("%s NextPage: %v", mode, err)
		}
		for _, raw := range items {
			if bytes.Contains(raw, []byte(revalID)) {
				t.Fatalf("%s: OpenSnapshot serialized denied ID %q on wire: %s", mode, revalID, raw)
			}
		}
		snap.Close()

		snapForPB, err := adp.OpenSnapshot(ctx, aud, self.TatrixSourceKey, self.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		cut := self.Cut{
			Subject: aud.SubjectID(), Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("m-replay")),
			MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
			ConfigRef: cfgB, AsOf: t1,
			SourcePins:          []self.SourcePin{snapForPB.Pin()},
			RevocationWatermark: "rev:v1:1:abc",
		}
		res, err := pb.BuildWithOptions(ctx, cut, map[string]self.SnapshotCut{self.TatrixSourceKey: snapForPB}, self.DefaultLimits(), self.BuildOptions{})
		snapForPB.Close()
		if err != nil {
			t.Fatalf("%s ProjectionBuilder replay failed: %v", mode, err)
		}
		payloadRaw := res.Payloads[self.FacetDevelopment].CanonicalJSON
		if bytes.Contains(payloadRaw, []byte(revalID)) {
			t.Fatalf("%s: snapshot->reducer replay regenerated denied reval %q: %s", mode, revalID, payloadRaw)
		}
		var reducedFacet self.DevelopmentFacet
		if err := json.Unmarshal(payloadRaw, &reducedFacet); err != nil {
			t.Fatal(err)
		}
		if len(reducedFacet.Entries) != 1 || reducedFacet.Entries[0].Stage != self.DevAdopted {
			t.Fatalf("%s: expected only historical adopted entry after suppressed reval replay, got %+v", mode, reducedFacet.Entries)
		}

		// Future config shift (cfg-b -> cfg-c) on the BuildInput must STILL derive a
		// fresh cfg-c revalidation (FinalizedForConfig is scoped strictly to cfg-b).
		bi, _, err := adp.BuildInput(ctx, aud, self.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}

		// Mixed-source replay: appending an identical unfinalized record clone (both orders)
		// to adapter BuildInput and via two-source DevelopmentReducer.Reduce must NOT
		// regenerate the denied cfg-b revalidation, while an unrelated unfinalized record
		// sharing TrialRef still derives its own revalidation.
		rawClone := bi.Records[0].Clone()
		rawClone.FinalizedForConfig = nil
		unrelated := rawClone.Clone()
		unrelated.Entry.ID = "standalone:camp-replay:unrelated-same-trial"
		unrelated.Outcome.EntryID = unrelated.Entry.ID
		unrelated.Entry.NextClaimRef = nil
		unrelated.Entry.AdoptionRef = nil
		unrelated.Entry.Stage = self.DevTested
		unrelated.Outcome.Disposition = self.DevDispositionPass
		unrelated.Outcome.OwnerReportedDecision = false

		for orderIdx, recs := range [][]self.DevelopmentRecordInput{
			{bi.Records[0], rawClone, unrelated},
			{rawClone, bi.Records[0], unrelated},
		} {
			mixedBI := bi.Clone()
			mixedBI.Records = recs
			mf, err := self.BuildDevelopmentFacet(ctx, mixedBI, self.DefaultLimits())
			if err != nil {
				t.Fatalf("%s mixed BuildDevelopmentFacet order %d: %v", mode, orderIdx, err)
			}
			mraw, _ := self.CanonicalJSON(mf)
			if bytes.Contains(mraw, []byte(revalID)) {
				t.Fatalf("%s mixed order %d regenerated denied reval %q: %s", mode, orderIdx, revalID, mraw)
			}
			revals := 0
			for _, e := range mf.Entries {
				if e.Stage == self.DevRequiresRevalidation {
					revals++
				}
			}
			if revals != 1 {
				t.Fatalf("%s mixed order %d: expected 1 revalidation (unrelated record), got %d: %+v", mode, orderIdx, revals, mf.Entries)
			}
		}

		// Two-source DevelopmentReducer.Reduce: tatrix (adapter OpenSnapshot) + development (rawClone + unrelated).
		snapMixed, err := adp.OpenSnapshot(ctx, aud, self.TatrixSourceKey, self.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		tatrixItems, _, _, err := snapMixed.NextPage(ctx, "", 10)
		snapMixed.Close()
		if err != nil {
			t.Fatal(err)
		}
		rawSnapBody, _ := self.CanonicalJSON(self.DevelopmentSnapshotRecord{Audience: &aud, Record: &rawClone})
		unrelSnapBody, _ := self.CanonicalJSON(self.DevelopmentSnapshotRecord{Audience: &aud, Record: &unrelated})
		twoReducer := self.NewDevelopmentReducer(self.DevelopmentSourceKey, self.TatrixSourceKey)
		twoCut := self.Cut{
			Subject: aud.SubjectID(), Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("m-two-src")),
			MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
			ConfigRef: cfgB, AsOf: t1, RevocationWatermark: "rev:v1:1:abc",
		}
		twoPayload, err := twoReducer.Reduce(ctx, twoCut, map[string][]json.RawMessage{
			self.DevelopmentSourceKey: {json.RawMessage(rawSnapBody), json.RawMessage(unrelSnapBody)},
			self.TatrixSourceKey:      tatrixItems,
		}, self.DefaultLimits())
		if err != nil {
			t.Fatalf("%s two-source Reduce failed: %v", mode, err)
		}
		if bytes.Contains(twoPayload.CanonicalJSON, []byte(revalID)) {
			t.Fatalf("%s two-source Reduce regenerated denied reval %q: %s", mode, revalID, twoPayload.CanonicalJSON)
		}
		var twoFacet self.DevelopmentFacet
		if err := json.Unmarshal(twoPayload.CanonicalJSON, &twoFacet); err != nil {
			t.Fatal(err)
		}
		twoRevals := 0
		for _, e := range twoFacet.Entries {
			if e.Stage == self.DevRequiresRevalidation {
				twoRevals++
			}
		}
		if twoRevals != 1 {
			t.Fatalf("%s two-source Reduce: expected 1 revalidation (unrelated record only), got %d: %+v", mode, twoRevals, twoFacet.Entries)
		}

		bi.ConfigRef = cfgC
		bi.AsOf = t1.Add(time.Minute)
		facetC, err := self.BuildDevelopmentFacet(ctx, bi, self.DefaultLimits())
		if err != nil {
			t.Fatalf("%s cfg-c shift failed: %v", mode, err)
		}
		hasCfgCReval := false
		for _, e := range facetC.Entries {
			if e.Stage == self.DevRequiresRevalidation && e.ConfigRef.Equal(cfgC) {
				hasCfgCReval = true
			}
		}
		if !hasCfgCReval {
			t.Fatalf("%s: expected fresh cfg-c requires_revalidation after future config shift, got %+v", mode, facetC.Entries)
		}
	}

	// 3. ControlDigest & PriorControlDigest suppression across standalone and managed modes
	// matches absent-world ReadDevelopment and OpenSnapshot pin digest byte-for-byte.
	badCtrl := string(self.DigestBytes([]byte("ctrl-denied-standalone")))
	badPrior := string(self.DigestBytes([]byte("prior-ctrl-denied-managed")))
	badStandalone := selftatrix.StandaloneReceipt{
		Audience: aud, ConfigRef: cfgA, ObservedAt: t0.Add(time.Second),
		OwnerAdoptionRef: testRef("adopt-bad-ctrl", "r1", pk),
		NextClaimRef:     testRef("claim-bad-ctrl", "r1", pk),
		ControlDigest:    badCtrl,
		Report: coretatrix.Report{
			Campaign: "camp-bad-ctrl", Pin: "pin-bad-ctrl",
			Entries: []coretatrix.Entry{{
				ID: "node-bad-ctrl", Status: "selected", Receipt: "rcpt-bad-ctrl", CandidatePin: "cand-bad-ctrl",
				Result: &coretatrix.Result{
					Decision: "adopt", Candidate: "c-bad-ctrl",
					Evidence: string(self.DigestBytes([]byte("ev-bad-ctrl"))), Reason: "verified", HoldoutVerified: true,
				},
			}},
		},
	}
	badManaged := selftatrix.ManagedCohortRecord{
		Audience: aud, ConfigRef: cfgB, ObservedAt: t0.Add(2 * time.Second),
		PriorControlDigest: badPrior,
		Record: adptatrix.ManagedRolloutRecord{
			ExperimentID: "exp-bad-prior-ctrl", CurrentState: adptatrix.StateRunning, CurrentPct: 25,
			BaselineDigest: string(self.DigestBytes([]byte("ctrl-new-managed"))), PolicyRev: "pol-1",
			UpdatedAt: t0.Add(2 * time.Second),
		},
	}
	adpWithBadCtrl, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: enabledFlags(), Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		DeniedRefs: []string{badCtrl},
		Revocations: []self.RevocationRecord{{
			Schema: self.SchemaVersion, ID: "rev-bad-prior", Subject: aud.SubjectID(), Partition: pk,
			RecordID: badPrior, Revision: 1, RevokedAt: t1,
		}},
	}, []selftatrix.StandaloneReceipt{adoptedRec, badStandalone}, []selftatrix.ManagedCohortRecord{badManaged}, nil)
	if err != nil {
		t.Fatal(err)
	}
	eBad, cBad, err := adpWithBadCtrl.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	eBase, cBase, err := baseAdp.ReadDevelopment(ctx, aud, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	bBad, _ := self.CanonicalJSON(struct {
		E []self.DevelopmentEntry
		C self.SourceCoverage
	}{eBad, cBad})
	bBase, _ := self.CanonicalJSON(struct {
		E []self.DevelopmentEntry
		C self.SourceCoverage
	}{eBase, cBase})
	if !bytes.Equal(bBad, bBase) {
		t.Fatalf("ControlDigest/PriorControlDigest leak in ReadDevelopment:\ngot=%s\nabs=%s", bBad, bBase)
	}
	s1, err := adpWithBadCtrl.OpenSnapshot(ctx, aud, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := baseAdp.OpenSnapshot(ctx, aud, self.TatrixSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s1.Pin().Digest != s2.Pin().Digest {
		t.Fatalf("ControlDigest/PriorControlDigest leak in OpenSnapshot Pin digest: %s != %s", s1.Pin().Digest, s2.Pin().Digest)
	}
}
