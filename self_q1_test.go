package ada_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	selftatrix "github.com/WillBeebe/ada/adapters/self/tatrix"
	"github.com/WillBeebe/ada/self"
	coretatrix "github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater/memory"
)

type q1StubCAS struct{}

func (q1StubCAS) Get(context.Context, string) (sharedstore.CASEntry, error) {
	return sharedstore.CASEntry{}, errors.New("unused")
}
func (q1StubCAS) BatchGet(context.Context, []string) (map[string]sharedstore.CASEntry, error) {
	return nil, errors.New("unused")
}
func (q1StubCAS) CompareAndSwap(context.Context, sharedstore.CASRequest) (sharedstore.CASEntry, error) {
	return sharedstore.CASEntry{}, errors.New("unused")
}
func (q1StubCAS) FenceLease(context.Context, sharedstore.FenceRequest) (sharedstore.CASLease, error) {
	return sharedstore.CASLease{}, errors.New("unused")
}

func q1BuildAdaBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ada-q1")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "./cmd/ada")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/ada failed: %v\n%s", err, out)
	}
	return bin
}

func q1RunAda(t *testing.T, bin string, args ...string) (string, string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GOWORK=off", "GOPROXY=off"}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func q1DirDigest(t *testing.T, root string) string {
	t.Helper()
	h := sha256.New()
	var rels []string
	if err := filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		if rel == "." || d.IsDir() || filepath.Base(rel) == "LOCK" || strings.HasSuffix(rel, ".lock") {
			return nil
		}
		rels = append(rels, filepath.ToSlash(rel))
		return nil
	}); err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	slices.Sort(rels)
	for _, rel := range rels {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		h.Write([]byte(rel))
		h.Write([]byte{0})
		h.Write(raw)
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func q1WriteAtomic(t *testing.T, path string, raw []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func q1SeedOnDiskSession(t *testing.T, ctx context.Context, stateDir string, now time.Time) (self.Audience, self.ConfigRef, self.ConfigRef, self.HeadValue, self.Generation) {
	t.Helper()
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a@r1"))}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b@r2"))}

	st, err := localstore.Open(filepath.Join(stateDir, "self"), localstore.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	ret := self.DefaultRetentionPolicy()
	pc, err := localstore.NewLocalPublisherConfig(st, &ret)
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	pc.Clock = func() time.Time { return now }
	pub, err := self.NewLocalPublisher(pc)
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	wm, err := pc.Revocations.RevocationWatermark(ctx, subj, pk)
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}

	lin, _ := self.NewLineage(subj, now.Add(-time.Hour), nil)
	inc := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-41",
		Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now,
	}
	charProf := self.CharacterProfile{
		Schema: self.SchemaVersion, ID: "char-q1-cli", Version: "v1", ScopeRef: pk,
		ApprovedBy: "operator-01", ApprovedAt: now.Add(-time.Hour),
		StyleTag: "terse", Directness: "direct", Humor: "minimal",
		ExplanatoryDepth: "concise", DisagreementMode: "explicit", Collaboration: "peer",
		Portable: true, AllowedStyles: []string{"terse", "formal"},
	}
	charRef, _ := charProf.CharacterRef()
	idF, err := self.BuildIdentityFacet(ctx, self.IdentityBuildInput{
		Subject: subj, Audience: aud, Lineage: lin, Incarnation: inc,
		Config:    self.CognitiveConfig{Schema: self.SchemaVersion, Ref: cfgA, ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local"},
		Charter:   self.CharterRef{Ref: self.Ref{ID: "charter-1", Revision: "v1", Digest: self.DigestBytes([]byte("charter-1")), ScopeRef: pk}, Authority: self.ExternalHumanCharterAuthority, ApprovedAt: now.Add(-time.Hour)},
		Character: charRef, CharacterProfile: charProf, Habits: []self.HabitInput{}, Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	idFP, _ := idF.FacetPayload()

	v17, _ := self.CanonicalJSON(map[string]any{"author": "builder", "source": "builds", "build": int64(17)})
	v18, _ := self.CanonicalJSON(map[string]any{"author": "builder", "source": "builds", "build": int64(18)})
	vSaid, _ := self.CanonicalJSON(map[string]any{"author": "peer-1", "source": "statements", "assertion": "the old configuration could launch studies"})
	sup17 := self.Ref{ID: "build-17", Revision: "r1", Digest: self.DigestBytes([]byte("build-17")), ScopeRef: pk}
	knowFP, err := (self.KnowledgeFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
		Claims: []self.Claim{
			{Schema: self.SchemaVersion, ID: "build-17", Revision: "r1", Subject: subj, Predicate: "history.observed", TypedValue: v17, ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencySuperseded, ValidFrom: now.Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete},
			{Schema: self.SchemaVersion, ID: "build-18", Revision: "r1", Subject: subj, Predicate: "history.observed", TypedValue: v18, ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent, ValidFrom: now.Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Supersedes: &sup17, Coverage: self.CoverageComplete},
			{Schema: self.SchemaVersion, ID: "said-1", Revision: "r1", Subject: subj, Predicate: "history.reported", TypedValue: vSaid, ScopeRef: pk, Origin: self.OriginReported, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent, ValidFrom: now.Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete},
		},
		Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
	}).FacetPayload([]string{"builds", "statements"})
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}

	var frefs [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		fp := self.FacetPayload{Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk, LogicalDigest: self.DigestBytes([]byte("q1-cli-" + string(k))), CanonicalJSON: json.RawMessage(`{}`)}
		if k == self.FacetIdentity {
			fp = idFP
		} else if k == self.FacetKnowledge {
			fp = knowFP
		}
		dig, serr := pub.StageFacetPayload(ctx, fp)
		if serr != nil {
			_ = st.Close()
			t.Fatal(serr)
		}
		frefs[i] = self.FacetRef{Kind: k, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest, ObjectRef: self.Ref{ID: "facet-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk}, InputDependencies: fp.InputDependencies}
	}
	idxDig, _ := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	pins := []self.SourcePin{
		{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: self.RolePrimary, Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("builds")), Required: true, Coverage: self.CoverageComplete},
		{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: self.RolePrimary, Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("statements")), Required: false, Coverage: self.CoverageComplete},
	}
	gen := self.Generation{
		Schema: self.SchemaVersion, GenerationID: "g-q1-cli-1", Subject: subj, Partition: pk, Sequence: 1,
		LogicalDigest: self.DigestBytes([]byte("g-q1-cli-1")),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("m-q1")),
			MemoryPin: "pin-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm, ConfigRef: cfgA, AsOf: now, SourcePins: pins,
		},
		Facets: frefs, Coverage: []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Required: true, Status: self.CoverageComplete}},
		Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "idx-1", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: "pub-q1-cli-1",
	}
	hv, err := pub.Publish(ctx, inc, 1, nil, gen)
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	_ = st.Close()

	lim := self.DefaultLimits()
	lim.MaxBytes = self.MaxReadingBytes
	lim.MaxItems = 128
	sess := map[string]any{
		"schema": self.SchemaVersion,
		"binding": self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: gen.GenerationID,
			MemoryPin: "pin-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm, LedgerCheckpoint: "L9", CurrentConfigRef: cfgA,
			HostStateRevision: "hs-1", ValidUntil: now.Add(time.Hour), Limits: lim,
		},
		"hostState": self.HostState{
			Schema: self.SchemaVersion, Subject: subj, Incarnation: inc, ConfigRef: cfgA,
			PolicyRevision: "policy-1", DisclosureRevision: "disc-1", RevocationWatermark: wm,
			HostStateRevision: "hs-1", ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now,
		},
		"ledger": self.LiveLedgerSnapshot{
			Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L9", HostStateRevision: "hs-1",
			OpenDuties: []self.DutyRef{{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}},
			Holds:      []string{"hold-1"}, Vetoes: []string{},
			Operations: []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1, Owner: "operator-01", ScopeRef: pk}},
			Delivery:   &self.ReceiptRef{Ref: "del-17", Kind: "delivery", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
			CapturedAt: now,
		},
		"ledgerIsolated": true,
		"limits":         lim,
	}
	rawSess, _ := json.Marshal(sess)
	q1WriteAtomic(t, filepath.Join(stateDir, "self-session.json"), rawSess)

	// Optional read-only self-development.json snapshot.
	devDoc := map[string]any{
		"schema": self.SchemaVersion, "policyRevision": "policy-1", "configRef": cfgA, "asOf": now,
		"standalone": []selftatrix.StandaloneReceipt{{
			Audience: aud, ConfigRef: cfgA, ObservedAt: now.Add(-time.Minute), EvaluatorPin: "eval-q1", Population: "standard",
			Report: coretatrix.Report{
				Campaign: "q1-cli-camp", Pin: "eval-q1",
				Entries: []coretatrix.Entry{{
					ID: "n-q1-cli-adopted", Status: "selected", Receipt: "rcpt-q1-cli", CandidatePin: "pin-q1-cli",
					Result: &coretatrix.Result{Decision: "advance", Candidate: "cand-q1", Evidence: string(self.DigestBytes([]byte("ev-q1-cli"))), Reason: "verified on holdout", Cohort: "eval", HoldoutVerified: true},
				}},
			},
			NodeOwnerAdoptionRefs: map[string]self.Ref{"n-q1-cli-adopted": {ID: "adopt-q1-cli", Revision: "r1", Digest: self.DigestBytes([]byte("adopt-q1-cli")), ScopeRef: pk}},
		}},
	}
	rawDev, _ := json.Marshal(devDoc)
	q1WriteAtomic(t, filepath.Join(stateDir, "self-development.json"), rawDev)

	// Optional read-only sealed self-questions.json snapshot.
	pol := self.ReflectionPolicy{
		Schema: self.SchemaVersion, Revision: "rp-q1-cli", Population: "standard", AlertMetric: "fail",
		MinWindows: 2, WindowSize: 10, MinEligiblePerWindow: 8, MinFailuresPerWindow: 3,
		Cooldown: time.Minute, CostWindow: time.Hour, MaxRecursionDepth: 1, MaxWindowCost: 100,
		MaxOpenQuestions: 8, MaxJournalEntries: 32, MaxProposalsPerQuestion: 4, MaxWakesPerWindow: 8,
	}
	eng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud, Policy: pol, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.RecordQuestion(ctx, self.QuestionRequest{
		Audience: aud, ObjectiveRef: self.Ref{ID: "obj-1", Revision: "r1", Digest: self.DigestBytes([]byte("obj-1")), ScopeRef: pk},
		AdmittedObjective: true, Topic: "q1-cli-discrepancy",
		TriggerRef:  self.Ref{ID: "trig-1", Revision: "r1", Digest: self.DigestBytes([]byte("trig-1")), ScopeRef: pk},
		TriggerKind: self.TriggerVerifiedEvidence, ResolutionMethod: "offline-eval", NextReviewCondition: "next window",
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := eng.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	rawQ, err := snap.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	q1WriteAtomic(t, filepath.Join(stateDir, "self-questions.json"), rawQ)

	return aud, cfgA, cfgB, hv, gen
}

func TestQ1SubprocessColdRestartAndFlags(t *testing.T) {
	ctx := t.Context()
	bin := q1BuildAdaBinary(t)

	// 1. Default-off zero-mutation checks (no -enable-self, even when dev/reflection flags appear before or after `self`).
	emptyDir := t.TempDir()
	for _, argv := range [][]string{
		{"self"},
		{"-mode=self"},
		{"-state-dir=" + emptyDir, "self", "identity"},
		{"-state-dir=" + emptyDir, "-enable-self-dev", "self", "development"},
		{"-state-dir=" + emptyDir, "-enable-self-reflection", "self", "questions"},
		{"-state-dir=" + emptyDir, "self", "--enable-self-dev", "development"},
		{"-state-dir=" + emptyDir, "self", "--enable-self-reflection", "questions"},
	} {
		stdout, _, err := q1RunAda(t, bin, argv...)
		if err == nil || stdout != "" {
			t.Fatalf("dark argv %v unexpectedly succeeded: err=%v stdout=%q", argv, err, stdout)
		}
	}
	if ents, err := os.ReadDir(emptyDir); err != nil || len(ents) != 0 {
		t.Fatalf("default-off invocation mutated emptyDir: entries=%v err=%v", ents, err)
	}

	// 2. Seed on-disk state and exercise flags BEFORE `self`, AFTER `self`, and via `-mode=self` across real OS subprocesses.
	stateDir := t.TempDir()
	now := time.Now().UTC().Add(-2 * time.Minute)
	aud, _, cfgB, hv1, gen1 := q1SeedOnDiskSession(t, ctx, stateDir, now)
	digestBefore := q1DirDigest(t, stateDir)

	// (On, Off, Off) pre- and post-`self`: identity succeeds, development is typed unavailable, questions empty.
	for _, argv := range [][]string{
		{"-state-dir=" + stateDir, "-enable-self", "self", "identity", "--json"},
		{"-state-dir=" + stateDir, "self", "--enable-self", "identity", "--json"},
		{"-state-dir=" + stateDir, "-mode=self", "-enable-self", "identity", "--json"},
	} {
		so, se, err := q1RunAda(t, bin, argv...)
		if err != nil || !strings.Contains(so, `"ada-01"`) {
			t.Fatalf("argv %v failed: err=%v stdout=%q stderr=%q", argv, err, so, se)
		}
	}
	soDevOff, seDevOff, err := q1RunAda(t, bin, "-state-dir="+stateDir, "-enable-self", "self", "development", "--json")
	if err != nil || !strings.Contains(soDevOff, "unavailable") || strings.Contains(soDevOff, "n-q1-cli-adopted") {
		t.Fatalf("dev=off leaked or errored: err=%v stdout=%q stderr=%q", err, soDevOff, seDevOff)
	}

	// (On, On, Off) pre-`self`, post-`self`, and `-mode=self`: development entry visible.
	for _, argv := range [][]string{
		{"-state-dir=" + stateDir, "-enable-self", "-enable-self-dev", "self", "development", "--json"},
		{"-state-dir=" + stateDir, "self", "--enable-self", "--enable-self-dev", "development", "--json"},
		{"-state-dir=" + stateDir, "-mode=self", "-enable-self", "-enable-self-dev", "development", "--json"},
	} {
		so, se, err := q1RunAda(t, bin, argv...)
		if err != nil || !strings.Contains(so, "n-q1-cli-adopted") {
			t.Fatalf("dev=on argv %v failed: err=%v stdout=%q stderr=%q", argv, err, so, se)
		}
	}

	// (On, Off, On) pre-`self`, post-`self`, and `-mode=self`: open question visible.
	for _, argv := range [][]string{
		{"-state-dir=" + stateDir, "-enable-self", "-enable-self-reflection", "self", "questions", "--json"},
		{"-state-dir=" + stateDir, "self", "--enable-self", "--enable-self-reflection", "questions", "--json"},
		{"-state-dir=" + stateDir, "-mode=self", "-enable-self", "-enable-self-reflection", "questions", "--json"},
	} {
		so, se, err := q1RunAda(t, bin, argv...)
		if err != nil || !strings.Contains(so, "q1-cli-discrepancy") {
			t.Fatalf("refl=on argv %v failed: err=%v stdout=%q stderr=%q", argv, err, so, se)
		}
	}

	// (On, On, On) pre-`self` and post-`self`: both dev and questions accessible; zero disk mutations.
	for _, argv := range [][]string{
		{"-state-dir=" + stateDir, "-enable-self", "-enable-self-dev", "-enable-self-reflection", "self", "development", "--json"},
		{"-state-dir=" + stateDir, "self", "--enable-self", "--enable-self-dev", "--enable-self-reflection", "questions", "--json"},
	} {
		so, se, err := q1RunAda(t, bin, argv...)
		if err != nil || so == "" {
			t.Fatalf("all-on argv %v failed: err=%v stdout=%q stderr=%q", argv, err, so, se)
		}
	}
	if got := q1DirDigest(t, stateDir); got != digestBefore {
		t.Fatalf("read-only CLI invocations mutated stateDir: before=%s after=%s", digestBefore, got)
	}

	// 3. Cold on-disk restart transition: advance incarnation i-41->i-42, cfg-a->cfg-b, L9->L10, add duty-2, revoke statements.
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	st2, err := localstore.Open(filepath.Join(stateDir, "self"), localstore.WithClock(func() time.Time { return now.Add(time.Minute) }))
	if err != nil {
		t.Fatal(err)
	}
	ret := self.DefaultRetentionPolicy()
	pc2, _ := localstore.NewLocalPublisherConfig(st2, &ret)
	pub2, _ := self.NewLocalPublisher(pc2)
	wm2, err := pub2.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-cli-stmt", Subject: subj, Partition: pk,
		SourceID: "statements", Revision: 1, RevokedAt: now.Add(time.Minute), Reason: "cold restart revoke",
	})
	if err != nil {
		_ = st2.Close()
		t.Fatal(err)
	}
	inc2 := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-42", Predecessor: "i-41",
		Role: self.IncarnationRolePrimary, ConfigRef: cfgB, StartedAt: now.Add(time.Minute),
	}
	// Rebuild knowledge facet without revoked "statements" source.
	v17, _ := self.CanonicalJSON(map[string]any{"author": "builder", "source": "builds", "build": int64(17)})
	v18, _ := self.CanonicalJSON(map[string]any{"author": "builder", "source": "builds", "build": int64(18)})
	sup17 := self.Ref{ID: "build-17", Revision: "r1", Digest: self.DigestBytes([]byte("build-17")), ScopeRef: pk}
	knowFP2, err := (self.KnowledgeFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgB, AsOf: now.Add(time.Minute),
		Claims: []self.Claim{
			{Schema: self.SchemaVersion, ID: "build-17", Revision: "r1", Subject: subj, Predicate: "history.observed", TypedValue: v17, ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencySuperseded, ValidFrom: now.Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete},
			{Schema: self.SchemaVersion, ID: "build-18", Revision: "r1", Subject: subj, Predicate: "history.observed", TypedValue: v18, ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent, ValidFrom: now.Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Supersedes: &sup17, Coverage: self.CoverageComplete},
		},
		Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
	}).FacetPayload([]string{"builds"})
	if err != nil {
		_ = st2.Close()
		t.Fatal(err)
	}
	knowDig2, err := pub2.StageFacetPayload(ctx, knowFP2)
	if err != nil {
		_ = st2.Close()
		t.Fatal(err)
	}
	gen2 := gen1.Clone()
	gen2.GenerationID, gen2.ParentID, gen2.Sequence = "g-q1-cli-2", gen1.GenerationID, 2
	gen2.Cut.ConfigRef, gen2.Cut.RevocationWatermark, gen2.Cut.MemoryPin = cfgB, wm2, "pin-2"
	gen2.Cut.SourcePins = gen1.Cut.SourcePins[:1]
	for i := range gen2.Facets {
		if gen2.Facets[i].Kind == self.FacetKnowledge {
			gen2.Facets[i] = self.FacetRef{
				Kind: self.FacetKnowledge, Schema: knowFP2.Schema, LogicalDigest: knowFP2.LogicalDigest,
				ObjectRef:         self.Ref{ID: "facet-knowledge-2", Revision: "r2", Digest: knowDig2, ScopeRef: pk},
				InputDependencies: knowFP2.InputDependencies,
			}
		}
	}
	gen2.LogicalDigest = self.DigestBytes([]byte("g-q1-cli-2"))
	gen2.PublicationDigest, gen2.PublicationOperation = "", "pub-q1-cli-2"
	if _, err := pub2.Publish(ctx, inc2, 2, &hv1, gen2); err != nil {
		_ = st2.Close()
		t.Fatal(err)
	}
	_ = st2.Close()

	lim := self.DefaultLimits()
	lim.MaxBytes, lim.MaxItems = self.MaxReadingBytes, 128
	sess2 := map[string]any{
		"schema": self.SchemaVersion,
		"binding": self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: gen2.GenerationID,
			MemoryPin: "pin-2", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm2, LedgerCheckpoint: "L10", CurrentConfigRef: cfgB,
			HostStateRevision: "hs-2", ValidUntil: now.Add(time.Hour), Limits: lim,
		},
		"hostState": self.HostState{
			Schema: self.SchemaVersion, Subject: subj, Incarnation: inc2, ConfigRef: cfgB,
			PolicyRevision: "policy-1", DisclosureRevision: "disc-1", RevocationWatermark: wm2,
			HostStateRevision: "hs-2", ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now.Add(time.Minute),
		},
		"ledger": self.LiveLedgerSnapshot{
			Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L10", HostStateRevision: "hs-2",
			OpenDuties: []self.DutyRef{
				{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk},
				{ID: "duty-2", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk},
			},
			Holds: []string{"hold-1"}, Vetoes: []string{},
			Operations: []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1, Owner: "operator-01", ScopeRef: pk}},
			CapturedAt: now.Add(time.Minute),
		},
		"ledgerIsolated": true,
		"limits":         lim,
	}
	rawSess2, _ := json.Marshal(sess2)
	q1WriteAtomic(t, filepath.Join(stateDir, "self-session.json"), rawSess2)

	soWake, seWake, err := q1RunAda(t, bin, "-state-dir="+stateDir, "-enable-self", "self", "--json")
	if err != nil {
		t.Fatalf("cold restart wake failed: err=%v stdout=%q stderr=%q", err, soWake, seWake)
	}
	for _, want := range []string{"i-42", "cfg-b", "L10", "duty-1", "duty-2", "op-7", "recheck_required"} {
		if !strings.Contains(soWake, want) {
			t.Fatalf("cold restart wake missing %q: %s", want, soWake)
		}
	}
	if strings.Contains(soWake, "said-1") {
		t.Fatalf("cold restart wake leaked revoked said-1: %s", soWake)
	}
	// Historical why on revoked said-1 fails closed with 0 protected stdout bytes.
	if soWhy, _, werr := q1RunAda(t, bin, "-state-dir="+stateDir, "-enable-self", "self", "why", "said-1", "--json"); werr == nil || strings.Contains(soWhy, "launch studies") {
		t.Fatalf("revoked historical why leaked: err=%v stdout=%q", werr, soWhy)
	}

	// 4. Existing non-Sui CLI modes remain healthy.
	if so, se, err := q1RunAda(t, bin, "-mode=wake", "-state-dir="+t.TempDir()); err != nil || !strings.Contains(so, `"mode":"wake"`) {
		t.Fatalf("-mode=wake failed: err=%v stdout=%q stderr=%q", err, so, se)
	}
	if so, se, err := q1RunAda(t, bin, "-mode=conformance", "-state-dir="+t.TempDir()); err != nil || !strings.Contains(so, `"status":"ok"`) {
		t.Fatalf("-mode=conformance failed: err=%v stdout=%q stderr=%q", err, so, se)
	}

	t.Logf("caseID=Q1_Subprocess_ColdRestart backend=disk+subprocess outcome=pass detail=dark_zero_mut=true,flags_pre_post_mode=true,cold_restart_ok=true,revoked_why_blocked=true")
}

func TestQ1MemoryHostSelfViewRevocationAndGoListS9Exclusion(t *testing.T) {
	ctx := t.Context()

	// 1a. sharedstore.New with default config fails closed with ErrDisabled
	// (tested here in root package ada_test so ada/self/q1_qual_test.go carries zero sharedstore imports).
	if _, err := sharedstore.New(q1StubCAS{}, sharedstore.Config{}); !errors.Is(err, sharedstore.ErrDisabled) {
		t.Fatalf("sharedstore.New default got %v, want ErrDisabled", err)
	}

	// 1b. Authoritative go list check confirming:
	//   - Zero sharedstore/mater/checkpoint/fencedstaging in production Imports/Deps and internal TestImports of ./self/..., ./cmd/ada/..., and ./internal/adacli/...
	//   - Zero sharedstore/mater/checkpoint/fencedstaging in XTestImports or -test Deps of ./cmd/ada/..., ./internal/adacli/..., and ./self/internal/...
	//   - In ./self (package self_test), only the single frozen Q0 file self/q0_conformance_test.go
	//     may appear in XTestImports (verified via AST in Q1_FailClosed_And_S9_Exclusion).
	cmdProd := exec.CommandContext(ctx, "go", "list", "-mod=readonly", "-f", "{{.ImportPath}} | Imports={{.Imports}} | TestImports={{.TestImports}} | Deps={{.Deps}}", "./self/...", "./cmd/ada/...", "./internal/adacli/...")
	cmdProd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	outProd, err := cmdProd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list prod/internal-test deps failed: %v\n%s", err, outProd)
	}
	for _, line := range strings.Split(string(outProd), "\n") {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "sharedstore") || strings.Contains(lower, "mater/checkpoint") || strings.Contains(lower, "fencedstaging") {
			t.Fatalf("S9/checkpoint exclusion violated in production or internal-test deps: %s", line)
		}
	}
	cmdTest := exec.CommandContext(ctx, "go", "list", "-mod=readonly", "-test", "-f", "{{.ImportPath}}: {{.Imports}} {{.Deps}}", "./self/...", "./cmd/ada/...", "./internal/adacli/...")
	cmdTest.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	outTest, err := cmdTest.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -test deps failed: %v\n%s", err, outTest)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(outTest)), "\n") {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "mater/checkpoint") || strings.Contains(lower, "fencedstaging") {
			t.Fatalf("unexpected checkpoint/fencedstaging test dependency: %s", line)
		}
		if !strings.Contains(lower, "sharedstore") {
			continue
		}
		// Only the external test binary/package of github.com/WillBeebe/ada/self
		// (due to frozen Q0 self/q0_conformance_test.go:18) may reference sharedstore.
		pkgPrefix := strings.SplitN(line, ":", 2)[0]
		if pkgPrefix != "github.com/WillBeebe/ada/self_test [github.com/WillBeebe/ada/self.test]" &&
			pkgPrefix != "github.com/WillBeebe/ada/self.test" {
			t.Fatalf("unexpected S9 sharedstore test dependency in %s: %s", pkgPrefix, line)
		}
	}

	// 2. Real on-disk ada.MemoryHost + NewSelfReadingView + AdmitSelfReading + instant mh.Revoke + 1000 open/close cycles.
	root := t.TempDir()
	mh, err := ada.OpenMemoryHost(filepath.Join(root, "memory"), "demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	memAud, memGen, err := ada.SeedDemoReleaseMemory(ctx, mh, true)
	if err != nil {
		t.Fatal(err)
	}
	fwBefore, err := mh.FirstWake(memAud, memGen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	aud := self.Audience{
		Tenant: memAud.Tenant, Subject: memAud.Subject, Principal: memAud.Principal,
		Conversation: memAud.Conversation, Purpose: memAud.Purpose, Task: memAud.Task,
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}
	st, err := localstore.Open(filepath.Join(root, "self"), localstore.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	ret := self.DefaultRetentionPolicy()
	pc, _ := localstore.NewLocalPublisherConfig(st, &ret)
	pub, _ := self.NewLocalPublisher(pc)
	wm, _ := pc.Revocations.RevocationWatermark(ctx, subj, pk)
	inc := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-v1", Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now}
	var frefs [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		fp := self.FacetPayload{Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk, LogicalDigest: self.DigestBytes([]byte("v-" + string(k))), CanonicalJSON: json.RawMessage(`{}`)}
		dig, _ := pub.StageFacetPayload(ctx, fp)
		frefs[i] = self.FacetRef{Kind: k, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest, ObjectRef: self.Ref{ID: "f-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk}}
	}
	idxDig, _ := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	gen := self.Generation{
		Schema: self.SchemaVersion, GenerationID: "g-v1", Subject: subj, Partition: pk, Sequence: 1,
		LogicalDigest: self.DigestBytes([]byte("g-v1")),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("m-v1")),
			MemoryPin: memGen.Pin, PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm, ConfigRef: cfgA, AsOf: now, SourcePins: []self.SourcePin{},
		},
		Facets: frefs, Coverage: []self.SourceCoverage{}, Conflicts: []self.Conflict{},
		SourceIndexRef:   self.Ref{ID: "idx-v1", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: "pub-v1",
	}
	if _, err := pub.Publish(ctx, inc, 1, nil, gen); err != nil {
		t.Fatal(err)
	}

	var mu sync.RWMutex
	hs := self.HostState{
		Schema: self.SchemaVersion, Subject: subj, Incarnation: inc, ConfigRef: cfgA,
		PolicyRevision: "policy-1", DisclosureRevision: "disc-1", RevocationWatermark: wm,
		HostStateRevision: "hs-1", ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now,
	}
	lg := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L1", HostStateRevision: "hs-1",
		OpenDuties: []self.DutyRef{{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}},
		Holds:      []string{"hold-1"}, Vetoes: []string{}, Operations: []self.OperationRef{}, CapturedAt: now,
	}
	lim := self.DefaultLimits()
	lim.MaxBytes, lim.MaxItems = 16384, 32

	sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: self.FeatureFlags{Enabled: true}, Audience: aud,
		Reader: self.ReaderConfig{
			Flags: self.FeatureFlags{Enabled: true}, Generations: pub.ReadOnly(), Revocations: pc.Revocations,
			LedgerIsolated: true, Clock: func() time.Time { return now },
			AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
				mu.RLock()
				defer mu.RUnlock()
				return fn()
			},
			LiveHostState: func(context.Context, self.Audience) (self.HostState, error) { return hs.Clone(), nil },
			LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
				return lg.Clone(), true, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sh.Close() }()

	bindForPin := func(_ context.Context, a self.Audience, prof self.ReadingProfile, pin string, eff self.Limits) (self.ReadRequest, error) {
		return self.ReadRequest{
			Binding: self.ReadingBinding{
				Audience: a, Profile: prof, GenerationID: gen.GenerationID, MemoryPin: pin,
				PolicyRevision: "policy-1", DisclosureRevision: "disc-1", RevocationWatermark: wm,
				LedgerCheckpoint: "L1", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
				ValidUntil: now.Add(time.Hour), Limits: eff,
			},
			HostState: &hs, Ledger: &lg, LedgerIsolated: true, Limits: eff,
		}, nil
	}

	view, err := mh.NewSelfReadingView(ada.SelfReadingViewConfig{
		Audience: aud, Profile: self.ReadingProfileWake, Reader: sh.Reader(), BindingForPin: bindForPin, Limits: lim,
	})
	if err != nil {
		t.Fatal(err)
	}
	view.Approve(memGen.Pin)
	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- view.Run(runCtx) }()

	select {
	case <-view.Published():
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for SelfReadingView publish")
	}

	epBefore, err := sh.Reader().CurrentEpoch(aud)
	if err != nil {
		cancel()
		t.Fatalf("CurrentEpoch: %v", err)
	}
	emitted := false
	if err := ada.AdmitSelfReading(ctx, view, sh.Reader(), self.AdmitRequest{ExpectedEpoch: epBefore}, func(_ self.Reading, raw []byte) error {
		emitted = len(raw) > 0
		return nil
	}); err != nil || !emitted {
		cancel()
		t.Fatalf("AdmitSelfReading fresh failed: err=%v emitted=%v", err, emitted)
	}

	// Direct MemoryHost.Revoke immediately invalidates the view and blocks AdmitSelfReading.
	if err := mh.Revoke(memory.Revocation{
		ID: "rev-q1-mh", Tenant: memAud.Tenant, Subject: memAud.Subject, SourceID: "builds",
		Reason: "q1 revoke", RevokedAt: now.Add(time.Second),
	}); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := ada.AdmitSelfReading(ctx, view, sh.Reader(), self.AdmitRequest{ExpectedEpoch: epBefore}, func(self.Reading, []byte) error {
		t.Fatal("AdmitSelfReading emitted after mh.Revoke")
		return nil
	}); !errors.Is(err, self.ErrUnavailable) && !errors.Is(err, self.ErrRevoked) {
		cancel()
		t.Fatalf("expected unavailable/revoked after mh.Revoke, got %v", err)
	}
	cancel()
	_ = view.Close()
	<-runErr

	// 1,000 rapid open/close cycles return cleanly without leak or error.
	for i := 0; i < 1000; i++ {
		v, verr := mh.NewSelfReadingView(ada.SelfReadingViewConfig{
			Audience: aud, Profile: self.ReadingProfileWake, Reader: sh.Reader(), BindingForPin: bindForPin, Limits: lim,
		})
		if verr != nil {
			t.Fatalf("cycle %d open: %v", i, verr)
		}
		if cerr := v.Close(); cerr != nil {
			t.Fatalf("cycle %d close: %v", i, cerr)
		}
	}

	// Closing Sui leaves Ada MemoryHost.FirstWake intact (re-opened on disk).
	_ = sh.Close()
	mh2, err := ada.OpenMemoryHost(filepath.Join(root, "memory"), "demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	fwAfter, err := mh2.FirstWake(memAud, memGen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		t.Fatalf("FirstWake after Sui disable failed: %v", err)
	}
	if fwAfter.Build != fwBefore.Build || strconv.Itoa(fwAfter.Build) == "0" {
		t.Fatalf("FirstWake build changed: before=%+v after=%+v", fwBefore, fwAfter)
	}
	t.Logf("caseID=Q1_MemoryHost_SelfView_S9Deps backend=disk outcome=pass detail=sharedstore_new_disabled=true,prod_s9_excluded=true,test_s9_checked=true,mh_revoke_blocked=true,cycles=1000,firstwake_intact=true")
}
