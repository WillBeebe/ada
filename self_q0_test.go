package ada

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
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/memory"
)

type q0RestartFixture struct {
	Schema    string `json:"schema"`
	ID        string `json:"id"`
	Synthetic bool   `json:"synthetic"`
	Clock     string `json:"clock"`
	Audience  struct {
		Tenant       string `json:"tenant"`
		Subject      string `json:"subject"`
		Principal    string `json:"principal"`
		Conversation string `json:"conversation"`
		Purpose      string `json:"purpose"`
		Task         string `json:"task"`
	} `json:"audience"`
	Initial struct {
		Incarnation   string `json:"incarnation"`
		Configuration string `json:"configuration"`
		Policy        string `json:"policy"`
		History       []struct {
			ID         string `json:"id"`
			Kind       string `json:"kind"`
			Source     string `json:"source"`
			Author     string `json:"author"`
			Build      *int   `json:"build"`
			Supersedes string `json:"supersedes"`
			Assertion  string `json:"assertion"`
		} `json:"history"`
		Competence []struct {
			ID            string `json:"id"`
			Capability    string `json:"capability"`
			Configuration string `json:"configuration"`
			Population    string `json:"population"`
			Method        string `json:"method"`
			Pass          int    `json:"pass"`
			Fail          int    `json:"fail"`
			Abstain       int    `json:"abstain"`
			Eligible      int    `json:"eligible"`
		} `json:"competence"`
		Dependencies []struct {
			Claim    string   `json:"claim"`
			Requires []string `json:"requires"`
		} `json:"dependencies"`
		Ledger struct {
			Checkpoint string `json:"checkpoint"`
			OpenDuties []struct {
				ID     string `json:"id"`
				Task   string `json:"task"`
				Target string `json:"target"`
			} `json:"openDuties"`
			Holds      []string `json:"holds"`
			Operations []struct {
				ID            string `json:"id"`
				Outcome       string `json:"outcome"`
				DispatchCount int    `json:"dispatchCount"`
			} `json:"operations"`
			Delivery struct {
				Ref string `json:"ref"`
				For string `json:"for"`
			} `json:"delivery"`
		} `json:"ledger"`
	} `json:"initial"`
}

func q0BuildAdaBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ada")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "./cmd/ada")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build ./cmd/ada failed: %v\n%s", err, out)
	}
	return bin
}

func q0RunAda(t *testing.T, bin string, args ...string) (string, string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GOWORK=off", "GOPROXY=off"}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func q0DirContentDigest(t *testing.T, root string) string {
	t.Helper()
	h := sha256.New()
	var paths []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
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
		paths = append(paths, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	slices.Sort(paths)
	for _, rel := range paths {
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

func q0WriteSession(t *testing.T, stateDir string, bind self.ReadingBinding, host self.HostState, ledger self.LiveLedgerSnapshot, lim self.Limits) []byte {
	t.Helper()
	payload := map[string]any{
		"schema":         self.SchemaVersion,
		"binding":        bind,
		"hostState":      host,
		"ledger":         ledger,
		"ledgerIsolated": true,
		"limits":         lim,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal session: %v", err)
	}
	q0WriteSessionRawAtomic(t, stateDir, raw)
	return raw
}

func q0WriteSessionRawAtomic(t *testing.T, stateDir string, raw []byte) {
	t.Helper()
	tmp := filepath.Join(stateDir, "self-session.json.tmp")
	dst := filepath.Join(stateDir, "self-session.json")
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		t.Fatalf("write tmp session: %v", err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatalf("rename session: %v", err)
	}
}

func q0SeedRestartFacets(t *testing.T, ctx context.Context, fx q0RestartFixture, aud self.Audience, now time.Time) [self.FacetCount]self.FacetPayload {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := self.ConfigRef{ID: fx.Initial.Configuration, Revision: "r1", Digest: self.DigestBytes([]byte(fx.Initial.Configuration + "@r1"))}
	inc := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: fx.Initial.Incarnation,
		Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now,
	}
	lin, err := self.NewLineage(subj, now.Add(-24*time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	charProf := self.CharacterProfile{
		Schema: self.SchemaVersion, ID: "char-1", Version: "v1", ScopeRef: pk,
		ApprovedBy: "operator-01", ApprovedAt: now.Add(-time.Hour),
		StyleTag: "terse", Directness: "direct", Humor: "minimal",
		ExplanatoryDepth: "concise", DisagreementMode: "explicit", Collaboration: "peer",
		Portable: true, AllowedStyles: []string{"terse", "formal"},
	}
	charRef, err := charProf.CharacterRef()
	if err != nil {
		t.Fatal(err)
	}
	idFacet, err := self.BuildIdentityFacet(ctx, self.IdentityBuildInput{
		Subject: subj, Audience: aud, Lineage: lin, Incarnation: inc,
		Config: self.CognitiveConfig{
			Schema: self.SchemaVersion, Ref: cfgA, ModelProfile: cfgA.ID,
			PolicyProfile: fx.Initial.Policy, ToolProfile: "go-vet", Environment: "local",
		},
		Charter: self.CharterRef{
			Ref:        self.Ref{ID: "charter-1", Revision: "v1", Digest: self.DigestBytes([]byte("charter-1")), ScopeRef: pk},
			Authority:  self.ExternalHumanCharterAuthority,
			ApprovedAt: now.Add(-24 * time.Hour),
		},
		Character: charRef, CharacterProfile: charProf, Habits: []self.HabitInput{},
		Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		t.Fatal(err)
	}
	idFP, err := idFacet.FacetPayload()
	if err != nil {
		t.Fatal(err)
	}

	claims := make([]self.Claim, 0, len(fx.Initial.History))
	for _, h := range fx.Initial.History {
		origin, finding, curr := self.OriginObserved, self.FindingSupported, self.CurrencyCurrent
		if h.Kind == "reported" {
			origin, finding = self.OriginReported, self.FindingUnknown
		}
		if h.ID == "build-17" {
			curr = self.CurrencySuperseded
		}
		valMap := map[string]any{"author": h.Author, "source": h.Source}
		if h.Build != nil {
			valMap["build"] = int64(*h.Build)
		}
		if h.Assertion != "" {
			valMap["assertion"] = h.Assertion
		}
		valRaw, _ := self.CanonicalJSON(valMap)
		var sup *self.Ref
		if h.Supersedes != "" {
			r := self.Ref{ID: h.Supersedes, Revision: "r1", Digest: self.DigestBytes([]byte(h.Supersedes)), ScopeRef: pk}
			sup = &r
		}
		claims = append(claims, self.Claim{
			Schema: self.SchemaVersion, ID: h.ID, Revision: "r1", Subject: subj,
			Predicate: "history." + h.Kind, TypedValue: valRaw, ScopeRef: pk,
			Origin: origin, Finding: finding, Currency: curr, ValidFrom: now.Add(-time.Minute),
			Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
			Supersedes: sup, Coverage: self.CoverageComplete,
		})
	}
	knowFP, err := (self.KnowledgeFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk,
		PolicyRevision: fx.Initial.Policy, ConfigRef: cfgA, AsOf: now,
		Claims: claims, Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
	}).FacetPayload([]string{"builds", "statements"})
	if err != nil {
		t.Fatal(err)
	}

	p1, p2 := fx.Initial.Competence[0], fx.Initial.Competence[1]
	reviewKey := self.CompetenceKey{
		Capability: p1.Capability, WorkloadDefinition: "standard",
		ModelProfile: p1.Configuration, PolicyProfile: fx.Initial.Policy,
		ToolProfile: "go-vet", Environment: "local",
		EvaluationMethod: p1.Method, Population: p1.Population,
	}
	parserKey := self.CompetenceKey{
		Capability: p2.Capability, WorkloadDefinition: p2.Population,
		ModelProfile: fx.Initial.Configuration, PolicyProfile: fx.Initial.Policy,
		ToolProfile: p2.Configuration, Environment: "local",
		EvaluationMethod: p2.Method, Population: p2.Population,
		IrrelevantDimensions: []string{"modelProfile"},
	}
	mkReceipts := func(capName, cohort string, key self.CompetenceKey, pass, fail, abstain int) []self.OutcomeReceipt {
		var out []self.OutcomeReceipt
		seq := 0
		add := func(d self.OutcomeDisposition, n int) {
			for i := 0; i < n; i++ {
				seq++
				id := cohort + "-" + strconv.Itoa(seq)
				out = append(out, self.OutcomeReceipt{
					DedupKey: self.OutcomeDedupKey{
						Owner: "builds", Study: cohort, Arm: "a1",
						Assignment: id, TerminalGeneration: "g1", EvaluatorPin: key.EvaluationMethod,
					},
					CohortID:       cohort,
					Key:            key,
					Disposition:    d,
					TerminalAt:     now.Add(-2 * time.Minute),
					SourceID:       "builds",
					SamplingWindow: "w-1",
					Provenance:     "test",
					Unit:           "cases",
					EvidenceRef:    self.Ref{ID: id, Revision: "r1", Digest: self.DigestBytes([]byte(id)), ScopeRef: pk},
				})
			}
		}
		add(self.DispositionPass, pass)
		add(self.DispositionFail, fail)
		add(self.DispositionAbstain, abstain)
		return out
	}
	deps := make([]self.CapabilityDependency, 0, len(fx.Initial.Dependencies))
	for _, d := range fx.Initial.Dependencies {
		deps = append(deps, self.CapabilityDependency{DependentID: d.Claim, Requires: d.Requires})
	}
	exp := now.Add(time.Hour)
	capFacet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: fx.Initial.Policy, ConfigRef: cfgA,
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: cfgA.ID, PolicyProfile: fx.Initial.Policy,
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: p1.Method, Population: p1.Population,
			PerCapability: map[string]self.CapabilityTarget{
				"parse.local": {
					WorkloadDefinition: p2.Population, ToolProfile: p2.Configuration,
					EvaluationMethod: p2.Method, Population: p2.Population,
				},
			},
			MethodIrrelevance: map[string][]string{"deterministic-1": {"modelProfile"}},
		},
		AsOf: now,
		Receipts: append(
			mkReceipts(p1.Capability, p1.ID, reviewKey, p1.Pass, p1.Fail, p1.Abstain),
			mkReceipts(p2.Capability, p2.ID, parserKey, p2.Pass, p2.Fail, p2.Abstain)...,
		),
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: p1.Capability, SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: p2.Capability, SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Dependencies: deps,
	})
	if err != nil {
		t.Fatal(err)
	}
	capFP, err := capFacet.FacetPayload([]string{"builds"})
	if err != nil {
		t.Fatal(err)
	}
	relFacet, err := self.BuildRelationshipFacet(ctx, self.RelationshipBuildInput{
		Subject: subj, Audience: aud, Records: []self.RelationshipRecordInput{},
		Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		t.Fatal(err)
	}
	relFP, err := relFacet.FacetPayload()
	if err != nil {
		t.Fatal(err)
	}
	var out [self.FacetCount]self.FacetPayload
	for i, k := range self.AllFacetKinds() {
		switch k {
		case self.FacetIdentity:
			out[i] = idFP
		case self.FacetKnowledge:
			out[i] = knowFP
		case self.FacetCapabilities:
			out[i] = capFP
		case self.FacetRelationships:
			out[i] = relFP
		default:
			out[i] = self.FacetPayload{
				Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk,
				LogicalDigest: self.DigestBytes([]byte("empty-" + string(k))),
				CanonicalJSON: json.RawMessage(`{}`),
			}
		}
	}
	return out
}

func TestQ0SubprocessColdRestartAndCLIModes(t *testing.T) {
	ctx := t.Context()
	bin := q0BuildAdaBinary(t)

	// 1. Default-dark checks: neither `ada self` nor `ada -mode=self` runs without --enable-self.
	emptyDir := t.TempDir()
	for _, argv := range [][]string{
		{"self"},
		{"-mode=self"},
		{"self", "identity"},
		{"-mode=self", "--json", "identity"},
		{"-state-dir=" + emptyDir, "self"},
		{"self", "-state-dir=" + emptyDir, "identity"},
		{"-mode=self", "-state-dir=" + emptyDir},
	} {
		stdout, stderr, err := q0RunAda(t, bin, argv...)
		if err == nil {
			t.Fatalf("expected non-zero exit for dark args %v, got stdout=%q", argv, stdout)
		}
		if stdout != "" {
			t.Fatalf("expected 0 stdout bytes for dark args %v, got %q", argv, stdout)
		}
		if !strings.Contains(strings.ToLower(stderr), "disabled") && !strings.Contains(strings.ToLower(stderr), "unavailable") {
			t.Fatalf("expected disabled/unavailable stderr for %v, got %q", argv, stderr)
		}
	}
	// Missing or uninitialized state-dir fails closed without creating files even with --enable-self.
	for _, argv := range [][]string{
		{"self", "--enable-self"},
		{"-mode=self", "--enable-self"},
		{"-state-dir=" + emptyDir, "self", "--enable-self"},
	} {
		stdout, _, err := q0RunAda(t, bin, argv...)
		if err == nil || stdout != "" {
			t.Fatalf("expected fail-closed for %v: err=%v stdout=%q", argv, err, stdout)
		}
	}
	if entries, err := os.ReadDir(emptyDir); err != nil || len(entries) != 0 {
		t.Fatalf("emptyDir was mutated: entries=%v err=%v", entries, err)
	}

	// 2. Identity-spoofing flags rejected.
	for _, argv := range [][]string{
		{"self", "--enable-self", "--principal=spoof"},
		{"self", "--enable-self", "--tenant=spoof"},
		{"self", "--enable-self", "--subject=spoof"},
		{"-mode=self", "--enable-self", "--principal=spoof"},
		{"--principal=spoof", "self", "--enable-self"},
	} {
		stdout, _, err := q0RunAda(t, bin, argv...)
		if err == nil || stdout != "" {
			t.Fatalf("expected spoof flag rejected for %v: err=%v stdout=%q", argv, err, stdout)
		}
	}

	// 3. Existing CLI modes remain unaffected.
	if stdout, stderr, err := q0RunAda(t, bin, "-mode=wake", "-state-dir="+t.TempDir()); err != nil || !strings.Contains(stdout, `"mode":"wake"`) {
		t.Fatalf("-mode=wake broken: err=%v stdout=%q stderr=%q", err, stdout, stderr)
	}
	if stdout, stderr, err := q0RunAda(t, bin, "-mode=conformance", "-state-dir="+t.TempDir()); err != nil || !strings.Contains(stdout, `"status":"ok"`) {
		t.Fatalf("-mode=conformance broken: err=%v stdout=%q stderr=%q", err, stdout, stderr)
	}
	if _, _, err := q0RunAda(t, bin, "-mode=nonexistent"); err == nil {
		t.Fatal("expected unknown -mode to exit non-zero")
	}

	// 4. Load synthetic restart.json fixture and seed on-disk localstore.
	rawFX, err := os.ReadFile(filepath.Join("self", "internal", "testscenario", "testdata", "restart.json"))
	if err != nil {
		t.Fatalf("read restart.json: %v", err)
	}
	var fx q0RestartFixture
	if err := json.Unmarshal(rawFX, &fx); err != nil {
		t.Fatalf("decode restart.json: %v", err)
	}
	if !fx.Synthetic {
		t.Fatal("fixture must be synthetic")
	}
	fxClock, err := time.Parse(time.RFC3339, fx.Clock)
	if err != nil {
		t.Fatalf("parse clock: %v", err)
	}
	// CLI always uses real UTC time (no persisted clock override). Anchor
	// historical synthetic timestamps slightly in the past and keep ValidUntil
	// strictly in the future relative to real UTC time.
	now := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Minute)
	aud := self.Audience{
		Tenant: fx.Audience.Tenant, Subject: fx.Audience.Subject, Principal: fx.Audience.Principal,
		Conversation: fx.Audience.Conversation, Purpose: fx.Audience.Purpose, Task: fx.Audience.Task,
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a@r1"))}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b@r2"))}
	lim := defaultSelfViewLimits()

	stateDir := t.TempDir()
	selfDir := filepath.Join(stateDir, "self")
	openPub := func(clk time.Time) (*localstore.Store, *self.LocalPublisher, self.LocalPublisherConfig) {
		st, oerr := localstore.Open(selfDir, localstore.WithClock(func() time.Time { return clk }))
		if oerr != nil {
			t.Fatalf("localstore.Open: %v", oerr)
		}
		ret := self.DefaultRetentionPolicy()
		pc, oerr := localstore.NewLocalPublisherConfig(st, &ret)
		if oerr != nil {
			t.Fatalf("NewLocalPublisherConfig: %v", oerr)
		}
		pc.Clock = func() time.Time { return clk }
		pub, oerr := self.NewLocalPublisher(pc)
		if oerr != nil {
			t.Fatalf("NewLocalPublisher: %v", oerr)
		}
		return st, pub, pc
	}

	st, pub, pc := openPub(now)
	facetPayloads := q0SeedRestartFacets(t, ctx, fx, aud, now)
	var frefs [self.FacetCount]self.FacetRef
	for i, fp := range facetPayloads {
		dig, serr := pub.StageFacetPayload(ctx, fp)
		if serr != nil {
			t.Fatalf("StageFacetPayload %s: %v", fp.Kind, serr)
		}
		frefs[i] = self.FacetRef{
			Kind: fp.Kind, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest,
			ObjectRef:         self.Ref{ID: "facet-" + string(fp.Kind), Revision: "r1", Digest: dig, ScopeRef: pk},
			InputDependencies: slices.Clone(fp.InputDependencies),
		}
	}
	idxDig, err := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	wm, err := pc.Revocations.RevocationWatermark(ctx, subj, pk)
	if err != nil {
		t.Fatal(err)
	}
	inc41 := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-41",
		Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now,
	}
	genBefore := self.Generation{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk, Sequence: 1,
		GenerationID:  "gen-before",
		LogicalDigest: self.DigestBytes([]byte("gen-before")),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			MemoryPin: "mem-pin-1", PolicyRevision: fx.Initial.Policy, DisclosureRevision: "disc-1",
			ConfigRef: cfgA, AsOf: now, RevocationWatermark: wm,
			SourcePins: []self.SourcePin{
				{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: self.RolePrimary, Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("builds")), Required: true, Coverage: self.CoverageComplete},
				{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: self.RolePrimary, Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("statements")), Required: false, Coverage: self.CoverageComplete},
			},
		},
		Facets: frefs,
		Coverage: []self.SourceCoverage{
			{SourceID: "builds", Facet: self.FacetKnowledge, Status: self.CoverageComplete},
			{SourceID: "statements", Facet: self.FacetKnowledge, Status: self.CoverageComplete},
		},
		Conflicts:            []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-before", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion:     "eval-1",
		PublicationOperation: "pub-before",
	}
	head1, err := pub.Publish(ctx, inc41, 1, nil, genBefore)
	if err != nil {
		t.Fatalf("Publish gen-before: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reject symlinked self-session.json.
	symTarget := filepath.Join(t.TempDir(), "target.json")
	_ = os.WriteFile(symTarget, []byte(`{}`), 0o600)
	symPath := filepath.Join(stateDir, "self-session.json")
	if err := os.Symlink(symTarget, symPath); err == nil {
		stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self")
		if serr == nil || stdout != "" {
			t.Fatalf("expected symlinked self-session.json rejected: err=%v stdout=%q", serr, stdout)
		}
		_ = os.Remove(symPath)
	}

	ledger := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L9",
		OpenDuties: []self.DutyRef{{ID: "duty-1", Task: "task-1", Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}},
		Holds:      []string{"hold-1"}, Vetoes: []string{},
		Operations:        []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1, Owner: "operator-01", ScopeRef: pk}},
		Delivery:          &self.ReceiptRef{Ref: "del-17", Kind: "delivery", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
		HostStateRevision: "hs-1", CapturedAt: now,
	}
	makeHost := func(inst, pred string, cfg self.ConfigRef, hsRev, curWM string, ts time.Time) self.HostState {
		return self.HostState{
			Schema: self.SchemaVersion, Subject: subj,
			Incarnation: self.Incarnation{
				Schema: self.SchemaVersion, Subject: subj, InstanceID: inst,
				Predecessor: pred, Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: ts,
			},
			ConfigRef: cfg, PolicyRevision: fx.Initial.Policy, DisclosureRevision: "disc-1",
			RevocationWatermark: curWM, HostStateRevision: hsRev,
			ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: ts,
		}
	}
	makeBind := func(genID, memPin string, cfg self.ConfigRef, hsRev, curWM, cp string, _ time.Time) self.ReadingBinding {
		return self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileInvestigation,
			GenerationID: genID, MemoryPin: memPin, PolicyRevision: fx.Initial.Policy,
			DisclosureRevision: "disc-1", RevocationWatermark: curWM, LedgerCheckpoint: cp,
			CurrentConfigRef: cfg, HostStateRevision: hsRev, ValidUntil: time.Now().UTC().Add(time.Hour), Limits: lim,
		}
	}

	// Reject unknown JSON field, persisted `now` override with old binding, expired real-time binding,
	// duplicate keys, trailing data, and oversized (>MaxObjectBytes) payloads with whitespace + trailing token.
	_ = os.WriteFile(symPath, []byte(`{"schema":1,"extra":true}`), 0o600)
	if stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self"); serr == nil || stdout != "" {
		t.Fatalf("expected unknown session field rejected: err=%v stdout=%q", serr, stdout)
	}

	host1 := makeHost("i-41", "", cfgA, "hs-1", wm, now)
	bind1 := makeBind("gen-before", "mem-pin-1", cfgA, "hs-1", wm, "L9", now)
	validRaw := q0WriteSession(t, stateDir, bind1, host1, ledger, lim)

	// Old fixture clock `now` field + expired ValidUntil must NOT freeze real UTC time.
	oldBind := bind1
	oldBind.ValidUntil = fxClock.Add(time.Hour)
	withOldNow, _ := json.Marshal(map[string]any{
		"schema": self.SchemaVersion, "now": fxClock.UTC(),
		"binding": oldBind, "hostState": host1, "ledger": ledger, "ledgerIsolated": true, "limits": lim,
	})
	q0WriteSessionRawAtomic(t, stateDir, withOldNow)
	if stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self"); serr == nil || stdout != "" {
		t.Fatalf("expected persisted old `now` session rejected: err=%v stdout=%q", serr, stdout)
	}

	// Expired real-time binding without `now` (issued at old fxClock, ValidUntil=fxClock+1h) must fail closed.
	q0WriteSession(t, stateDir, oldBind, host1, ledger, lim)
	if stdout, stderr, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self"); serr == nil || stdout != "" || !strings.Contains(stderr, "expired") {
		t.Fatalf("expected expired real-time binding rejected: err=%v stdout=%q stderr=%q", serr, stdout, stderr)
	}

	// Duplicate JSON key rejected via self.DecodeStrictJSON.
	dupRaw := bytes.Replace(validRaw, []byte(`{"`), []byte(`{"schema":1,"`), 1)
	if bytes.Count(dupRaw, []byte(`"schema"`)) < 2 {
		t.Fatalf("failed to construct duplicate-key JSON: %s", dupRaw)
	}
	q0WriteSessionRawAtomic(t, stateDir, dupRaw)
	if stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self"); serr == nil || stdout != "" {
		t.Fatalf("expected duplicate-key session rejected: err=%v stdout=%q", serr, stdout)
	}

	// Trailing token within MaxObjectBytes rejected.
	q0WriteSessionRawAtomic(t, stateDir, append(slices.Clone(validRaw), []byte(" {}")...))
	if stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self"); serr == nil || stdout != "" {
		t.Fatalf("expected trailing-token session rejected: err=%v stdout=%q", serr, stdout)
	}

	// Oversized (>MaxObjectBytes) whitespace padding hiding a trailing token rejected explicitly.
	oversized := make([]byte, 0, len(validRaw)+self.MaxObjectBytes+16)
	oversized = append(oversized, validRaw...)
	oversized = append(oversized, bytes.Repeat([]byte(" "), self.MaxObjectBytes)...)
	oversized = append(oversized, []byte(`{"extra":1}`)...)
	q0WriteSessionRawAtomic(t, stateDir, oversized)
	if stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self"); serr == nil || stdout != "" {
		t.Fatalf("expected >MaxObjectBytes session rejected: err=%v stdout=%q", serr, stdout)
	}

	// Symlinked self-session.lock rejected fail-closed.
	q0WriteSessionRawAtomic(t, stateDir, validRaw)
	lockSym := filepath.Join(stateDir, "self-session.lock")
	lockTarget := filepath.Join(t.TempDir(), "lock-target")
	_ = os.WriteFile(lockTarget, nil, 0o600)
	if err := os.Symlink(lockTarget, lockSym); err == nil {
		stdout, _, serr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self")
		if serr == nil || stdout != "" {
			t.Fatalf("expected symlinked self-session.lock rejected: err=%v stdout=%q", serr, stdout)
		}
		_ = os.Remove(lockSym)
	}

	// 5. Subprocess 1: before restart (`i-41`, `cfg-a`), compare `ada self` vs `ada -mode=self`.
	q0WriteSessionRawAtomic(t, stateDir, validRaw)
	digestBefore := q0DirContentDigest(t, selfDir)

	outSub, errSub, runErr := q0RunAda(t, bin, "self", "--enable-self", "-state-dir="+stateDir, "--json")
	if runErr != nil {
		t.Fatalf("ada self (before): %v\nstderr=%s", runErr, errSub)
	}
	outMode, errMode, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "-mode=self", "--enable-self", "--json")
	if runErr != nil {
		t.Fatalf("ada -mode=self (before): %v\nstderr=%s", runErr, errMode)
	}
	if outSub != outMode {
		t.Fatalf("ada self and -mode=self output diverged:\nsub=%s\nmode=%s", outSub, outMode)
	}
	// Check development facet returns typed unavailable coverage.
	outDev, errDev, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json", "development")
	if runErr != nil {
		t.Fatalf("ada self development: %v\nstderr=%s", runErr, errDev)
	}
	if !strings.Contains(outDev, `"status":"unavailable"`) {
		t.Fatalf("expected typed unavailable coverage for development, got: %s", outDev)
	}

	// 5b. Deterministic barrier tests exercising internal/adacli's host-coordinated session guard
	// (run while gen-before is active and unrevoked, via `go test -overlay` so unowned internal/adacli/*_test.go stay untouched).
	q0RunMainGuardBarrierOverlayTest(t, stateDir, validRaw, bind1, host1, ledger, lim)
	q0WriteSessionRawAtomic(t, stateDir, validRaw)

	// 6. Swap without restart (`i-41`, `cfg-b`) and restart without swap (`i-42`, `cfg-a`).
	lgSwap := ledger.Clone()
	lgSwap.HostStateRevision = "hs-1b"
	q0WriteSession(t, stateDir, makeBind("gen-before", "mem-pin-1", cfgB, "hs-1b", wm, "L9", now), makeHost("i-41", "", cfgB, "hs-1b", wm, now), lgSwap, lim)
	outSwapOnly, errSO, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json")
	if runErr != nil || !strings.Contains(outSwapOnly, `"configRefId":"cfg-b"`) || !strings.Contains(outSwapOnly, `"i-41"`) {
		t.Fatalf("swap-without-restart mismatch: err=%v stderr=%s out=%s", runErr, errSO, outSwapOnly)
	}
	lgRst := ledger.Clone()
	lgRst.HostStateRevision = "hs-1c"
	lgRst.CapturedAt = now.Add(time.Minute)
	q0WriteSession(t, stateDir, makeBind("gen-before", "mem-pin-1", cfgA, "hs-1c", wm, "L9", now.Add(time.Minute)), makeHost("i-42", "i-41", cfgA, "hs-1c", wm, now.Add(time.Minute)), lgRst, lim)
	outRestartOnly, errRO, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "-mode=self", "--enable-self", "--json")
	if runErr != nil || !strings.Contains(outRestartOnly, `"configRefId":"cfg-a"`) || !strings.Contains(outRestartOnly, `"i-42"`) {
		t.Fatalf("restart-without-swap mismatch: err=%v stderr=%s out=%s", runErr, errRO, outRestartOnly)
	}

	// 7. Subprocess 2: real cold restart (`i-42`, `cfg-b`, zero retained context).
	now2 := now.Add(2 * time.Minute)
	ledger.HostStateRevision = "hs-2"
	ledger.CapturedAt = now2
	host2 := makeHost("i-42", "i-41", cfgB, "hs-2", wm, now2)
	bind2 := makeBind("gen-before", "mem-pin-1", cfgB, "hs-2", wm, "L9", now2)
	q0WriteSession(t, stateDir, bind2, host2, ledger, lim)

	outWake2, errW2, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json")
	if runErr != nil {
		t.Fatalf("cold restart wake: %v\nstderr=%s", runErr, errW2)
	}
	for _, want := range []string{`"permission":"recheck_required"`, `"configRefId":"cfg-b"`, `"i-42"`, `"build-18"`, `"duty-1"`, `"hold-1"`, `"op-7"`} {
		if !strings.Contains(outWake2, want) {
			t.Fatalf("cold restart wake missing %s: %s", want, outWake2)
		}
	}
	// Explain said-1 -> origin=reported.
	outExp, errExp, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json", "explain", "said-1")
	if runErr != nil || !strings.Contains(outExp, `"origin":"reported"`) {
		t.Fatalf("explain said-1 mismatch: err=%v stderr=%s out=%s", runErr, errExp, outExp)
	}
	// Simulate without parser-1 -> newlyAffected includes parser-fit, zero durable writes.
	outSim, errSim, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "-mode=self", "--enable-self", "--json", "simulate", "--without-capability", "parser-1")
	if runErr != nil || !strings.Contains(outSim, `"parser-fit"`) {
		t.Fatalf("simulate --without-capability parser-1: err=%v stderr=%s out=%s", runErr, errSim, outSim)
	}
	// Also test dark mode again against the live seeded store.
	if stdout, _, derr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "identity"); derr == nil || stdout != "" {
		t.Fatalf("expected seeded store dark without --enable-self: err=%v stdout=%q", derr, stdout)
	}
	if digestAfter := q0DirContentDigest(t, selfDir); digestBefore != digestAfter {
		t.Fatalf("read-only CLI commands mutated localstore: before=%s after=%s", digestBefore, digestAfter)
	}

	// 8. Advance ledger to L10 + duty-2, restoreAsSuccessor from gen-before, verify subprocess 3.
	now3 := now2.Add(time.Minute)
	ledger.Checkpoint = "L10"
	ledger.HostStateRevision = "hs-3"
	ledger.CapturedAt = now3
	ledger.OpenDuties = append(ledger.OpenDuties, self.DutyRef{
		ID: "duty-2", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk,
	})
	host3 := makeHost("i-42", "i-41", cfgB, "hs-3", wm, now3)
	st, pub, pc = openPub(now3)
	restored, err := pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation:            host3.Incarnation,
		OwnerEpoch:             2,
		ExpectedHead:           head1,
		TargetGenerationID:     "gen-before",
		NewGenerationID:        "gen-restored",
		OperationID:            "op-restore-1",
		AsOf:                   now3,
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
		CurrentMemoryPin:       "mem-pin-2",
		CurrentPolicyRevision:  fx.Initial.Policy,
		CurrentDisclosureRev:   "disc-1",
		CurrentConfigRef:       cfgB,
		CurrentRevocationWM:    wm,
		LiveLedgerCheckpoint:   "L10",
		LiveHostStateRevision:  "hs-3",
		EvaluatorVersion:       "eval-1",
	})
	if err != nil {
		t.Fatalf("RestoreAsSuccessor: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	bind3 := makeBind(restored.Generation.GenerationID, "mem-pin-2", cfgB, "hs-3", wm, "L10", now3)
	q0WriteSession(t, stateDir, bind3, host3, ledger, lim)
	outWake3, errW3, runErr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json")
	if runErr != nil {
		t.Fatalf("subprocess after restoreAsSuccessor: %v\nstderr=%s", runErr, errW3)
	}
	for _, want := range []string{`"ledgerCheckpoint":"L10"`, `"duty-1"`, `"duty-2"`, `"op-7"`, `"configRefId":"cfg-b"`} {
		if !strings.Contains(outWake3, want) {
			t.Fatalf("post-restore wake missing %s: %s", want, outWake3)
		}
	}

	// 9. Revoke `statements` durably -> subprocess 4 cannot explain said-1 (current or historical).
	now4 := now3.Add(time.Minute)
	st, pub, pc = openPub(now4)
	wmRev, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-statements", Subject: subj, Partition: pk,
		SourceID: "statements", Revision: 1, RevokedAt: now4, Reason: "scenario revoke",
	})
	if err != nil {
		t.Fatalf("RecordRevocation: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	host4 := makeHost("i-42", "i-41", cfgB, "hs-4", wmRev, now4)
	ledger.HostStateRevision = "hs-4"
	for _, targetGen := range []string{"gen-restored", "gen-before"} {
		bind4 := makeBind(targetGen, "mem-pin-2", cfgB, "hs-4", wmRev, "L10", now4)
		q0WriteSession(t, stateDir, bind4, host4, ledger, lim)
		stdout, stderr, rerr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json", "explain", "said-1")
		if rerr == nil || stdout != "" {
			t.Fatalf("explain said-1 (%s) unexpectedly succeeded after revoke: err=%v stdout=%q", targetGen, rerr, stdout)
		}
		if strings.Contains(stderr, "launch studies") {
			t.Fatalf("revoked claim body leaked in stderr: %q", stderr)
		}
	}

	// 10. Expired ValidUntil fails closed.
	expBind := bind3
	expBind.ValidUntil = time.Now().UTC().Add(-time.Second)
	q0WriteSession(t, stateDir, expBind, host3, ledger, lim)
	if stdout, _, rerr := q0RunAda(t, bin, "-state-dir="+stateDir, "self", "--enable-self", "--json"); rerr == nil || stdout != "" {
		t.Fatalf("expired binding unexpectedly succeeded: err=%v stdout=%q", rerr, stdout)
	}
}

func q0RunMainGuardBarrierOverlayTest(t *testing.T, stateDir string, validRaw []byte, bind self.ReadingBinding, host self.HostState, ledger self.LiveLedgerSnapshot, lim self.Limits) {
	t.Helper()
	// Hold LOCK_EX from the parent test briefly and verify the subprocess respects it before reading.
	lockPath := filepath.Join(stateDir, "self-session.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		_ = lf.Close()
		t.Fatal(err)
	}
	_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
	_ = lf.Close()

	// Prepare updated session with bumped HostStateRevision and Ledger.Checkpoint.
	updHost := host.Clone()
	updHost.HostStateRevision = "hs-99"
	updLedger := ledger.Clone()
	updLedger.HostStateRevision = "hs-99"
	updLedger.Checkpoint = "L99"
	updBind := bind
	updBind.HostStateRevision = "hs-99"
	updBind.LedgerCheckpoint = "L99"
	updRaw, err := json.Marshal(map[string]any{
		"schema": self.SchemaVersion, "binding": updBind, "hostState": updHost,
		"ledger": updLedger, "ledgerIsolated": true, "limits": lim,
	})
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	validFile := filepath.Join(tmpDir, "valid.json")
	updFile := filepath.Join(tmpDir, "updated.json")
	if err := os.WriteFile(validFile, validRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(updFile, updRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	overlaySrc := `package adacli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func atomicReplace(t *testing.T, stateDir string, data []byte) {
	t.Helper()
	lockPath := filepath.Join(stateDir, "self-session.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	defer syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
	tmp := filepath.Join(stateDir, "self-session.json.tmp")
	dst := filepath.Join(stateDir, "self-session.json")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatal(err)
	}
}

func TestQ0MainGuardBarriers(t *testing.T) {
	ctx := t.Context()
	stateDir := os.Getenv("Q0_STATE_DIR")
	validRaw, err := os.ReadFile(os.Getenv("Q0_VALID_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	updRaw, err := os.ReadFile(os.Getenv("Q0_UPD_FILE"))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Replace host revision/ledger between open and read admission -> pin_changed, 0 bytes.
	atomicReplace(t, stateDir, validRaw)
	var out bytes.Buffer
	gw := &guardedSelfWriter{ctx: ctx, out: &out}
	opts := selfCLIOptions{
		EnableSelf: true,
		JSON:       true,
		Open: func(octx context.Context) (*selfCLISession, error) {
			sess, guard, oerr := openLocalSelfSessionWithGuard(octx, stateDir)
			if oerr != nil {
				return nil, oerr
			}
			gw.guard.Store(guard)
			atomicReplace(t, stateDir, updRaw)
			return sess, nil
		},
	}
	if err := runSelfArgs(ctx, gw, opts, []string{"identity"}); err == nil || !strings.Contains(err.Error(), "pin_changed") || out.Len() != 0 {
		t.Fatalf("open->read drift: err=%v out=%q", err, out.String())
	}

	// 2. Replace host revision/ledger between read completion and guarded output write -> pin_changed, 0 bytes.
	atomicReplace(t, stateDir, validRaw)
	sess, guard, err := openLocalSelfSessionWithGuard(ctx, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	if _, err := executeSelfCommand(ctx, sess, selfParsedArgs{subcmd: "identity"}); err != nil {
		t.Fatalf("executeSelfCommand before drift: %v", err)
	}
	out.Reset()
	gw2 := &guardedSelfWriter{ctx: ctx, out: &out}
	gw2.guard.Store(guard)
	atomicReplace(t, stateDir, updRaw)
	if n, err := gw2.Write([]byte("{\"ok\":true}\n")); err == nil || !strings.Contains(err.Error(), "pin_changed") || n != 0 || out.Len() != 0 {
		t.Fatalf("read->write drift: n=%d err=%v out=%q", n, err, out.String())
	}

	// 3. Host LOCK_EX on self-session.lock blocks guard.run until released (and expires cleanly on cancelled ctx).
	lockPath := filepath.Join(stateDir, "self-session.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		_ = lf.Close()
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := guard.run(shortCtx, func(selfHostSessionFile) error { return nil }); err == nil {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
		_ = lf.Close()
		t.Fatal("guard.run bypassed exclusive host LOCK_EX")
	}
	_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
	_ = lf.Close()

	// 4. Expired real-time timestamp passed to readLocalSelfSession rejected even on valid file.
	if _, _, err := readLocalSelfSession(filepath.Join(stateDir, "self-session.json"), time.Now().UTC().Add(2*time.Hour)); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected expired error for future clock, got %v", err)
	}
}
`
	overlayGo := filepath.Join(tmpDir, "q0_barrier_overlay_test.go")
	if err := os.WriteFile(overlayGo, []byte(overlaySrc), 0o600); err != nil {
		t.Fatal(err)
	}
	targetAbs, err := filepath.Abs(filepath.Join("internal", "adacli", "q0_barrier_overlay_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	overlayJSON, err := json.Marshal(map[string]map[string]string{
		"Replace": {targetAbs: overlayGo},
	})
	if err != nil {
		t.Fatal(err)
	}
	overlayPath := filepath.Join(tmpDir, "overlay.json")
	if err := os.WriteFile(overlayPath, overlayJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-mod=readonly", "-count=1", "-v", "-overlay="+overlayPath, "-run=^TestQ0MainGuardBarriers$", "./internal/adacli")
	cmd.Env = append(os.Environ(),
		"GOWORK=off", "GOPROXY=off",
		"Q0_STATE_DIR="+stateDir,
		"Q0_VALID_FILE="+validFile,
		"Q0_UPD_FILE="+updFile,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("overlay barrier test failed: %v\n%s", err, out)
	}
	outStr := string(out)
	if !strings.Contains(outStr, "--- PASS: TestQ0MainGuardBarriers") || strings.Contains(outStr, "no tests to run") {
		t.Fatalf("overlay barrier test did not execute TestQ0MainGuardBarriers:\n%s", outStr)
	}
	t.Logf("Q0_OVERLAY_BARRIERS_PASS target=./internal/adacli\n%s", strings.TrimSpace(outStr))
}

func TestQ0ShadowComparisonVsFirstWake(t *testing.T) {
	ctx := t.Context()
	for _, includeReceipt := range []bool{false, true} {
		name := "without_receipt"
		if includeReceipt {
			name = "with_receipt"
		}
		t.Run(name, func(t *testing.T) {
			memDir := filepath.Join(t.TempDir(), "memory")
			mh, err := OpenMemoryHost(memDir, "demo", "ada-01")
			if err != nil {
				t.Fatalf("OpenMemoryHost: %v", err)
			}
			aud, gen, err := SeedDemoReleaseMemory(ctx, mh, includeReceipt)
			if err != nil {
				t.Fatalf("SeedDemoReleaseMemory: %v", err)
			}
			fwBefore, err := mh.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
			if err != nil {
				t.Fatalf("FirstWake: %v", err)
			}

			selfAud := self.Audience{
				Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal,
				Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task,
			}
			store, reader, nowFn, hostState, ledger, stateMu := makeSelfViewFixture(t, selfAud, gen.Pin)
			defer func() { _ = reader.Close() }()
			now := nowFn()
			pk := selfAud.PartitionKey()
			stateMu.Lock()
			ledger.Checkpoint = fwBefore.Checkpoint
			ledger.OpenDuties = []self.DutyRef{{
				ID: fwBefore.OpenDuty, Task: aud.Task, Target: "build-18",
				Owner: aud.Principal, Status: "open", ScopeRef: pk,
			}}
			ledger.HostStateRevision = "hs-1"
			stateMu.Unlock()
			_ = store

			lim := defaultSelfViewLimits()
			view, err := mh.NewSelfReadingView(SelfReadingViewConfig{
				Audience: selfAud,
				Profile:  self.ReadingProfileWake,
				Reader:   reader,
				Limits:   lim,
				BindingForPin: func(_ context.Context, a self.Audience, p self.ReadingProfile, pin string, l self.Limits) (self.ReadRequest, error) {
					stateMu.RLock()
					hs := hostState.Clone()
					lg := ledger.Clone()
					stateMu.RUnlock()
					return self.ReadRequest{
						Binding: self.ReadingBinding{
							Audience: a, Profile: p, GenerationID: "g-1", MemoryPin: pin,
							PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
							RevocationWatermark: "wm-1", LedgerCheckpoint: lg.Checkpoint,
							CurrentConfigRef: hs.ConfigRef, HostStateRevision: hs.HostStateRevision,
							ValidUntil: now.Add(time.Hour), Limits: l,
						},
						HostState: &hs, Ledger: &lg, LedgerIsolated: true, Limits: l,
					}, nil
				},
			})
			if err != nil {
				t.Fatalf("NewSelfReadingView: %v", err)
			}
			if got := mh.invalidationSubscriberCount(); got != 1 {
				t.Fatalf("subscriber count=%d, want 1", got)
			}
			vctx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- view.Run(vctx) }()
			view.Approve(gen.Pin)
			rd := waitSelfPublished(t, view)

			epBefore, err := reader.CurrentEpoch(selfAud)
			if err != nil {
				t.Fatalf("CurrentEpoch: %v", err)
			}
			var admittedBytes []byte
			if err := AdmitSelfReading(ctx, view, reader, self.AdmitRequest{ExpectedEpoch: epBefore}, func(_ self.Reading, raw []byte) error {
				admittedBytes = slices.Clone(raw)
				return nil
			}); err != nil {
				t.Fatalf("AdmitSelfReading: %v", err)
			}
			if rd.Binding.MemoryPin != gen.Pin || rd.Binding.LedgerCheckpoint != fwBefore.Checkpoint {
				t.Fatalf("shadow pin/checkpoint mismatch: sui=(%s,%s) fw=(%s,%s)",
					rd.Binding.MemoryPin, rd.Binding.LedgerCheckpoint, gen.Pin, fwBefore.Checkpoint)
			}
			if !strings.Contains(string(admittedBytes), `"review-1"`) || !strings.Contains(string(admittedBytes), `"recheck_required"`) {
				t.Fatalf("shadow reading missing duty/permission: %s", admittedBytes)
			}
			if fwBefore.Build != 18 || fwBefore.Review != "unknown" {
				t.Fatalf("unexpected FirstWake baseline: %+v", fwBefore)
			}
			// Prior FirstWake unchanged by Sui shadow read.
			fwAfter, err := mh.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
			if err != nil {
				t.Fatalf("FirstWake after shadow: %v", err)
			}
			b1, _ := json.Marshal(fwBefore)
			b2, _ := json.Marshal(fwAfter)
			if !bytes.Equal(b1, b2) {
				t.Fatalf("FirstWake mutated by Sui shadow:\nbefore=%s\nafter=%s", b1, b2)
			}

			// Revocation via MemoryHost invalidates the Sui view and rejects AdmitSelfReading.
			if err := mh.Revoke(memory.Revocation{
				ID:       "rev-shadow-1",
				Tenant:   aud.Tenant,
				Subject:  aud.Subject,
				SourceID: "release-journal",
			}); err != nil {
				t.Fatalf("mh.Revoke: %v", err)
			}
			if err := AdmitSelfReading(ctx, view, reader, self.AdmitRequest{ExpectedEpoch: epBefore}, func(self.Reading, []byte) error {
				t.Fatal("emit must not run after revocation")
				return nil
			}); err == nil {
				t.Fatal("AdmitSelfReading succeeded after revocation")
			}

			if err := view.Drain(ctx); err != nil {
				t.Fatalf("view.Drain: %v", err)
			}
			<-done
			if got := mh.invalidationSubscriberCount(); got != 0 {
				t.Fatalf("subscriber count after close=%d, want 0", got)
			}
		})
	}
}

func TestQ0DisableAndRollbackDrill_C20(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	memDir := filepath.Join(root, "memory")
	obDir := filepath.Join(root, "obligation")
	selfDir := filepath.Join(root, "self")
	now := time.Date(2026, 12, 22, 12, 5, 0, 0, time.UTC)

	mh, err := OpenMemoryHost(memDir, "demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	aud, gen, err := SeedDemoReleaseMemory(ctx, mh, true)
	if err != nil {
		t.Fatal(err)
	}
	obScope := mater.Scope{Tenant: "demo", Application: "ada-q0", Subject: "ada-01", Kind: mater.Obligation}
	obStore, err := OpenDurableStore(obDir, obScope, 100)
	if err != nil {
		t.Fatal(err)
	}
	budgetBefore := obStore.Budget().Available()
	slotsBefore := len(obStore.Slots())

	ls, err := localstore.Open(selfDir, localstore.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	ret := self.DefaultRetentionPolicy()
	pc, err := localstore.NewLocalPublisherConfig(ls, &ret)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := self.NewLocalPublisher(pc)
	if err != nil {
		t.Fatal(err)
	}
	selfAud := self.Audience{
		Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal,
		Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task,
	}
	var mu sync.RWMutex
	reader, err := self.NewSelfReader(self.ReaderConfig{
		Flags:          self.FeatureFlags{Enabled: true},
		Generations:    pub.ReadOnly(),
		Revocations:    pc.Revocations,
		LedgerIsolated: true,
		Clock:          func() time.Time { return now },
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			mu.RLock()
			defer mu.RUnlock()
			return fn()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	view, err := mh.NewSelfReadingView(SelfReadingViewConfig{
		Audience: selfAud, Profile: self.ReadingProfileWake, Reader: reader, Limits: defaultSelfViewLimits(),
		BindingForPin: func(context.Context, self.Audience, self.ReadingProfile, string, self.Limits) (self.ReadRequest, error) {
			return self.ReadRequest{}, errors.New("unused")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if mh.invalidationSubscriberCount() != 1 {
		t.Fatalf("expected 1 subscriber, got %d", mh.invalidationSubscriberCount())
	}

	// Record post-generation revocation and advance live MemoryHost ledger while Sui is active.
	if _, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-post-1", Subject: selfAud.SubjectID(),
		Partition: selfAud.PartitionKey(), SourceID: "notes", Revision: 1, RevokedAt: now, Reason: "rollback drill",
	}); err != nil {
		t.Fatal(err)
	}
	if err := mh.UpdateLedger(memory.Ledger{
		Checkpoint: "ledger-3",
		OpenDuty:   "duty-3",
		OpenDuties: []memory.Duty{
			{ID: "review-1", Summary: "Independent verification for build 18", Blocking: true},
			{ID: "duty-3", Summary: "Post-enable duty preserved across disable", Blocking: true},
		},
		UpdatedAt: now.Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	fwPreDisable, err := mh.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		t.Fatal(err)
	}

	// Disable Sui completely.
	_ = view.Close()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ls.Close(); err != nil {
		t.Fatal(err)
	}
	if mh.invalidationSubscriberCount() != 0 {
		t.Fatalf("expected 0 subscribers after disable, got %d", mh.invalidationSubscriberCount())
	}

	// Reopen MemoryHost & DurableStore cold with Sui disabled and verify full continuity.
	mh2, err := OpenMemoryHost(memDir, "demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	fwPostDisable, err := mh2.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		t.Fatal(err)
	}
	bPre, _ := json.Marshal(fwPreDisable)
	bPost, _ := json.Marshal(fwPostDisable)
	if !bytes.Equal(bPre, bPost) {
		t.Fatalf("FirstWake changed after disabling Sui:\npre=%s\npost=%s", bPre, bPost)
	}
	if fwPostDisable.Checkpoint != "ledger-3" || fwPostDisable.OpenDuty != "duty-3" || fwPostDisable.Build != 18 {
		t.Fatalf("lost live duty/history after rollback: %+v", fwPostDisable)
	}
	obStore2, err := OpenDurableStore(obDir, obScope, 100)
	if err != nil {
		t.Fatal(err)
	}
	if obStore2.Budget().Available() != budgetBefore || len(obStore2.Slots()) != slotsBefore {
		t.Fatalf("obligation state changed after disable: budget %d->%d slots %d->%d",
			budgetBefore, obStore2.Budget().Available(), slotsBefore, len(obStore2.Slots()))
	}

	// Confirm revocation survived cold reopen of localstore too.
	ls2, err := localstore.Open(selfDir, localstore.WithClock(func() time.Time { return now.Add(2 * time.Minute) }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls2.Close() }()
	pc2, err := localstore.NewLocalPublisherConfig(ls2, nil)
	if err != nil {
		t.Fatal(err)
	}
	revs, err := pc2.Revocations.ListRevocations(ctx, selfAud.SubjectID(), selfAud.PartitionKey())
	if err != nil || len(revs) != 1 || revs[0].SourceID != "notes" {
		t.Fatalf("revocation did not survive disable/reopen: revs=%+v err=%v", revs, err)
	}
}
