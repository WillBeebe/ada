package adacli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	selftatrix "github.com/WillBeebe/ada/adapters/self/tatrix"
	"github.com/WillBeebe/ada/self"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

func i1WriteAtomic(t *testing.T, path string, raw []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func i1InitStateDir(t *testing.T, ctx context.Context, now time.Time) (string, self.Audience, self.ConfigRef, selfHostSessionFile, *localstore.Store, self.LocalPublisherConfig) {
	t.Helper()
	stateDir := t.TempDir()
	selfDir := filepath.Join(stateDir, "self")
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "inspection", Task: "task-i1",
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}
	clk := func() time.Time { return now }
	st, err := localstore.Open(selfDir, localstore.WithClock(clk))
	if err != nil {
		t.Fatal(err)
	}
	ret := self.DefaultRetentionPolicy()
	pubCfg, err := localstore.NewLocalPublisherConfig(st, &ret)
	if err != nil {
		t.Fatal(err)
	}
	pubCfg.Clock = clk
	pub, err := self.NewLocalPublisher(pubCfg)
	if err != nil {
		t.Fatal(err)
	}
	wm, err := pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
	if err != nil {
		t.Fatal(err)
	}
	inc := self.Incarnation{
		Schema: self.SchemaVersion, InstanceID: "i-cli-1", Subject: subj,
		Role: self.IncarnationRolePrimary, StartedAt: now, ConfigRef: cfg,
	}
	var frefs [self.FacetCount]self.FacetRef
	for i, kind := range self.AllFacetKinds() {
		fp := self.FacetPayload{
			Schema: self.SchemaVersion, Kind: kind, Subject: subj, Partition: pk,
			LogicalDigest: self.DigestBytes([]byte("empty-" + string(kind))),
			CanonicalJSON: json.RawMessage(`{}`),
		}
		dig, err := pub.StageFacetPayload(ctx, fp)
		if err != nil {
			t.Fatal(err)
		}
		frefs[i] = self.FacetRef{
			Kind: kind, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest,
			ObjectRef: self.Ref{ID: "facet-" + string(kind), Revision: "r1", Digest: dig, ScopeRef: pk},
		}
	}
	idxDig, err := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	gen := self.Generation{
		Schema: self.SchemaVersion, GenerationID: "g-cli-1", Subject: subj, Partition: pk,
		Sequence: 1, LogicalDigest: self.DigestBytes([]byte("g-cli-1")),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			MemoryPin: "pin-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm, ConfigRef: cfg, AsOf: now, SourcePins: []self.SourcePin{},
		},
		Facets: frefs, Coverage: []self.SourceCoverage{}, Conflicts: []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-g-cli-1", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: "pub-g-cli-1",
	}
	if _, err := pub.Publish(ctx, inc, 1, nil, gen); err != nil {
		t.Fatal(err)
	}
	lim := self.DefaultLimits()
	lim.MaxBytes = self.MaxReadingBytes
	lim.MaxItems = 128
	sf := selfHostSessionFile{
		Schema: self.SchemaVersion,
		Binding: self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-cli-1",
			MemoryPin: "pin-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm, LedgerCheckpoint: "L1", CurrentConfigRef: cfg,
			HostStateRevision: "hs-1", ValidUntil: now.Add(time.Hour), Limits: lim,
		},
		HostState: self.HostState{
			Schema: self.SchemaVersion, Subject: subj, Incarnation: inc,
			ConfigRef: cfg, PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
			RevocationWatermark: wm, HostStateRevision: "hs-1",
			ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now,
		},
		Ledger: self.LiveLedgerSnapshot{
			Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L1",
			HostStateRevision: "hs-1", OpenDuties: []self.DutyRef{}, Operations: []self.OperationRef{},
			Vetoes: []string{}, Holds: []string{}, CapturedAt: now,
		},
		LedgerIsolated: true,
		Limits:         lim,
	}
	rawSF, err := self.CanonicalJSON(sf)
	if err != nil {
		t.Fatal(err)
	}
	i1WriteAtomic(t, filepath.Join(stateDir, "self-session.json"), rawSF)
	return stateDir, aud, cfg, sf, st, pubCfg
}

func i1MakeDevSnapshotJSON(t *testing.T, aud self.Audience, cfg self.ConfigRef, now time.Time, entryID string) []byte {
	t.Helper()
	pk := aud.PartitionKey()
	df := selfHostDevelopmentFile{
		Schema: self.SchemaVersion, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Standalone: []selftatrix.StandaloneReceipt{{
			Audience: aud, ConfigRef: cfg, ObservedAt: now.Add(-time.Minute),
			EvaluatorPin: "eval-cli", Population: "standard",
			Report: coretatrix.Report{
				Campaign: "synth-cli", Pin: "eval-cli",
				Entries: []coretatrix.Entry{{
					ID: entryID, Status: "selected", Receipt: "rcpt-cli", CandidatePin: "pin-cli",
					Result: &coretatrix.Result{
						Decision: "advance", Candidate: "cand-cli",
						Evidence: string(self.DigestBytes([]byte(entryID))),
						Reason:   "verified on holdout", Cohort: "eval", HoldoutVerified: true,
					},
				}},
			},
			NodeOwnerAdoptionRefs: map[string]self.Ref{
				entryID: {ID: "adopt-" + entryID, Revision: "r1", Digest: self.DigestBytes([]byte("a-" + entryID)), ScopeRef: pk},
			},
		}},
	}
	raw, err := json.Marshal(df)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func i1MakeJournalSnapshotJSON(t *testing.T, aud self.Audience, now time.Time, topic, label string) []byte {
	t.Helper()
	pk := aud.PartitionKey()
	pol := self.ReflectionPolicy{
		Schema: self.SchemaVersion, Revision: "rp-1", Population: "standard", AlertMetric: "fail",
		MinWindows: 2, WindowSize: 10, MinEligiblePerWindow: 8, MinFailuresPerWindow: 3,
		Cooldown: time.Minute, CostWindow: time.Hour, MaxRecursionDepth: 1, MaxWindowCost: 100,
		MaxOpenQuestions: 8, MaxJournalEntries: 32, MaxProposalsPerQuestion: 4, MaxWakesPerWindow: 8,
	}
	eng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud,
		Policy: pol, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	var labels []string
	if label != "" {
		labels = []string{label}
	}
	if _, err := eng.RecordQuestion(t.Context(), self.QuestionRequest{
		Audience: aud, ObjectiveRef: self.Ref{ID: "obj-1", Revision: "r1", Digest: self.DigestBytes([]byte("obj-1")), ScopeRef: pk},
		AdmittedObjective: true, Topic: topic,
		TriggerRef:  self.Ref{ID: "trig-1", Revision: "r1", Digest: self.DigestBytes([]byte("trig-1")), ScopeRef: pk},
		TriggerKind: self.TriggerVerifiedEvidence, ResolutionMethod: "inspect",
		NextReviewCondition: "next", LabelRefs: labels,
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := eng.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := snap.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestI1CLIFlagsDarkDefaultGuardAndOptionalFiles(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Add(-time.Minute)

	// 1. Default flags are all false; binding before `self` parses both new flags.
	var opts selfCLIOptions
	fs := flag.NewFlagSet("ada", flag.ContinueOnError)
	bindSelfFlags(fs, &opts)
	if opts.EnableSelf || opts.EnableSelfDev || opts.EnableSelfReflection {
		t.Fatalf("expected all flags default false, got %+v", opts)
	}
	if err := fs.Parse([]string{"-enable-self-dev", "-enable-self-reflection", "self", "development"}); err != nil {
		t.Fatal(err)
	}
	if opts.EnableSelf || !opts.EnableSelfDev || !opts.EnableSelfReflection {
		t.Fatalf("unexpected pre-self parsed flags: %+v", opts)
	}

	// 2. EnableSelf=false rejects even when -enable-self-dev or -enable-self-reflection is true (before or after `self`).
	opened := 0
	for _, tc := range []struct {
		base selfCLIOptions
		args []string
	}{
		{selfCLIOptions{EnableSelfDev: true}, []string{"development"}},
		{selfCLIOptions{EnableSelfReflection: true}, []string{"questions"}},
		{selfCLIOptions{}, []string{"development", "--enable-self-dev"}},
		{selfCLIOptions{}, []string{"questions", "--enable-self-reflection"}},
		{selfCLIOptions{}, []string{"--enable-self-dev", "--enable-self-reflection"}},
	} {
		tc.base.OpenWithOptions = func(context.Context, selfCLIOptions) (*selfCLISession, error) {
			opened++
			return nil, errors.New("must not open")
		}
		var buf bytes.Buffer
		if err := runSelfArgs(ctx, &buf, tc.base, tc.args); !errors.Is(err, self.ErrUnavailable) || buf.Len() != 0 {
			t.Fatalf("dark %+v %v: err=%v out=%q", tc.base, tc.args, err, buf.String())
		}
	}
	if opened != 0 {
		t.Fatalf("OpenWithOptions invoked %d times while EnableSelf=false", opened)
	}

	// 3. Backwards compatibility: Open callback still honored when OpenWithOptions is nil.
	legacyCalled := false
	var legacyBuf bytes.Buffer
	_ = runSelfArgs(ctx, &legacyBuf, selfCLIOptions{
		EnableSelf: true,
		Open: func(context.Context) (*selfCLISession, error) {
			legacyCalled = true
			return nil, errors.New("legacy stop")
		},
	}, []string{"identity"})
	if !legacyCalled {
		t.Fatal("legacy Open callback was not invoked")
	}

	// 4. Optional files never statted/opened when their flags are false (even if dangling symlinks).
	stateDir, aud, cfg, sf, st, pubCfg := i1InitStateDir(t, ctx, now)
	_ = st.Close()
	devPath := filepath.Join(stateDir, selfDevSnapshotFile)
	qPath := filepath.Join(stateDir, selfJournalSnapshotFile)
	if err := os.Symlink(filepath.Join(stateDir, "missing-dev"), devPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(stateDir, "missing-q"), qPath); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true}, stateDir, []string{"identity", "--json"}); err != nil {
		t.Fatalf("(On,Off,Off) failed with dangling optional symlinks: %v", err)
	}
	out.Reset()
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true, EnableSelfDev: true}, stateDir, []string{"development", "--json"}); !errors.Is(err, self.ErrUnavailable) || out.Len() != 0 {
		t.Fatalf("symlinked dev file accepted: err=%v out=%q", err, out.String())
	}
	if err := os.Remove(devPath); err != nil {
		t.Fatal(err)
	}
	// Missing dev file with EnableSelfDev=true returns typed CoverageUnavailable ("development facet unwired") while leaving dangling q symlink untouched.
	out.Reset()
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true}, stateDir, []string{"development", "--enable-self-dev", "--json"}); err != nil || !strings.Contains(out.String(), "development facet unwired") {
		t.Fatalf("missing dev file: err=%v out=%q", err, out.String())
	}
	out.Reset()
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true, EnableSelfReflection: true}, stateDir, []string{"questions", "--json"}); !errors.Is(err, self.ErrUnavailable) || out.Len() != 0 {
		t.Fatalf("symlinked questions file accepted: err=%v out=%q", err, out.String())
	}
	if err := os.Remove(qPath); err != nil {
		t.Fatal(err)
	}

	// 5. Valid optional files load read-only, preserve bytes, and reject unknown/tampered/mid-read-changed files.
	devRaw := i1MakeDevSnapshotJSON(t, aud, cfg, now, "n-cli-1")
	qRaw := i1MakeJournalSnapshotJSON(t, aud, now, "cli-open-topic", "")
	devSum := sha256.Sum256(devRaw)
	qSum := sha256.Sum256(qRaw)
	i1WriteAtomic(t, devPath, devRaw)
	i1WriteAtomic(t, qPath, qRaw)

	out.Reset()
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true, EnableSelfDev: true}, stateDir, []string{"development", "--json"}); err != nil || !strings.Contains(out.String(), "n-cli-1") {
		t.Fatalf("valid dev read: err=%v out=%q", err, out.String())
	}
	out.Reset()
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true}, stateDir, []string{"questions", "--enable-self-reflection", "--json"}); err != nil || !strings.Contains(out.String(), "cli-open-topic") {
		t.Fatalf("valid questions read (post-subcmd flag): err=%v out=%q", err, out.String())
	}
	gotDev, _ := os.ReadFile(devPath)
	gotQ, _ := os.ReadFile(qPath)
	if sha256.Sum256(gotDev) != devSum || sha256.Sum256(gotQ) != qSum {
		t.Fatal("read-only CLI modified optional snapshot files")
	}

	// Mid-read pin change on self-development.json fails closed with DiagPinChanged and 0 bytes written.
	sess, guard, err := openLocalSelfSessionWithOptions(ctx, stateDir, selfCLIOptions{EnableSelf: true, EnableSelfDev: true})
	if err != nil {
		t.Fatal(err)
	}
	i1WriteAtomic(t, devPath, i1MakeDevSnapshotJSON(t, aud, cfg, now, "n-cli-2"))
	gw := &guardedSelfWriter{ctx: ctx, out: &bytes.Buffer{}}
	gw.guard.Store(guard)
	if _, werr := gw.Write([]byte("should-not-write")); !errors.Is(werr, self.ErrConflict) || gw.out.(*bytes.Buffer).Len() != 0 {
		_ = sess.Close()
		t.Fatalf("mid-read dev drift: err=%v out=%q", werr, gw.out.(*bytes.Buffer).String())
	}
	_ = sess.Close()
	i1WriteAtomic(t, devPath, devRaw)

	// Mid-read pin change on self-questions.json fails closed with DiagPinChanged and 0 bytes written.
	sessQ, guardQ, err := openLocalSelfSessionWithOptions(ctx, stateDir, selfCLIOptions{EnableSelf: true, EnableSelfReflection: true})
	if err != nil {
		t.Fatal(err)
	}
	i1WriteAtomic(t, qPath, i1MakeJournalSnapshotJSON(t, aud, now, "cli-changed", ""))
	gwQ := &guardedSelfWriter{ctx: ctx, out: &bytes.Buffer{}}
	gwQ.guard.Store(guardQ)
	if _, werr := gwQ.Write([]byte("should-not-write")); !errors.Is(werr, self.ErrConflict) || gwQ.out.(*bytes.Buffer).Len() != 0 {
		_ = sessQ.Close()
		t.Fatalf("mid-read questions drift: err=%v out=%q", werr, gwQ.out.(*bytes.Buffer).String())
	}
	_ = sessQ.Close()

	// Creating a previously absent optional file mid-read also fails closed.
	_ = os.Remove(devPath)
	sessAbs, guardAbs, err := openLocalSelfSessionWithOptions(ctx, stateDir, selfCLIOptions{EnableSelf: true, EnableSelfDev: true})
	if err != nil {
		t.Fatal(err)
	}
	i1WriteAtomic(t, devPath, devRaw)
	gwAbs := &guardedSelfWriter{ctx: ctx, out: &bytes.Buffer{}}
	gwAbs.guard.Store(guardAbs)
	if _, werr := gwAbs.Write([]byte("x")); !errors.Is(werr, self.ErrConflict) {
		_ = sessAbs.Close()
		t.Fatalf("absent->present dev drift: err=%v", werr)
	}
	_ = sessAbs.Close()

	// LOCK_EX on self-session.lock blocks runLocalSelf until context deadline (ErrOutcomeUncertain).
	lf, err := os.OpenFile(filepath.Join(stateDir, "self-session.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lf.Close()
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	out.Reset()
	lockErr := runLocalSelf(shortCtx, &out, selfCLIOptions{EnableSelf: true, EnableSelfDev: true}, stateDir, []string{"development", "--json"})
	cancel()
	_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
	_ = lf.Close()
	if !errors.Is(lockErr, self.ErrOutcomeUncertain) || out.Len() != 0 {
		t.Fatalf("LOCK_EX block: err=%v out=%q", lockErr, out.String())
	}

	// Unknown JSON field in dev snapshot and tampered questions snapshot rejected.
	i1WriteAtomic(t, devPath, []byte(`{"schema":1,"unknown":true}`))
	if err := runLocalSelf(ctx, &bytes.Buffer{}, selfCLIOptions{EnableSelf: true, EnableSelfDev: true}, stateDir, []string{"development"}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("unknown field dev file got %v, want ErrUnavailable", err)
	}
	i1WriteAtomic(t, devPath, devRaw)
	i1WriteAtomic(t, qPath, bytes.Replace(qRaw, []byte("cli-open-topic"), []byte("cli-tampered-x"), 1))
	if err := runLocalSelf(ctx, &bytes.Buffer{}, selfCLIOptions{EnableSelf: true, EnableSelfReflection: true}, stateDir, []string{"questions"}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("tampered questions file got %v, want ErrUnavailable", err)
	}

	// Label-revoked question hidden in `ada self questions`.
	i1WriteAtomic(t, qPath, i1MakeJournalSnapshotJSON(t, aud, now, "secret-topic", "L-secret"))
	st2, err := localstore.Open(filepath.Join(stateDir, "self"), localstore.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	_ = pubCfg
	ret := self.DefaultRetentionPolicy()
	pc2, _ := localstore.NewLocalPublisherConfig(st2, &ret)
	pub2, _ := self.NewLocalPublisher(pc2)
	if _, err := pub2.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-cli-lbl", Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		LabelRef: "L-secret", Revision: 1, RevokedAt: now, Reason: "hide label",
	}); err != nil {
		t.Fatal(err)
	}
	wm2, _ := pc2.Revocations.RevocationWatermark(ctx, aud.SubjectID(), aud.PartitionKey())
	// Re-pin generation & session watermark so revocation takes effect cleanly.
	inc := sf.HostState.Incarnation
	hv, genOld, ok, err := pub2.ReadOnly().LoadHeadGeneration(ctx, aud.SubjectID(), aud.PartitionKey())
	if err != nil || !ok {
		t.Fatalf("LoadHeadGeneration: ok=%v err=%v", ok, err)
	}
	gen2 := genOld.Clone()
	gen2.GenerationID, gen2.ParentID, gen2.Sequence = "g-cli-2", genOld.GenerationID, 2
	gen2.Cut.RevocationWatermark = wm2
	gen2.LogicalDigest = self.DigestBytes([]byte("g-cli-2"))
	gen2.PublicationDigest = ""
	gen2.PublicationOperation = "pub-g-cli-2"
	if _, err := pub2.Publish(ctx, inc, 1, &hv, gen2); err != nil {
		t.Fatal(err)
	}
	_ = st2.Close()
	sf.Binding.GenerationID, sf.Binding.RevocationWatermark = "g-cli-2", wm2
	sf.HostState.RevocationWatermark = wm2
	rawSF2, _ := self.CanonicalJSON(sf)
	i1WriteAtomic(t, filepath.Join(stateDir, "self-session.json"), rawSF2)
	out.Reset()
	if err := runLocalSelf(ctx, &out, selfCLIOptions{EnableSelf: true, EnableSelfReflection: true}, stateDir, []string{"questions", "--json"}); err != nil || strings.Contains(out.String(), "secret-topic") {
		t.Fatalf("label-revoked question leaked: err=%v out=%q", err, out.String())
	}

	// 6. Real compiled binary subprocess check for pre-`self`, post-`self`, `-mode=self`, and dark rejection.
	bin := filepath.Join(t.TempDir(), "ada-i1")
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", bin, "../../cmd/ada")
	build.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	if bOut, bErr := build.CombinedOutput(); bErr != nil {
		t.Fatalf("go build: %v\n%s", bErr, bOut)
	}
	runBin := func(args ...string) (string, error) {
		c := exec.CommandContext(ctx, bin, args...)
		c.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
		var so bytes.Buffer
		c.Stdout = &so
		err := c.Run()
		return so.String(), err
	}
	if so, err := runBin("-state-dir="+stateDir, "self", "--enable-self-dev"); err == nil || so != "" {
		t.Fatalf("subprocess dark --enable-self-dev succeeded: so=%q", so)
	}
	if so, err := runBin("-state-dir="+stateDir, "-enable-self", "-enable-self-dev", "self", "development", "--json"); err != nil || !strings.Contains(so, "n-cli-1") {
		t.Fatalf("subprocess pre-self dev flag: err=%v so=%q", err, so)
	}
	if so, err := runBin("-state-dir="+stateDir, "-mode=self", "-enable-self", "-enable-self-dev", "development", "--json"); err != nil || !strings.Contains(so, "n-cli-1") {
		t.Fatalf("subprocess -mode=self dev flag: err=%v so=%q", err, so)
	}
	if so, err := runBin("-state-dir="+stateDir, "self", "--enable-self", "--enable-self-dev", "development", "--json"); err != nil || !strings.Contains(so, "n-cli-1") {
		t.Fatalf("subprocess post-self dev flag: err=%v so=%q", err, so)
	}
	t.Logf("caseID=I1_CLI_guard backend=disk outcome=pass detail=flags_pre_post_mode=true,dark_rejected=true,symlinks_rejected=true,mid_read_drift=pin_changed,lock_ex_blocked=true")
}
