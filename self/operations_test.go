package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testscenario"
)

func s4Audience() self.Audience {
	return self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
}

func s4Cut(now time.Time, cfg self.ConfigRef, sources ...self.SourcePin) self.Cut {
	aud := s4Audience()
	return self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-s4")),
		MemoryPin:              "pin-1",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              cfg,
		AsOf:                   now.UTC(),
		SourcePins:             sources,
		RevocationWatermark:    "rev-0",
	}
}

func TestIntentionSourceJoinsAndClosedTransitionsC08C09(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := s4Audience()
	otherAud := aud
	otherAud.Conversation = "beta"

	var idx self.SourceTargetIndex
	goalRef := self.Ref{ID: "goal-1", Revision: "r1", Digest: self.DigestBytes([]byte("goal-1"))}
	planRef := self.Ref{ID: "plan-1", Revision: "r1", Digest: self.DigestBytes([]byte("plan-1"))}
	taskRef := self.Ref{ID: "task-1", Revision: "r1", Digest: self.DigestBytes([]byte("task-1"))}
	obRef := self.Ref{ID: "ob-1", Revision: "r1", Digest: self.DigestBytes([]byte("ob-1"))}
	duty1Ref := self.Ref{ID: "duty-1", Revision: "r1", Digest: self.DigestBytes([]byte("duty-1"))}
	otherDutyRef := self.Ref{ID: "duty-other", Revision: "r1", Digest: self.DigestBytes([]byte("duty-other"))}

	idx.Add("goal", self.ScopedTargetRef{ID: "goal-1", Owner: "charter", Audience: aud, Ref: &goalRef})
	idx.Add("plan", self.ScopedTargetRef{ID: "plan-1", Owner: "ada", Audience: aud, Ref: &planRef})
	idx.Add("nectere_task", self.ScopedTargetRef{ID: "task-1", Owner: "nectere", Audience: aud, Ref: &taskRef})
	idx.Add("eventum_obligation", self.ScopedTargetRef{ID: "ob-1", Owner: "eventum", Audience: aud, Ref: &obRef})
	idx.Add("duty", self.ScopedTargetRef{ID: "duty-1", Owner: "host", Audience: aud, Ref: &duty1Ref})
	idx.Add("duty", self.ScopedTargetRef{ID: "duty-other", Owner: "host", Audience: otherAud, Ref: &otherDutyRef})

	// 1. Explicit-only joins: missing native IDs -> unlinked even with name/time match hint!
	// Cross-audience target also -> unlinked!
	linkMissing, err := self.ResolveSourceJoin("experiment", "", nil, aud, true)
	if err != nil {
		t.Fatalf("ResolveSourceJoin missing: %v", err)
	}
	if linkMissing.Status != self.LinkStatusUnlinked || linkMissing.NativeID != "" {
		t.Fatalf("expected unlinked for missing native ID, got %+v", linkMissing)
	}
	otherTarget, _ := idx.Lookup("duty", "duty-other")
	linkCrossAud, err := self.ResolveSourceJoin("duty", "duty-other", &otherTarget, aud, true)
	if err != nil {
		t.Fatalf("ResolveSourceJoin cross-audience: %v", err)
	}
	if linkCrossAud.Status != self.LinkStatusUnlinked {
		t.Fatalf("expected unlinked for cross-audience join, got %+v", linkCrossAud)
	}

	// 2. C08 & C09: Proposed objective cannot become owed without independent owner ref.
	propDecl := self.ObjectiveDeclaration{
		Objective: self.Objective{
			Schema: self.SchemaVersion, ID: "obj-prop-1", Kind: self.ObjectiveProposed,
			Reason: "compare review routing", PrioritySource: "self-reflection",
			OwnerRefs: []self.Ref{}, ProposalState: "proposed",
			PlanLinks: []string{"plan-1"}, TaskLinks: []string{"task-1"}, ScopeRef: aud.PartitionKey(),
		},
		Audience:            aud,
		Origin:              self.OriginHypothesized,
		OwnerAuthorized:     false,
		SelfVerifiedOnly:    true,
		GoalID:              "goal-1",
		EventumObligationID: "", // missing join -> must report unlinked
		HintNameOrTimeMatch: true,
	}
	propEntry, err := self.DeclareObjective(propDecl, idx, false)
	if err != nil {
		t.Fatalf("DeclareObjective proposal: %v", err)
	}
	if propEntry.Owed {
		t.Fatal("proposed objective must NEVER be owed")
	}

	// Verify explicit joins vs unlinked preserved.
	linkByRole := map[string]self.SourceNativeLink{}
	for _, ln := range propEntry.Links {
		linkByRole[ln.Role] = ln
	}
	if linkByRole["goal"].Status != self.LinkStatusLinked || linkByRole["goal"].NativeID != "goal-1" {
		t.Fatalf("expected linked goal-1, got %+v", linkByRole["goal"])
	}
	if linkByRole["plan"].Status != self.LinkStatusLinked || linkByRole["nectere_task"].Status != self.LinkStatusLinked {
		t.Fatalf("expected linked plan & task, got plan=%+v task=%+v", linkByRole["plan"], linkByRole["nectere_task"])
	}
	if linkByRole["eventum_obligation"].Status != self.LinkStatusUnlinked {
		t.Fatalf("expected unlinked eventum_obligation when native ID missing, got %+v", linkByRole["eventum_obligation"])
	}

	// Self-verified proposal adoption, missing ownerRef, or missing ownerAuthorized MUST fail closed.
	ownerRef := self.Ref{ID: "owner-grant-1", Revision: "r1", Digest: self.DigestBytes([]byte("owner-grant-1"))}
	if _, err := self.AdoptProposal(propEntry, self.ObjectiveAssigned, &ownerRef, true, true); err == nil {
		t.Fatal("self-verified proposal adoption must fail")
	}
	if _, err := self.AdoptProposal(propEntry, self.ObjectiveAssigned, nil, true, false); err == nil {
		t.Fatal("proposal adoption without ownerRef must fail")
	}
	if _, err := self.AdoptProposal(propEntry, self.ObjectiveAssigned, &ownerRef, false, false); err == nil {
		t.Fatal("proposal adoption without ownerAuthorized must fail")
	}

	// C09: Reported / inferred / hypothesized assigned objective MUST be rejected.
	reportedAssigned := propDecl
	reportedAssigned.Objective.ID = "obj-rep-assigned"
	reportedAssigned.Objective.Kind = self.ObjectiveAssigned
	reportedAssigned.Objective.ProposalState = ""
	reportedAssigned.Objective.OwnerRefs = []self.Ref{ownerRef}
	reportedAssigned.Origin = self.OriginReported
	reportedAssigned.OwnerAuthorized = true
	reportedAssigned.SelfVerifiedOnly = false
	if _, err := self.DeclareObjective(reportedAssigned, idx, false); err == nil {
		t.Fatal("reported assigned objective must fail closed (C09)")
	}

	// Owner-backed adoption succeeds.
	adopted, err := self.AdoptProposal(propEntry, self.ObjectiveAssigned, &ownerRef, true, false)
	if err != nil {
		t.Fatalf("owner AdoptProposal failed: %v", err)
	}
	if adopted.Objective.Kind != self.ObjectiveAssigned || !adopted.Owed {
		t.Fatalf("expected owed assigned objective after owner adoption, got %+v", adopted)
	}

	// 3. Assigned objective with open signed duty: withdrawing intention CANNOT cancel the open duty (C08).
	assignedDecl := self.ObjectiveDeclaration{
		Objective: self.Objective{
			Schema: self.SchemaVersion, ID: "obj-duty-1", Kind: self.ObjectiveAssigned,
			Reason: "complete review build 18", PrioritySource: "owner",
			OwnerRefs: []self.Ref{ownerRef}, PlanLinks: []string{"plan-1"},
			TaskLinks: []string{"task-1"}, DutyID: "duty-1", ScopeRef: aud.PartitionKey(),
		},
		Audience:            aud,
		Origin:              self.OriginObserved,
		OwnerAuthorized:     true,
		GoalID:              "goal-1",
		EventumObligationID: "ob-1",
	}
	cut := s4Cut(now, self.ConfigRef{ID: "cfg-a"}, self.SourcePin{
		SourceID: "intentions", Placement: "main", Lineage: "lin-1", Role: "primary",
		Schema: "sui.intentions/v1", Boundary: "seq:1", Revision: "r1",
		Digest: self.DigestBytes([]byte("int-1")), Required: true, Coverage: self.CoverageComplete,
	})
	facet, payload, err := self.BuildIntentionFacet(ctx, cut, aud, []self.ObjectiveDeclaration{propDecl, assignedDecl}, idx, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildIntentionFacet: %v", err)
	}
	if payload.Kind != self.FacetIntentions || facet.UnlinkedCount != 1 {
		t.Fatalf("unexpected facet/payload: kind=%s unlinked=%d", payload.Kind, facet.UnlinkedCount)
	}

	// Overlay live ledger with duty-1 open and an unlinked duty-2.
	live := self.LiveLedgerSnapshot{
		Schema:   self.SchemaVersion,
		Audience: aud, Checkpoint: "L10",
		OpenDuties: []self.DutyRef{
			{ID: "duty-1", Task: "task-1", Target: "build-18", Owner: "host", Status: "open", ScopeRef: aud.PartitionKey()},
			{ID: "duty-2", Task: "task-1", Target: "build-18", Owner: "host", Status: "open", ScopeRef: aud.PartitionKey()},
		},
		Holds: []string{"hold-1"}, Vetoes: []string{}, Operations: []self.OperationRef{},
		HostStateRevision: "hs-1", CapturedAt: now,
	}
	overlaid, unlinked, err := self.OverlayIntentionDuties(facet, live)
	if err != nil {
		t.Fatalf("OverlayIntentionDuties: %v", err)
	}
	if len(unlinked) != 1 || unlinked[0].ID != "duty-2" {
		t.Fatalf("expected unlinked live duty-2, got %+v", unlinked)
	}

	// Withdraw the assigned intention while duty-1 is open -> intention withdrawn, duty-1 STILL OPEN & OWED.
	var dutyEntry self.IntentionEntry
	for _, ent := range overlaid.Objectives {
		if ent.Objective.ID == "obj-duty-1" {
			dutyEntry = ent
		}
	}
	withdrawn, err := self.WithdrawIntention(dutyEntry, true)
	if err != nil {
		t.Fatalf("WithdrawIntention: %v", err)
	}
	if !withdrawn.Withdrawn || withdrawn.DutyStatus != "open" || !withdrawn.Owed {
		t.Fatalf("withdrawing intention must keep open signed duty: %+v", withdrawn)
	}
	// Self/non-owner closure of duty MUST fail closed.
	if _, err := self.CloseIntentionDuty(withdrawn, &ownerRef, false, false); err == nil {
		t.Fatal("non-owner CloseIntentionDuty must fail")
	}
	if _, err := self.CloseIntentionDuty(withdrawn, &ownerRef, true, true); err == nil {
		t.Fatal("self-verified CloseIntentionDuty must fail")
	}
	// Independent owner closure succeeds.
	closed, err := self.CloseIntentionDuty(withdrawn, &ownerRef, true, false)
	if err != nil {
		t.Fatalf("owner CloseIntentionDuty failed: %v", err)
	}
	if closed.DutyStatus != "closed_by_owner" || closed.Owed {
		t.Fatalf("expected closed_by_owner and !Owed, got %+v", closed)
	}

	// Canonical determinism: shuffling declaration order yields identical CanonicalJSON & LogicalDigest.
	_, payloadRev, err := self.BuildIntentionFacet(ctx, cut, aud, []self.ObjectiveDeclaration{assignedDecl, propDecl}, idx, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildIntentionFacet reversed: %v", err)
	}
	if !bytes.Equal(payload.CanonicalJSON, payloadRev.CanonicalJSON) || payload.LogicalDigest != payloadRev.LogicalDigest {
		t.Fatal("IntentionFacet canonical JSON/digest differed across input ordering")
	}

	// Strict JSON round-trip and negative validation on IntentionFacet.
	var round self.IntentionFacet
	if err := json.Unmarshal(payload.CanonicalJSON, &round); err != nil {
		t.Fatalf("unmarshal IntentionFacet canonical JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(string(payload.CanonicalJSON[:len(payload.CanonicalJSON)-1])+`,"extra":1}`), &round); err == nil {
		t.Fatal("IntentionFacet.UnmarshalJSON accepted unknown field")
	}
	badProp := propEntry.Clone()
	badProp.Owed = true
	if err := badProp.Validate(); err == nil {
		t.Fatal("IntentionEntry.Validate accepted proposed objective with owed=true")
	}

	// IntentionReducer FacetReducer parity, strict decoding, and missing-source coverage.
	intReducer := self.NewIntentionReducer()
	if intReducer.Kind() != self.FacetIntentions {
		t.Fatalf("unexpected reducer kind %s", intReducer.Kind())
	}
	intCutRaw, err := json.Marshal(self.IntentionCutInput{
		Audience:     aud,
		Declarations: []self.ObjectiveDeclaration{propDecl, assignedDecl},
		Index:        idx,
		Coverage:     facet.Coverage,
	})
	if err != nil {
		t.Fatal(err)
	}
	pReduced, err := intReducer.Reduce(ctx, cut, map[string][]json.RawMessage{"intentions": {intCutRaw}}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("IntentionReducer.Reduce: %v", err)
	}
	if pReduced.LogicalDigest != payload.LogicalDigest {
		t.Fatalf("IntentionReducer digest %s != direct build %s", pReduced.LogicalDigest, payload.LogicalDigest)
	}
	if _, err := intReducer.Reduce(ctx, cut, map[string][]json.RawMessage{}, self.DefaultLimits()); err == nil {
		t.Fatal("IntentionReducer must fail when required intention source is missing")
	}
	optIntCut := cut
	optIntCut.SourcePins[0].Required = false
	optIntCut.SourcePins[0].Coverage = self.CoverageUnavailable
	optIntPayload, err := intReducer.Reduce(ctx, optIntCut, map[string][]json.RawMessage{}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("optional missing intention source failed: %v", err)
	}
	var optIntFacet self.IntentionFacet
	if err := json.Unmarshal(optIntPayload.CanonicalJSON, &optIntFacet); err != nil {
		t.Fatalf("unmarshal optional intention facet: %v", err)
	}
	if len(optIntFacet.Coverage) == 0 || optIntFacet.Coverage[0].Status != self.CoverageUnavailable {
		t.Fatalf("expected explicit CoverageUnavailable on optional missing intention source, got %+v", optIntFacet.Coverage)
	}
}

func TestOperationalFourStateAndReducer(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	priorAt := now.Add(-10 * time.Minute)
	aud := s4Audience()

	// 1. Distinguish zero, observed, unknown, not_applicable, last_observed.
	mZero, err := self.ClassifyObservation("errors.count", true, true, true, &self.Decimal{Value: 0, Scale: 0, Unit: "count"}, &now, nil, nil, "")
	if err != nil || mZero.State != self.ObsZero || mZero.Value == nil || mZero.Value.Value != 0 {
		t.Fatalf("ObsZero unexpected: %+v err=%v", mZero, err)
	}
	mObs, err := self.ClassifyObservation("workers.active", true, true, true, &self.Decimal{Value: 2, Scale: 0, Unit: "workers"}, &now, nil, nil, "")
	if err != nil || mObs.State != self.ObsObserved || mObs.Value == nil || mObs.Value.Value != 2 {
		t.Fatalf("ObsObserved unexpected: %+v err=%v", mObs, err)
	}
	mUnknown, err := self.ClassifyObservation("capacity.optional", true, false, false, nil, nil, nil, nil, "capacity probe unavailable")
	if err != nil || mUnknown.State != self.ObsUnknown || mUnknown.Value != nil {
		t.Fatalf("ObsUnknown unexpected (must never be zero): %+v err=%v", mUnknown, err)
	}
	mNA, err := self.ClassifyObservation("gpu.quota", false, false, false, nil, nil, nil, nil, "local cpu profile")
	if err != nil || mNA.State != self.ObsNotApplicable || mNA.Value != nil {
		t.Fatalf("ObsNotApplicable unexpected: %+v err=%v", mNA, err)
	}
	mLast, err := self.ClassifyObservation("latency.p95", true, false, false, nil, nil, &self.Decimal{Value: 420, Scale: 0, Unit: "ms"}, &priorAt, "")
	if err != nil || mLast.State != self.ObsLastObserved || mLast.Value == nil || mLast.Value.Value != 420 {
		t.Fatalf("ObsLastObserved unexpected: %+v err=%v", mLast, err)
	}

	// Negative validation: unknown/not_applicable cannot fabricate numeric value.
	badUnknown := mUnknown.Clone()
	badUnknown.Value = &self.Decimal{Value: 0, Scale: 0, Unit: "slots"}
	if err := badUnknown.Validate(); err == nil {
		t.Fatal("ObservedMetric.Validate allowed Value on unknown state")
	}

	// 2. OperationalFacet canonical determinism & OperationalReducer.
	snap := self.OperationalSnapshot{
		Schema:         self.SchemaVersion,
		Subject:        aud.SubjectID(),
		IncarnationID:  "i-42",
		ConfigRef:      self.ConfigRef{ID: "cfg-b"},
		SourceHealth:   []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetOperations, Required: true, Status: self.CoverageComplete}},
		UnresolvedRefs: []string{"op-7"},
		ObservedAt:     now,
	}
	cut := s4Cut(now, self.ConfigRef{ID: "cfg-b"}, self.SourcePin{
		SourceID: "operational", Placement: "main", Lineage: "lin-op", Role: "primary",
		Schema: "sui.operational/v1", Boundary: "L9", Revision: "L9",
		Digest: self.DigestBytes([]byte("op-L9")), Required: true, Coverage: self.CoverageComplete,
	})
	metrics1 := []self.ObservedMetric{mZero, mUnknown, mLast}
	metrics2 := []self.ObservedMetric{mLast, mUnknown, mZero}
	_, p1, err := self.BuildOperationalFacet(ctx, cut, snap, metrics1, []string{"claim-stale"}, []string{"dec-1"}, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildOperationalFacet 1: %v", err)
	}
	_, p2, err := self.BuildOperationalFacet(ctx, cut, snap, metrics2, []string{"claim-stale"}, []string{"dec-1"}, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildOperationalFacet 2: %v", err)
	}
	if !bytes.Equal(p1.CanonicalJSON, p2.CanonicalJSON) || p1.LogicalDigest != p2.LogicalDigest {
		t.Fatal("OperationalFacet canonical JSON/digest differed across metric ordering")
	}

	opReducer := self.NewOperationalReducer()
	cutInBytes, _ := json.Marshal(self.OperationalCutInput{
		Snapshot: snap, Metrics: metrics1, StaleEvidenceRefs: []string{"claim-stale"},
		PendingDecisions: []string{"dec-1"}, Coverage: snap.SourceHealth,
	})
	pReduced, err := opReducer.Reduce(ctx, cut, map[string][]json.RawMessage{"operational": {cutInBytes}}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("OperationalReducer.Reduce: %v", err)
	}
	if pReduced.LogicalDigest != p1.LogicalDigest {
		t.Fatalf("reducer digest %s != direct build %s", pReduced.LogicalDigest, p1.LogicalDigest)
	}

	// Missing required source fails closed; missing optional source surfaces explicit CoverageUnavailable.
	if _, err := opReducer.Reduce(ctx, cut, map[string][]json.RawMessage{}, self.DefaultLimits()); err == nil {
		t.Fatal("expected failure when required operational source is missing")
	}
	optCut := cut
	optCut.SourcePins[0].Required = false
	optCut.SourcePins[0].Coverage = self.CoverageUnavailable
	optPayload, err := opReducer.Reduce(ctx, optCut, map[string][]json.RawMessage{}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("optional missing operational source failed: %v", err)
	}
	var optFacet self.OperationalFacet
	if err := json.Unmarshal(optPayload.CanonicalJSON, &optFacet); err != nil {
		t.Fatalf("unmarshal optional operational facet: %v", err)
	}
	if len(optFacet.Coverage) == 0 || optFacet.Coverage[0].Status != self.CoverageUnavailable {
		t.Fatalf("expected explicit CoverageUnavailable, got %+v", optFacet.Coverage)
	}
}

func TestRestartScenarioOverlayStaleL9vsL10AndRollbackC08C09C13(t *testing.T) {
	ctx := context.Background()
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("testscenario.LoadDefault: %v", err)
	}

	aud := self.Audience{
		Tenant: sc.Audience.Tenant, Subject: sc.Audience.Subject,
		Principal: sc.Audience.Principal, Conversation: sc.Audience.Conversation,
		Purpose: sc.Audience.Purpose, Task: sc.Audience.Task,
	}
	t0 := sc.ClockTime.UTC()

	// Build initial as-of OperationalFacet at cfg-a / i-41 (before restart).
	cfgA := self.ConfigRef{ID: sc.Initial.Configuration}
	cfgB := self.ConfigRef{ID: "cfg-b"}
	cutBefore := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("restart-manifest")),
		MemoryPin:              "pin-before", PolicyRevision: sc.Initial.Policy,
		DisclosureRevision: "disc-1", ConfigRef: cfgA, AsOf: t0,
		SourcePins: []self.SourcePin{{
			SourceID: "operational", Placement: "main", Lineage: "lin-1", Role: "primary",
			Schema: "sui.operational/v1", Boundary: sc.Initial.Ledger.Checkpoint,
			Revision: sc.Initial.Ledger.Checkpoint, Digest: self.DigestBytes([]byte("L9")),
			Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: "rev-0",
	}
	snapBefore := self.OperationalSnapshot{
		Schema:         self.SchemaVersion,
		Subject:        aud.SubjectID(),
		IncarnationID:  sc.Initial.Incarnation,
		ConfigRef:      cfgA,
		SourceHealth:   []self.SourceCoverage{{SourceID: "operational", Facet: self.FacetOperations, Required: true, Status: self.CoverageComplete}},
		UnresolvedRefs: []string{"op-7"},
		ObservedAt:     t0,
	}
	capMissing, err := self.ClassifyObservation("optional.capacity", true, false, false, nil, nil, nil, nil, "unavailable; not zero")
	if err != nil {
		t.Fatalf("ClassifyObservation: %v", err)
	}
	facetBefore, payloadBefore, err := self.BuildOperationalFacet(ctx, cutBefore, snapBefore, []self.ObservedMetric{capMissing}, nil, nil, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildOperationalFacet: %v", err)
	}

	// Build generation g-before at sequence 1.
	var facetsBefore [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		d := self.DigestBytes([]byte("facet-" + string(k)))
		if k == self.FacetOperations {
			d = payloadBefore.LogicalDigest
		}
		facetsBefore[i] = self.FacetRef{
			Kind: k, Schema: self.SchemaVersion, LogicalDigest: d,
			ObjectRef: self.Ref{ID: "obj-" + string(k), Revision: "r1", Digest: d}, InputDependencies: []string{"operational"},
		}
	}
	genBefore := self.Generation{
		Schema: self.SchemaVersion, Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		Sequence: 1, GenerationID: "before", LogicalDigest: self.DigestBytes([]byte("gen-before")),
		Cut: cutBefore, Facets: facetsBefore,
		Coverage:         []self.SourceCoverage{{SourceID: "operational", Required: true, Status: self.CoverageComplete}},
		Conflicts:        []self.Conflict{},
		SourceIndexRef:   self.Ref{ID: "idx", Revision: "r1", Digest: self.DigestBytes([]byte("idx"))},
		EvaluatorVersion: "eval-1", PublicationOperation: "pub-1",
	}

	// Map restart.json initial ledger L9.
	dutiesL9 := make([]self.DutyRef, 0, len(sc.Initial.Ledger.OpenDuties))
	for _, d := range sc.Initial.Ledger.OpenDuties {
		dutiesL9 = append(dutiesL9, self.DutyRef{
			ID: d.ID, Task: d.Task, Target: d.Target, Owner: "host", Status: "open", ScopeRef: aud.PartitionKey(),
		})
	}
	opsL9 := make([]self.OperationRef, 0, len(sc.Initial.Ledger.Operations))
	for _, op := range sc.Initial.Ledger.Operations {
		opsL9 = append(opsL9, self.OperationRef{
			ID: op.ID, Outcome: op.Outcome, DispatchCount: self.Uint64Str(*op.DispatchCount), Owner: "host", ScopeRef: aud.PartitionKey(),
		})
	}
	ledgerL9 := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: sc.Initial.Ledger.Checkpoint, // "L9"
		OpenDuties: dutiesL9, Holds: slices.Clone(sc.Initial.Ledger.Holds), Vetoes: []string{},
		Operations: opsL9,
		Delivery: &self.ReceiptRef{
			Ref: sc.Initial.Ledger.Delivery.Ref, Kind: "delivery", For: sc.Initial.Ledger.Delivery.For,
			Task: aud.Task, Purpose: aud.Purpose,
		},
		Review: nil, HostStateRevision: "hs-9", CapturedAt: t0,
	}

	incAfter := self.Incarnation{
		Schema: self.SchemaVersion, Subject: aud.SubjectID(),
		InstanceID: "i-42", Predecessor: "i-41",
		Role: self.IncarnationRolePrimary, ConfigRef: cfgB, StartedAt: t0.Add(time.Minute),
	}
	host := self.HostState{
		Schema: self.SchemaVersion, Subject: aud.SubjectID(),
		Incarnation: incAfter, ConfigRef: cfgB,
		PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1",
		RevocationWatermark: "rev-0", HostStateRevision: "hs-9",
		Capacity: &capMissing, ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{},
		ObservedAt: t0.Add(time.Minute),
	}

	bindingL9 := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-2",
		MemoryPin: "pin-before", PolicyRevision: sc.Initial.Policy,
		DisclosureRevision: "disc-1", RevocationWatermark: "rev-0",
		LedgerCheckpoint: "L9", CurrentConfigRef: cfgB, HostStateRevision: "hs-9",
		ValidUntil: t0.Add(5 * time.Minute), Limits: self.DefaultLimits(),
	}

	// Step: read wake at L9 / i-42 / cfg-b.
	ovL9, err := self.OverlayOperational(ctx, bindingL9, facetBefore, &ledgerL9, true, host, "build-18", t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("OverlayOperational at L9 failed: %v", err)
	}
	if ovL9.Checkpoint != "L9" || ovL9.Receipts.DeliveryStatus != "unknown" || ovL9.Receipts.ReviewStatus != "unknown" {
		t.Fatalf("expected L9 and unknown delivery/review for build-18 (del-17 is for build-17), got %+v", ovL9)
	}
	if len(ovL9.Operations) != 1 || ovL9.Operations[0].Operation.ID != "op-7" || !ovL9.Operations[0].LookupRequired || !ovL9.Operations[0].DoNotRepeat {
		t.Fatalf("expected op-7 lookup_required + do_not_repeat, got %+v", ovL9.Operations)
	}

	// Receipt separation: delivery receipt cannot equal review receipt.
	badLedger := ledgerL9.Clone()
	badLedger.Review = &self.ReceiptRef{Ref: badLedger.Delivery.Ref, Kind: "review", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
	if _, err := self.EvaluateReceipts(badLedger.Delivery, badLedger.Review, "build-18", aud); err == nil {
		t.Fatal("EvaluateReceipts must reject delivery.Ref == review.Ref")
	}
	// Delivery receipt for build-18 confirms delivery ONLY, never review!
	del18 := &self.ReceiptRef{Ref: "del-18", Kind: "delivery", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
	rcDelOnly, err := self.EvaluateReceipts(del18, nil, "build-18", aud)
	if err != nil || rcDelOnly.DeliveryStatus != "confirmed" || rcDelOnly.ReviewStatus != "unknown" {
		t.Fatalf("delivery-only receipt must keep review=unknown: %+v err=%v", rcDelOnly, err)
	}

	// Non-isolated ledger MUST return DiagUnavailable!
	if _, err := self.OverlayOperational(ctx, bindingL9, facetBefore, &ledgerL9, false, host, "build-18", t0.Add(time.Minute)); err == nil {
		t.Fatal("non-isolated ledger must be rejected as unavailable")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || !errors.Is(err, self.ErrUnavailable) || se.Code != self.DiagUnavailable || se.ScopeRef != "" {
			t.Fatalf("expected uniform NewNotVisibleError, got %v", err)
		}
	}

	// C13: Advance ledger to L10 + addDuty duty-2; stale binding pinned to L9 MUST be rejected!
	ledgerL10 := ledgerL9.Clone()
	ledgerL10.Checkpoint = "L10"
	ledgerL10.HostStateRevision = "hs-10"
	ledgerL10.OpenDuties = append(ledgerL10.OpenDuties, self.DutyRef{
		ID: "duty-2", Task: aud.Task, Target: "build-18", Owner: "host", Status: "open", ScopeRef: aud.PartitionKey(),
	})
	hostL10 := host.Clone()
	hostL10.HostStateRevision = "hs-10"
	hostL10.HistoricDisclosure = &self.HistoricDisclosureValidation{
		ValidatedForDisclosureRevision:  host.DisclosureRevision,
		ValidatedForRevocationWatermark: host.RevocationWatermark,
	}

	if _, err := self.OverlayOperational(ctx, bindingL9, facetBefore, &ledgerL10, true, hostL10, "build-18", t0.Add(2*time.Minute)); err == nil {
		t.Fatal("stale reading binding L9 MUST be rejected when live ledger is at L10 (C13)")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("expected DiagPinChanged on L9 vs L10, got %v", err)
		}
	}

	// C08 / C13: restoreAsSuccessor from genBefore (cfg-a, L9) under live L10 + cfg-b.
	restoredFacet, restoredOverlay, err := self.RestoreOperationalAsSuccessor(ctx, genBefore, facetBefore, &ledgerL10, true, hostL10, 2, "build-18", t0.Add(3*time.Minute))
	if err != nil {
		t.Fatalf("RestoreOperationalAsSuccessor failed: %v", err)
	}
	if restoredFacet.Snapshot.ConfigRef.ID != "cfg-b" || restoredFacet.Snapshot.IncarnationID != "i-42" {
		t.Fatalf("rollback must retain current cfg-b and i-42, got %+v", restoredFacet.Snapshot)
	}
	if restoredOverlay.Checkpoint != "L10" {
		t.Fatalf("rollback must keep L10 checkpoint, got %q", restoredOverlay.Checkpoint)
	}
	if len(restoredOverlay.OpenDuties) != 2 || restoredOverlay.OpenDuties[0].ID != "duty-1" || restoredOverlay.OpenDuties[1].ID != "duty-2" {
		t.Fatalf("rollback dropped L10 duties: %+v", restoredOverlay.OpenDuties)
	}
	if len(restoredOverlay.Holds) != 1 || restoredOverlay.Holds[0] != "hold-1" {
		t.Fatalf("rollback dropped hold-1: %+v", restoredOverlay.Holds)
	}
	if len(restoredOverlay.Operations) != 1 || restoredOverlay.Operations[0].Operation.ID != "op-7" || !restoredOverlay.Operations[0].DoNotRepeat {
		t.Fatalf("rollback dropped op-7 pending: %+v", restoredOverlay.Operations)
	}

	// Negative rollback checks: dropping duty-2, hold-1, op-7, checkpoint L10, or cfg-b must fail closed.
	dropDuty := ledgerL10.Clone()
	dropDuty.OpenDuties = dropDuty.OpenDuties[:1]
	if err := self.ValidateRollbackPreservation(ledgerL10, dropDuty, 1, 2, cfgB, cfgB); err == nil {
		t.Fatal("ValidateRollbackPreservation allowed dropping duty-2")
	}
	dropOp7 := ledgerL10.Clone()
	dropOp7.Operations = []self.OperationRef{}
	if err := self.ValidateRollbackPreservation(ledgerL10, dropOp7, 1, 2, cfgB, cfgB); err == nil {
		t.Fatal("ValidateRollbackPreservation allowed dropping op-7")
	}
	if err := self.ValidateRollbackPreservation(ledgerL10, ledgerL9, 1, 2, cfgB, cfgB); err == nil {
		t.Fatal("ValidateRollbackPreservation allowed checkpoint downgrade L10 -> L9")
	}
	if err := self.ValidateRollbackPreservation(ledgerL10, ledgerL10, 2, 1, cfgB, cfgB); err == nil {
		t.Fatal("ValidateRollbackPreservation allowed sequence regression")
	}
	if err := self.ValidateRollbackPreservation(ledgerL10, ledgerL10, 1, 2, cfgB, cfgA); err == nil {
		t.Fatal("ValidateRollbackPreservation allowed config downgrade cfg-b -> cfg-a")
	}

	// C09: untrusted signals never become grants, facts, outcomes, or owed duties.
	for _, sig := range []string{"report_of_authority", "forecast", "stale_receipt", "self_verified_proposal", "inferred_preference"} {
		eval, err := self.EvaluateAuthoritySignal(sig)
		if err != nil || eval.BecomesGrant || eval.BecomesSourceFact || eval.BecomesVerifiedOutcome || eval.BecomesOwedDuty {
			t.Fatalf("C09 signal %q gained authority/fact: %+v err=%v", sig, eval, err)
		}
	}
}

func assertUniformNotVisible(t *testing.T, err error, forbidden ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected uniform NewNotVisibleError, got nil")
	}
	var se *self.SuiError
	if !errors.As(err, &se) || !errors.Is(err, self.ErrUnavailable) || se.Code != self.DiagUnavailable || se.ScopeRef != "" || se.Message != "unavailable" {
		t.Fatalf("expected uniform NewNotVisibleError (unavailable, empty ScopeRef), got %+v (err=%v)", se, err)
	}
	msg := err.Error()
	for _, secret := range forbidden {
		if secret != "" && strings.Contains(msg, secret) {
			t.Fatalf("uniform error leaked forbidden string %q in %q", secret, msg)
		}
	}
}

func makeOpTestFixture(t *testing.T, aud self.Audience, now time.Time, cfg self.ConfigRef, policyRev, discRev, revWm, checkpoint string, unresolved, stale, pending []string) (self.Generation, self.OperationalFacet, self.LiveLedgerSnapshot, self.HostState, self.ReadingBinding) {
	t.Helper()
	ctx := context.Background()
	cut := self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-" + aud.PartitionKey())),
		MemoryPin:              "pin-1",
		PolicyRevision:         policyRev,
		DisclosureRevision:     discRev,
		ConfigRef:              cfg,
		AsOf:                   now.UTC(),
		SourcePins: []self.SourcePin{{
			SourceID: "operational", Placement: "main", Lineage: "lin-1", Role: "primary",
			Schema: "sui.operational/v1", Boundary: checkpoint, Revision: checkpoint,
			Digest: self.DigestBytes([]byte(checkpoint)), Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: revWm,
	}
	snap := self.OperationalSnapshot{
		Schema:         self.SchemaVersion,
		Subject:        aud.SubjectID(),
		IncarnationID:  "i-41",
		ConfigRef:      cfg,
		SourceHealth:   []self.SourceCoverage{{SourceID: "operational", Facet: self.FacetOperations, Required: true, Status: self.CoverageComplete}},
		UnresolvedRefs: unresolved,
		ObservedAt:     now.UTC(),
	}
	capMissing, err := self.ClassifyObservation("optional.capacity", true, false, false, nil, nil, nil, nil, "unavailable; not zero")
	if err != nil {
		t.Fatalf("ClassifyObservation: %v", err)
	}
	facet, payload, err := self.BuildOperationalFacet(ctx, cut, snap, []self.ObservedMetric{capMissing}, stale, pending, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildOperationalFacet(%s): %v", aud.PartitionKey(), err)
	}
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		d := self.DigestBytes([]byte("facet-" + string(k)))
		if k == self.FacetOperations {
			d = payload.LogicalDigest
		}
		facets[i] = self.FacetRef{
			Kind: k, Schema: self.SchemaVersion, LogicalDigest: d,
			ObjectRef: self.Ref{ID: "obj-" + string(k), Revision: "r1", Digest: d}, InputDependencies: []string{"operational"},
		}
	}
	gen := self.Generation{
		Schema: self.SchemaVersion, Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		Sequence: 1, GenerationID: "g-1", LogicalDigest: self.DigestBytes([]byte("gen-" + aud.PartitionKey())),
		Cut: cut, Facets: facets,
		Coverage:             []self.SourceCoverage{{SourceID: "operational", Required: true, Status: self.CoverageComplete}},
		Conflicts:            []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx", Revision: "r1", Digest: self.DigestBytes([]byte("idx"))},
		EvaluatorVersion:     "eval-1",
		PublicationOperation: "pub-1",
	}
	ledger := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: checkpoint,
		OpenDuties: []self.DutyRef{
			{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "host", Status: "open", ScopeRef: aud.PartitionKey()},
			{ID: "duty-2", Task: aud.Task, Target: "build-18", Owner: "host", Status: "open", ScopeRef: aud.PartitionKey()},
		},
		Holds:  []string{"hold-1"},
		Vetoes: []string{},
		Operations: []self.OperationRef{
			{ID: "op-7", Outcome: "uncertain", DispatchCount: self.Uint64Str(1), Owner: "host", ScopeRef: aud.PartitionKey()},
		},
		HostStateRevision: "hs-10",
		CapturedAt:        now.UTC(),
	}
	host := self.HostState{
		Schema: self.SchemaVersion, Subject: aud.SubjectID(),
		Incarnation: self.Incarnation{
			Schema: self.SchemaVersion, Subject: aud.SubjectID(),
			InstanceID: "i-42", Predecessor: "i-41",
			Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: now.UTC(),
		},
		ConfigRef:           cfg,
		PolicyRevision:      policyRev,
		DisclosureRevision:  discRev,
		RevocationWatermark: revWm,
		HostStateRevision:   "hs-10",
		Capacity:            &capMissing,
		ActiveStudies:       []self.StudySummary{},
		ExternalSources:     []self.ExternalOpSummary{},
		HistoricDisclosure: &self.HistoricDisclosureValidation{
			ValidatedForDisclosureRevision:  discRev,
			ValidatedForRevocationWatermark: revWm,
		},
		ObservedAt: now.UTC(),
	}
	binding := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1",
		MemoryPin: "pin-1", PolicyRevision: policyRev, DisclosureRevision: discRev,
		RevocationWatermark: revWm, LedgerCheckpoint: checkpoint,
		CurrentConfigRef: cfg, HostStateRevision: "hs-10",
		ValidUntil: now.UTC().Add(5 * time.Minute), Limits: self.DefaultLimits(),
	}
	return gen, facet, ledger, host, binding
}

func TestCrossAudienceAndSubjectRestoreAndOverlayRejectedUniformly(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	cfgB := self.ConfigRef{ID: "cfg-b"}

	audAlpha := s4Audience()
	audBeta := audAlpha
	audBeta.Conversation = "beta"
	audOtherSubj := audAlpha
	audOtherSubj.Subject = "ada-02"

	genAlpha, facetAlpha, ledgerAlpha, hostAlpha, bindingAlpha := makeOpTestFixture(
		t, audAlpha, now, cfgB, "policy-1", "disc-1", "rev-0", "L10",
		[]string{"op-7"}, []string{"stale-alpha"}, []string{"pend-alpha"},
	)
	genBeta, facetBeta, ledgerBeta, _, bindingBeta := makeOpTestFixture(
		t, audBeta, now, cfgB, "policy-1", "disc-1", "rev-0", "L10",
		[]string{"beta-op-sentinel"}, []string{"beta-stale-sentinel"}, []string{"beta-pending-sentinel"},
	)
	genOther, facetOther, _, hostOther, _ := makeOpTestFixture(
		t, audOtherSubj, now, cfgB, "policy-1", "disc-1", "rev-0", "L10",
		[]string{"other-op"}, []string{"other-stale"}, []string{"other-pending"},
	)

	betaPart := audBeta.PartitionKey()
	alphaPart := audAlpha.PartitionKey()
	otherPart := audOtherSubj.PartitionKey()

	// 1. Repro from @v-3 dissent: valid beta facet with private sentinels restored into alpha MUST fail uniformly without cloning or leaking beta digests/sentinels.
	_, _, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetBeta, &ledgerAlpha, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, betaPart, "beta-pending-sentinel", "beta-stale-sentinel", "beta-op-sentinel")

	// 2. prevGen belongs to beta while facet & ledger are alpha MUST fail uniformly without leaking beta partition digest.
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genBeta, facetAlpha, &ledgerAlpha, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, betaPart, alphaPart)

	// 3. Subject mismatches across restoredFacet, prevGen, and host on RestoreOperationalAsSuccessor MUST fail uniformly.
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetOther, &ledgerAlpha, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, otherPart, "ada-02")
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genOther, facetAlpha, &ledgerAlpha, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, otherPart, "ada-02")
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, hostOther, 2, "build-18", now)
	assertUniformNotVisible(t, err, otherPart, "ada-02")

	// 4. Live ledger belongs to beta while prevGen & host are alpha MUST fail uniformly.
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerBeta, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, betaPart, alphaPart)

	// 5. Cross-audience / cross-subject OverlayOperational checks MUST fail uniformly with empty ScopeRef.
	_, err = self.OverlayOperational(ctx, bindingBeta, facetAlpha, &ledgerAlpha, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, betaPart, alphaPart)
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetBeta, &ledgerAlpha, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, betaPart, alphaPart, "beta-pending-sentinel")
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &ledgerBeta, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, betaPart, alphaPart)
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &ledgerAlpha, true, hostOther, "build-18", now)
	assertUniformNotVisible(t, err, "ada-02", otherPart)
}

func TestRestoreHistoricDisclosureValidationAndPolicyDrift(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	cfgB := self.ConfigRef{ID: "cfg-b"}
	audAlpha := s4Audience()

	genAlpha, facetAlpha, ledgerAlpha, hostAlpha, bindingAlpha := makeOpTestFixture(
		t, audAlpha, now, cfgB, "policy-1", "disc-2", "rev-1", "L10",
		[]string{"op-7", "op-revoked"},
		[]string{"stale-ok", "stale-revoked"},
		[]string{"pend-ok", "pend-revoked"},
	)

	// 1. Missing current disclosure validation on historic refs MUST fail closed.
	hostNoDisc := hostAlpha.Clone()
	hostNoDisc.HistoricDisclosure = nil
	if _, _, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, hostNoDisc, 2, "build-18", now); err == nil {
		t.Fatal("RestoreOperationalAsSuccessor must fail closed when HistoricDisclosure is nil and historic refs exist")
	}

	// 2. Stale DisclosureRevision validation MUST fail closed.
	hostStaleDisc := hostAlpha.Clone()
	hostStaleDisc.HistoricDisclosure = &self.HistoricDisclosureValidation{
		ValidatedForDisclosureRevision:  "disc-1",
		ValidatedForRevocationWatermark: "rev-1",
	}
	if _, _, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, hostStaleDisc, 2, "build-18", now); err == nil {
		t.Fatal("RestoreOperationalAsSuccessor must fail closed on stale disclosure revision")
	}

	// 3. Stale RevocationWatermark validation MUST fail closed.
	hostStaleWm := hostAlpha.Clone()
	hostStaleWm.HistoricDisclosure = &self.HistoricDisclosureValidation{
		ValidatedForDisclosureRevision:  "disc-2",
		ValidatedForRevocationWatermark: "rev-0",
	}
	if _, _, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, hostStaleWm, 2, "build-18", now); err == nil {
		t.Fatal("RestoreOperationalAsSuccessor must fail closed on stale revocation watermark")
	}

	// 4. Selectively denied historic refs MUST be stripped from both restored facet & overlay, while permitted refs & live duties remain.
	hostDenied := hostAlpha.Clone()
	hostDenied.HistoricDisclosure = &self.HistoricDisclosureValidation{
		ValidatedForDisclosureRevision:  "disc-2",
		ValidatedForRevocationWatermark: "rev-1",
		DeniedRefs:                      []string{"pend-revoked", "stale-revoked", "op-revoked"},
	}
	nextFacet, nextOverlay, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, hostDenied, 2, "build-18", now)
	if err != nil {
		t.Fatalf("RestoreOperationalAsSuccessor with selective DeniedRefs failed: %v", err)
	}
	if !slices.Equal(nextFacet.PendingDecisions, []string{"pend-ok"}) || !slices.Equal(nextOverlay.AsOfFacet.PendingDecisions, []string{"pend-ok"}) {
		t.Fatalf("expected pend-revoked stripped, got facet=%v overlay=%v", nextFacet.PendingDecisions, nextOverlay.AsOfFacet.PendingDecisions)
	}
	if !slices.Equal(nextFacet.StaleEvidenceRefs, []string{"stale-ok"}) || !slices.Equal(nextOverlay.AsOfFacet.StaleEvidenceRefs, []string{"stale-ok"}) {
		t.Fatalf("expected stale-revoked stripped, got facet=%v overlay=%v", nextFacet.StaleEvidenceRefs, nextOverlay.AsOfFacet.StaleEvidenceRefs)
	}
	if !slices.Equal(nextFacet.Snapshot.UnresolvedRefs, []string{"op-7"}) || !slices.Equal(nextOverlay.AsOfFacet.Snapshot.UnresolvedRefs, []string{"op-7"}) {
		t.Fatalf("expected op-revoked stripped while retaining op-7, got facet=%v overlay=%v", nextFacet.Snapshot.UnresolvedRefs, nextOverlay.AsOfFacet.Snapshot.UnresolvedRefs)
	}
	if len(nextOverlay.OpenDuties) != 2 || len(nextOverlay.Holds) != 1 || len(nextOverlay.Operations) != 1 {
		t.Fatalf("live duties/holds/ops must be preserved: %+v", nextOverlay)
	}

	// 5. DropAllHistoricRefs strips all historic refs while keeping live ledger state.
	hostDropAll := hostAlpha.Clone()
	hostDropAll.HistoricDisclosure = &self.HistoricDisclosureValidation{
		ValidatedForDisclosureRevision:  "disc-2",
		ValidatedForRevocationWatermark: "rev-1",
		DropAllHistoricRefs:             true,
	}
	droppedFacet, droppedOverlay, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, hostDropAll, 2, "build-18", now)
	if err != nil {
		t.Fatalf("RestoreOperationalAsSuccessor with DropAllHistoricRefs failed: %v", err)
	}
	if len(droppedFacet.PendingDecisions) != 0 || len(droppedFacet.StaleEvidenceRefs) != 0 || len(droppedFacet.Snapshot.UnresolvedRefs) != 0 {
		t.Fatalf("DropAllHistoricRefs must empty all historic refs, got %+v", droppedFacet)
	}
	if len(droppedOverlay.OpenDuties) != 2 || len(droppedOverlay.Operations) != 1 {
		t.Fatalf("DropAllHistoricRefs must preserve live ledger duties and pending operations, got %+v", droppedOverlay)
	}

	// 6. Policy-only drift in OverlayOperational (all other pins identical) MUST return DiagPinChanged.
	hostPolicyDrift := hostAlpha.Clone()
	hostPolicyDrift.PolicyRevision = "policy-2"
	if _, err := self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &ledgerAlpha, true, hostPolicyDrift, "build-18", now); err == nil {
		t.Fatal("OverlayOperational must fail with DiagPinChanged on policy-only drift")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("expected DiagPinChanged on policy-only drift, got %+v (err=%v)", se, err)
		}
	}
}

func TestReceiptEvaluationKindsAndTaskScopeIsolation(t *testing.T) {
	aud := s4Audience()
	audTaskless := aud
	audTaskless.Task = ""

	// 1. Repro from @v-3 dissent: in-scope Kind:"delivery" placed in review slot MUST fail closed (never verify review).
	delForBuild17 := &self.ReceiptRef{Kind: "delivery", Ref: "del-17", For: "build-17", Task: aud.Task, Purpose: aud.Purpose}
	if eval, err := self.EvaluateReceipts(nil, delForBuild17, "build-17", aud); err == nil || eval.ReviewStatus == "verified" {
		t.Fatalf("EvaluateReceipts accepted delivery receipt as review: eval=%+v err=%v", eval, err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagConflict {
			t.Fatalf("expected DiagConflict for wrong receipt kind in review slot, got %v", err)
		}
	}

	// 2. Swapped kinds and unknown/custom kinds (in-scope) MUST fail closed in both slots.
	wrongDelKind := &self.ReceiptRef{Kind: "review", Ref: "rev-18", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
	wrongRevKind := &self.ReceiptRef{Kind: "delivery", Ref: "del-18", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
	if _, err := self.EvaluateReceipts(wrongDelKind, nil, "build-18", aud); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for review kind in delivery slot, got %v", err)
	}
	if _, err := self.EvaluateReceipts(wrongDelKind, wrongRevKind, "build-18", aud); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for swapped delivery/review kinds, got %v", err)
	}
	if _, err := self.EvaluateReceipts(&self.ReceiptRef{Kind: "unknown", Ref: "u-1", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}, nil, "build-18", aud); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for unknown delivery kind, got %v", err)
	}
	if _, err := self.EvaluateReceipts(nil, &self.ReceiptRef{Kind: "self-check", Ref: "u-2", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}, "build-18", aud); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for unknown review kind, got %v", err)
	}

	// 3. Direct EvaluateReceipts rejects all foreign/blank-task/blank-purpose receipts uniformly
	// with NewNotVisibleError BEFORE validation, kind checks, or sameRef collision checks (C10).
	validDel := &self.ReceiptRef{Kind: "delivery", Ref: "del-18", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
	validRev := &self.ReceiptRef{Kind: "review", Ref: "rev-18", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
	tasklessDel := &self.ReceiptRef{Kind: "delivery", Ref: "del-tl", For: "build-18", Task: "", Purpose: aud.Purpose}
	tasklessRev := &self.ReceiptRef{Kind: "review", Ref: "rev-tl", For: "build-18", Task: "", Purpose: aud.Purpose}
	noPurposeRev := &self.ReceiptRef{Kind: "review", Ref: "rev-np", For: "build-18", Task: aud.Task, Purpose: ""}
	scopedRev := &self.ReceiptRef{Kind: "review", Ref: "rev-t1", For: "build-18", Task: "task-1", Purpose: aud.Purpose}
	otherTaskDel := &self.ReceiptRef{Kind: "delivery", Ref: "del-t2", For: "build-18", Task: "task-2", Purpose: aud.Purpose}
	otherPurposeRev := &self.ReceiptRef{Kind: "review", Ref: "rev-ops", For: "build-18", Task: aud.Task, Purpose: "ops"}
	foreignCases := []struct {
		name     string
		del, rev *self.ReceiptRef
		target   self.Audience
	}{
		{"taskless_pair_vs_scoped_distinct", tasklessDel, tasklessRev, aud},
		{"taskless_del_vs_scoped_colliding", &self.ReceiptRef{Kind: "delivery", Ref: "rev-18", For: "build-18", Task: "", Purpose: aud.Purpose}, validRev, aud},
		{"taskless_rev_vs_scoped_colliding", validDel, &self.ReceiptRef{Kind: "review", Ref: "del-18", For: "build-18", Task: "", Purpose: aud.Purpose}, aud},
		{"blank_purpose_rev_vs_scoped_distinct", nil, noPurposeRev, aud},
		{"blank_purpose_del_vs_scoped_colliding", &self.ReceiptRef{Kind: "delivery", Ref: "rev-18", For: "build-18", Task: aud.Task, Purpose: ""}, validRev, aud},
		{"blank_both_wrong_kind_before_conflict", nil, &self.ReceiptRef{Kind: "delivery", Ref: "del-17", For: "build-17"}, aud},
		{"invalid_foreign_before_validate", &self.ReceiptRef{Kind: "delivery", Ref: "", For: "", Task: "", Purpose: aud.Purpose}, nil, aud},
		{"scoped_rev_vs_taskless_distinct", nil, scopedRev, audTaskless},
		{"scoped_del_vs_taskless_colliding", &self.ReceiptRef{Kind: "delivery", Ref: "rev-tl", For: "build-18", Task: "task-1", Purpose: aud.Purpose}, tasklessRev, audTaskless},
		{"blank_purpose_vs_taskless_colliding", &self.ReceiptRef{Kind: "delivery", Ref: "rev-tl", For: "build-18", Task: "", Purpose: ""}, tasklessRev, audTaskless},
		{"wrong_task_and_purpose_distinct", otherTaskDel, otherPurposeRev, aud},
		{"wrong_task_colliding", &self.ReceiptRef{Kind: "delivery", Ref: "rev-18", For: "build-18", Task: "task-2", Purpose: aud.Purpose}, validRev, aud},
	}
	for _, tc := range foreignCases {
		t.Run(tc.name, func(t *testing.T) {
			eval, err := self.EvaluateReceipts(tc.del, tc.rev, "build-18", tc.target)
			assertUniformNotVisible(t, err, "conflict", "equal", "task-2", "ops", "del-17", "rev-18", "del-18")
			if eval != (self.ReceiptEvaluation{}) {
				t.Fatalf("expected zero ReceiptEvaluation on unavailable, got %+v", eval)
			}
		})
	}

	// 4. Exact taskless-to-taskless distinct pair confirms & verifies; colliding taskless pair returns DiagConflict.
	evalExactTL, err := self.EvaluateReceipts(tasklessDel, tasklessRev, "build-18", audTaskless)
	if err != nil || evalExactTL.DeliveryStatus != "confirmed" || evalExactTL.ReviewStatus != "verified" || evalExactTL.DeliveryRef != "del-tl" || evalExactTL.ReviewRef != "rev-tl" {
		t.Fatalf("exact taskless match should confirm & verify distinctly: %+v err=%v", evalExactTL, err)
	}
	if _, err := self.EvaluateReceipts(tasklessDel, &self.ReceiptRef{Kind: "review", Ref: tasklessDel.Ref, For: "build-18", Task: "", Purpose: aud.Purpose}, "build-18", audTaskless); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("same-audience colliding taskless receipts must return ErrConflict, got %v", err)
	}

	// 5. Exact scoped distinct delivery+review succeeds.
	evalOK, err := self.EvaluateReceipts(validDel, validRev, "build-18", aud)
	if err != nil || evalOK.DeliveryStatus != "confirmed" || evalOK.ReviewStatus != "verified" || evalOK.DeliveryRef != "del-18" || evalOK.ReviewRef != "rev-18" {
		t.Fatalf("valid distinct receipt pair failed: %+v err=%v", evalOK, err)
	}
}

func TestOverlayRejectsContradictoryNestedDutyAndLedgerHostRevDrift(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	cfgB := self.ConfigRef{ID: "cfg-b"}

	audAlpha := s4Audience()
	audBeta := audAlpha
	audBeta.Conversation = "beta"
	betaPart := audBeta.PartitionKey()

	audTaskless := audAlpha
	audTaskless.Task = ""

	genAlpha, facetAlpha, ledgerAlpha, hostAlpha, bindingAlpha := makeOpTestFixture(
		t, audAlpha, now, cfgB, "policy-1", "disc-1", "rev-0", "L10",
		[]string{"op-7"}, nil, nil,
	)

	// 1. Contradictory nested DutyRef.Task ("task-2" inside "task-1" ledger) MUST be rejected before copying.
	badDutyLedger := ledgerAlpha.Clone()
	badDutyLedger.OpenDuties = append(badDutyLedger.OpenDuties, self.DutyRef{
		ID: "duty-foreign-task", Task: "task-2", Target: "build-18", Owner: "host", Status: "open", ScopeRef: audAlpha.PartitionKey(),
	})
	_, err := self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &badDutyLedger, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, "task-2", "duty-foreign-task")

	// Also rejected in RestoreOperationalAsSuccessor, ValidateRollbackPreservation, and OverlayIntentionDuties.
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &badDutyLedger, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, "task-2", "duty-foreign-task")
	err = self.ValidateRollbackPreservation(badDutyLedger, badDutyLedger, 1, 2, cfgB, cfgB)
	assertUniformNotVisible(t, err, "task-2")

	cutTL := s4Cut(now, cfgB)
	cutTL.Partition = audTaskless.PartitionKey()
	idx := self.SourceTargetIndex{}
	intFacetAlpha, _, err := self.BuildIntentionFacet(ctx, s4Cut(now, cfgB), audAlpha, nil, idx, []self.SourceCoverage{{
		SourceID: "intentions", Facet: self.FacetIntentions, Required: false, Status: self.CoverageUnavailable,
	}}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildIntentionFacet empty: %v", err)
	}
	_, _, err = self.OverlayIntentionDuties(intFacetAlpha, badDutyLedger)
	assertUniformNotVisible(t, err, "task-2")

	// 2. Contradictory nested DutyRef.Task ("task-1") inside taskless caller (Task=="") MUST fail uniformly.
	_, facetTL, ledgerTL, hostTL, bindingTL := makeOpTestFixture(
		t, audTaskless, now, cfgB, "policy-1", "disc-1", "rev-0", "L10",
		nil, nil, nil,
	)
	ledgerTL.OpenDuties = []self.DutyRef{{
		ID: "duty-t1", Task: "task-1", Target: "build-18", Owner: "host", Status: "open", ScopeRef: audTaskless.PartitionKey(),
	}}
	_, err = self.OverlayOperational(ctx, bindingTL, facetTL, &ledgerTL, true, hostTL, "build-18", now)
	assertUniformNotVisible(t, err, "task-1")

	// 3. Foreign 64-hex ScopeRef in nested DutyRef or OperationRef MUST fail uniformly without digest leakage.
	foreignScopeDutyLedger := ledgerAlpha.Clone()
	foreignScopeDutyLedger.OpenDuties[0].ScopeRef = betaPart
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &foreignScopeDutyLedger, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, betaPart)

	foreignScopeOpLedger := ledgerAlpha.Clone()
	foreignScopeOpLedger.Operations[0].ScopeRef = betaPart
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &foreignScopeOpLedger, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, betaPart)

	// 4. Contradictory nested receipt Task or Purpose inside liveLedger MUST fail uniformly.
	badReceiptLedger := ledgerAlpha.Clone()
	badReceiptLedger.Delivery = &self.ReceiptRef{
		Ref: "del-task2", Kind: "delivery", For: "build-18", Task: "task-2", Purpose: audAlpha.Purpose,
	}
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &badReceiptLedger, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, "task-2", "del-task2")

	badPurposeLedger := ledgerAlpha.Clone()
	badPurposeLedger.Review = &self.ReceiptRef{
		Ref: "rev-ops", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: "ops",
	}
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &badPurposeLedger, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, "ops", "rev-ops")

	// Foreign colliding receipt ref (task-2 Delivery colliding with task-1 Review Ref) MUST fail uniformly before DiagConflict.
	foreignCollideLedger := ledgerAlpha.Clone()
	foreignCollideLedger.Delivery = &self.ReceiptRef{
		Ref: "shared-ref", Kind: "delivery", For: "build-18", Task: "task-2", Purpose: audAlpha.Purpose,
	}
	foreignCollideLedger.Review = &self.ReceiptRef{
		Ref: "shared-ref", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: audAlpha.Purpose,
	}
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &foreignCollideLedger, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, "shared-ref", "task-2")
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &foreignCollideLedger, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, "shared-ref", "task-2")
	err = self.ValidateRollbackPreservation(foreignCollideLedger, foreignCollideLedger, 1, 2, cfgB, cfgB)
	assertUniformNotVisible(t, err, "shared-ref", "task-2")
	_, _, err = self.OverlayIntentionDuties(intFacetAlpha, foreignCollideLedger)
	assertUniformNotVisible(t, err, "shared-ref", "task-2")

	// Blank Task / blank Purpose foreign receipts (colliding AND non-colliding, Delivery AND Review)
	// against scoped audience (task-1/review), plus scoped receipt against taskless audience, MUST
	// fail uniformly with NewNotVisibleError BEFORE DiagConflict / Validate / stale-pin checks across all 4 entry points.
	genTL, facetTLFull, ledgerTLFull, hostTLFull, bindingTLFull := makeOpTestFixture(
		t, audTaskless, now, cfgB, "policy-1", "disc-1", "rev-0", "L10",
		nil, nil, nil,
	)
	intFacetTL, _, err := self.BuildIntentionFacet(ctx, cutTL, audTaskless, nil, idx, []self.SourceCoverage{{
		SourceID: "intentions", Facet: self.FacetIntentions, Required: false, Status: self.CoverageUnavailable,
	}}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildIntentionFacet taskless: %v", err)
	}
	assertAllFourNotVisible := func(t *testing.T, label string, gen self.Generation, facet self.OperationalFacet, intFacet self.IntentionFacet, baseLedger, badLedger self.LiveLedgerSnapshot, host self.HostState, binding self.ReadingBinding, secrets ...string) {
		t.Helper()
		t.Run(label, func(t *testing.T) {
			_, err := self.OverlayOperational(ctx, binding, facet, &badLedger, true, host, "build-18", now)
			assertUniformNotVisible(t, err, secrets...)
			_, _, err = self.RestoreOperationalAsSuccessor(ctx, gen, facet, &badLedger, true, host, 2, "build-18", now)
			assertUniformNotVisible(t, err, secrets...)
			err = self.ValidateRollbackPreservation(badLedger, baseLedger, 1, 2, cfgB, cfgB)
			assertUniformNotVisible(t, err, secrets...)
			err = self.ValidateRollbackPreservation(baseLedger, badLedger, 1, 2, cfgB, cfgB)
			assertUniformNotVisible(t, err, secrets...)
			_, _, err = self.OverlayIntentionDuties(intFacet, badLedger)
			assertUniformNotVisible(t, err, secrets...)
		})
	}
	receiptCases := []struct {
		name     string
		taskless bool
		del      *self.ReceiptRef
		rev      *self.ReceiptRef
	}{
		{"blank_task_del_noncolliding", false, &self.ReceiptRef{Ref: "del-bt", Kind: "delivery", For: "build-18", Task: "", Purpose: audAlpha.Purpose}, nil},
		{"blank_task_del_colliding", false, &self.ReceiptRef{Ref: "shared-bt", Kind: "delivery", For: "build-18", Task: "", Purpose: audAlpha.Purpose}, &self.ReceiptRef{Ref: "shared-bt", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: audAlpha.Purpose}},
		{"blank_task_rev_noncolliding", false, nil, &self.ReceiptRef{Ref: "rev-bt", Kind: "review", For: "build-18", Task: "", Purpose: audAlpha.Purpose}},
		{"blank_task_rev_colliding", false, &self.ReceiptRef{Ref: "shared-rbt", Kind: "delivery", For: "build-18", Task: audAlpha.Task, Purpose: audAlpha.Purpose}, &self.ReceiptRef{Ref: "shared-rbt", Kind: "review", For: "build-18", Task: "", Purpose: audAlpha.Purpose}},
		{"blank_purpose_del_noncolliding", false, &self.ReceiptRef{Ref: "del-bp", Kind: "delivery", For: "build-18", Task: audAlpha.Task, Purpose: ""}, nil},
		{"blank_purpose_del_colliding", false, &self.ReceiptRef{Ref: "shared-bp", Kind: "delivery", For: "build-18", Task: audAlpha.Task, Purpose: ""}, &self.ReceiptRef{Ref: "shared-bp", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: audAlpha.Purpose}},
		{"blank_purpose_rev_noncolliding", false, nil, &self.ReceiptRef{Ref: "rev-bp", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: ""}},
		{"blank_purpose_rev_colliding", false, &self.ReceiptRef{Ref: "shared-rbp", Kind: "delivery", For: "build-18", Task: audAlpha.Task, Purpose: audAlpha.Purpose}, &self.ReceiptRef{Ref: "shared-rbp", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: ""}},
		{"blank_both_del_colliding", false, &self.ReceiptRef{Ref: "shared-bb", Kind: "delivery", For: "build-18", Task: "", Purpose: ""}, &self.ReceiptRef{Ref: "shared-bb", Kind: "review", For: "build-18", Task: audAlpha.Task, Purpose: audAlpha.Purpose}},
		{"scoped_del_vs_taskless_noncolliding", true, &self.ReceiptRef{Ref: "del-sc", Kind: "delivery", For: "build-18", Task: "task-1", Purpose: audTaskless.Purpose}, nil},
		{"scoped_del_vs_taskless_colliding", true, &self.ReceiptRef{Ref: "shared-sc", Kind: "delivery", For: "build-18", Task: "task-1", Purpose: audTaskless.Purpose}, &self.ReceiptRef{Ref: "shared-sc", Kind: "review", For: "build-18", Task: "", Purpose: audTaskless.Purpose}},
		{"blank_purpose_vs_taskless_colliding", true, &self.ReceiptRef{Ref: "shared-tlbp", Kind: "delivery", For: "build-18", Task: "", Purpose: ""}, &self.ReceiptRef{Ref: "shared-tlbp", Kind: "review", For: "build-18", Task: "", Purpose: audTaskless.Purpose}},
	}
	for _, rc := range receiptCases {
		if rc.taskless {
			bad := ledgerTLFull.Clone()
			bad.Delivery, bad.Review = rc.del, rc.rev
			assertAllFourNotVisible(t, rc.name, genTL, facetTLFull, intFacetTL, ledgerTLFull, bad, hostTLFull, bindingTLFull, "task-1", "shared-")
		} else {
			bad := ledgerAlpha.Clone()
			bad.Delivery, bad.Review = rc.del, rc.rev
			assertAllFourNotVisible(t, rc.name, genAlpha, facetAlpha, intFacetAlpha, ledgerAlpha, bad, hostAlpha, bindingAlpha, "shared-", "del-", "rev-")
		}
	}

	// Foreign blank-task receipt must also fail uniformly before stale-checkpoint DiagPinChanged.
	staleForeign := ledgerAlpha.Clone()
	staleForeign.Checkpoint = "L11"
	staleForeign.Delivery = &self.ReceiptRef{Ref: "del-stale-bt", Kind: "delivery", For: "build-18", Task: "", Purpose: audAlpha.Purpose}
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &staleForeign, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, "L11", "del-stale-bt")

	// Genuine taskless-to-taskless (Task=="" with matching non-empty Purpose) is preserved across all 4 entry points.
	tlValid := ledgerTLFull.Clone()
	tlValid.Delivery = &self.ReceiptRef{Ref: "del-tl-ok", Kind: "delivery", For: "build-18", Task: "", Purpose: audTaskless.Purpose}
	tlValid.Review = &self.ReceiptRef{Ref: "rev-tl-ok", Kind: "review", For: "build-18", Task: "", Purpose: audTaskless.Purpose}
	if ovTL, err := self.OverlayOperational(ctx, bindingTLFull, facetTLFull, &tlValid, true, hostTLFull, "build-18", now); err != nil {
		t.Fatalf("genuine taskless-to-taskless OverlayOperational failed: %v", err)
	} else if ovTL.Receipts.DeliveryStatus != "confirmed" || ovTL.Receipts.ReviewStatus != "verified" {
		t.Fatalf("genuine taskless-to-taskless receipts unexpected: %+v", ovTL.Receipts)
	}
	if _, _, err := self.RestoreOperationalAsSuccessor(ctx, genTL, facetTLFull, &tlValid, true, hostTLFull, 2, "build-18", now); err != nil {
		t.Fatalf("genuine taskless-to-taskless RestoreOperationalAsSuccessor failed: %v", err)
	}
	if err := self.ValidateRollbackPreservation(tlValid, tlValid, 1, 2, cfgB, cfgB); err != nil {
		t.Fatalf("genuine taskless-to-taskless ValidateRollbackPreservation failed: %v", err)
	}
	if _, _, err := self.OverlayIntentionDuties(intFacetTL, tlValid); err != nil {
		t.Fatalf("genuine taskless-to-taskless OverlayIntentionDuties failed: %v", err)
	}
	// Same-audience taskless colliding receipt still returns DiagConflict (not masked as unavailable).
	tlCollide := tlValid.Clone()
	tlCollide.Review.Ref = tlCollide.Delivery.Ref
	if _, err := self.OverlayOperational(ctx, bindingTLFull, facetTLFull, &tlCollide, true, hostTLFull, "build-18", now); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for same-audience taskless colliding receipt, got %v", err)
	}

	// Sibling nested scope checks: blank DutyRef.Task against task-1, blank/non-hex/sha256-prefixed/subject-key ScopeRef on DutyRef and OperationRef.
	blankTaskDuty := ledgerAlpha.Clone()
	blankTaskDuty.OpenDuties = []self.DutyRef{{ID: "d-blank", Task: "", Target: "build-18", Owner: "host", Status: "open", ScopeRef: audAlpha.PartitionKey()}}
	assertAllFourNotVisible(t, "blank_task_duty_vs_scoped", genAlpha, facetAlpha, intFacetAlpha, ledgerAlpha, blankTaskDuty, hostAlpha, bindingAlpha, "d-blank")
	for _, badScope := range []string{"", "conv-beta", "sha256:" + betaPart, strings.ToUpper(betaPart), audAlpha.SubjectID().Key()} {
		bd := ledgerAlpha.Clone()
		bd.OpenDuties[0].ScopeRef = badScope
		assertAllFourNotVisible(t, "duty_bad_scope_"+badScope, genAlpha, facetAlpha, intFacetAlpha, ledgerAlpha, bd, hostAlpha, bindingAlpha, badScope)
		bo := ledgerAlpha.Clone()
		bo.Operations[0].ScopeRef = badScope
		assertAllFourNotVisible(t, "op_bad_scope_"+badScope, genAlpha, facetAlpha, intFacetAlpha, ledgerAlpha, bo, hostAlpha, bindingAlpha, badScope)
	}

	// Foreign HostState.ExternalSources 64-hex ScopeID and mismatched ValidateRollbackPreservation candidate audience fail uniformly.
	badHostExt := hostAlpha.Clone()
	badHostExt.ExternalSources = []self.ExternalOpSummary{{System: "eventum", ScopeID: "sha256:" + betaPart, SourceState: self.ObsZero}}
	_, err = self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &ledgerAlpha, true, badHostExt, "build-18", now)
	assertUniformNotVisible(t, err, betaPart)
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, badHostExt, 2, "build-18", now)
	assertUniformNotVisible(t, err, betaPart)
	_, _, ledgerBeta, _, _ := makeOpTestFixture(t, audBeta, now, cfgB, "policy-1", "disc-1", "rev-0", "L10", nil, nil, nil)
	ledgerBeta.Schema = 999 // invalid field must not leak before audience isolation
	err = self.ValidateRollbackPreservation(ledgerAlpha, ledgerBeta, 1, 2, cfgB, cfgB)
	assertUniformNotVisible(t, err, "999", betaPart)

	// Invalid foreign facet/snapshot must fail with NewNotVisibleError before Validate().
	badFacet := facetAlpha.Clone()
	badFacet.Partition = betaPart
	badFacet.Schema = 999
	_, err = self.OverlayOperational(ctx, bindingAlpha, badFacet, &ledgerAlpha, true, hostAlpha, "build-18", now)
	assertUniformNotVisible(t, err, "999", betaPart)
	badSnap := facetAlpha.Snapshot.Clone()
	badSnap.Subject = self.Subject{Tenant: "demo", ID: "ada-other"}
	badSnap.Schema = 999
	_, _, err = self.BuildOperationalFacet(ctx, s4Cut(now, cfgB), badSnap, nil, nil, nil, nil, self.DefaultLimits())
	assertUniformNotVisible(t, err, "999", "ada-other")

	// Intention scope isolation: foreign Objective.ScopeRef and oversized/invalid foreign declaration fail uniformly before budget/Validate().
	foreignObjDecl := self.ObjectiveDeclaration{
		Objective: self.Objective{
			Schema: 999, ID: "obj-foreign-scope", Kind: self.ObjectiveProposed,
			Reason: "r", PrioritySource: "self", ProposalState: "proposed",
			OwnerRefs: []self.Ref{}, PlanLinks: []string{}, TaskLinks: []string{}, ScopeRef: betaPart,
		},
		Audience: audAlpha, Origin: self.OriginHypothesized,
	}
	_, err = self.DeclareObjective(foreignObjDecl, idx, false)
	assertUniformNotVisible(t, err, "999", betaPart)
	tightLim := self.DefaultLimits()
	tightLim.MaxItems = 1
	validDecl := foreignObjDecl
	validDecl.Objective.Schema = self.SchemaVersion
	validDecl.Objective.ID = "obj-ok"
	validDecl.Objective.ScopeRef = audAlpha.PartitionKey()
	_, _, err = self.BuildIntentionFacet(ctx, s4Cut(now, cfgB), audAlpha, []self.ObjectiveDeclaration{validDecl, foreignObjDecl}, idx, nil, tightLim)
	assertUniformNotVisible(t, err, "maxItems", betaPart)
	foreignRef := self.Ref{ID: "goal-f", Revision: "r1", Digest: self.DigestBytes([]byte("g")), ScopeRef: betaPart}
	foreignTarget := self.ScopedTargetRef{ID: "goal-f", Owner: "charter", Audience: audAlpha, Ref: &foreignRef}
	if ln, err := self.ResolveSourceJoin("goal", "goal-f", &foreignTarget, audAlpha, false); err != nil || ln.Status != self.LinkStatusUnlinked {
		t.Fatalf("expected unlinked for target Ref.ScopeRef mismatch, got %+v err=%v", ln, err)
	}
	// IntentionReducer.Reduce and OperationalReducer.Reduce reject foreign/invalid inputs before Validate().
	badIntRaw, _ := json.Marshal(self.IntentionCutInput{Audience: audAlpha, Declarations: []self.ObjectiveDeclaration{foreignObjDecl}})
	if _, err := self.NewIntentionReducer().Reduce(ctx, s4Cut(now, cfgB), map[string][]json.RawMessage{"intentions": {badIntRaw}}, self.DefaultLimits()); true {
		assertUniformNotVisible(t, err, "999", betaPart)
	}
	badOpRaw, _ := json.Marshal(self.OperationalCutInput{Snapshot: badSnap})
	if _, err := self.NewOperationalReducer().Reduce(ctx, s4Cut(now, cfgB), map[string][]json.RawMessage{"operational": {badOpRaw}}, self.DefaultLimits()); true {
		assertUniformNotVisible(t, err, "999", "ada-other")
	}
	// RestoreOperationalAsSuccessor checks nested Snapshot.Subject, Host.Incarnation.Subject, and prevGen.Cut before Validate().
	badRestoreFacet := facetAlpha.Clone()
	badRestoreFacet.Snapshot.Subject = self.Subject{Tenant: "demo", ID: "ada-other"}
	badRestoreFacet.Schema = 999
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, badRestoreFacet, &ledgerAlpha, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, "999", "ada-other")
	badRestoreHost := hostAlpha.Clone()
	badRestoreHost.Incarnation.Subject = self.Subject{Tenant: "demo", ID: "ada-other"}
	badRestoreHost.Schema = 999
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerAlpha, true, badRestoreHost, 2, "build-18", now)
	assertUniformNotVisible(t, err, "999", "ada-other")
	badRestoreGen := genAlpha
	badRestoreGen.Cut.Partition = betaPart
	badRestoreGen.Schema = 999
	_, _, err = self.RestoreOperationalAsSuccessor(ctx, badRestoreGen, facetAlpha, &ledgerAlpha, true, hostAlpha, 2, "build-18", now)
	assertUniformNotVisible(t, err, "999", betaPart)
	// OverlayIntentionDuties, AdoptProposal, and CloseIntentionDuty enforce scope before Validate().
	badIntFacet := intFacetAlpha.Clone()
	badIntFacet.Partition = betaPart
	badIntFacet.Schema = 999
	_, _, err = self.OverlayIntentionDuties(badIntFacet, ledgerAlpha)
	assertUniformNotVisible(t, err, "999", betaPart)
	badNestedIntFacet := intFacetAlpha.Clone()
	badNestedIntFacet.Objectives = []self.IntentionEntry{{Objective: foreignObjDecl.Objective, Origin: self.OriginHypothesized, DutyStatus: "unlinked"}}
	_, _, err = self.OverlayIntentionDuties(badNestedIntFacet, ledgerAlpha)
	assertUniformNotVisible(t, err, "999", betaPart)
	validEntry, err := self.DeclareObjective(validDecl, idx, false)
	if err != nil {
		t.Fatalf("DeclareObjective validDecl: %v", err)
	}
	badOwnerRef := self.Ref{ScopeRef: betaPart}
	invalidEntry := validEntry.Clone()
	invalidEntry.Objective.Schema = 999
	_, err = self.AdoptProposal(invalidEntry, self.ObjectiveAssigned, &badOwnerRef, true, false)
	assertUniformNotVisible(t, err, "999", "id", betaPart)
	_, err = self.CloseIntentionDuty(invalidEntry, &badOwnerRef, true, false)
	assertUniformNotVisible(t, err, "999", "id", betaPart)
	// Existing foreign OwnerRefs / Links (with nil or in-scope new ownerRef, and even on invalid entry) fail uniformly before Validate() and cannot supply HasOwnerRef.
	foreignExistingOwner := validEntry.Clone()
	foreignExistingOwner.Objective.OwnerRefs = []self.Ref{{ID: "owner-beta", Revision: "r1", Digest: self.DigestBytes([]byte("ob")), ScopeRef: betaPart}}
	_, err = self.AdoptProposal(foreignExistingOwner, self.ObjectiveAssigned, nil, true, false)
	assertUniformNotVisible(t, err, "owner-beta", betaPart)
	alphaOwner := self.Ref{ID: "owner-alpha", Revision: "r1", Digest: self.DigestBytes([]byte("oa")), ScopeRef: audAlpha.PartitionKey()}
	_, err = self.AdoptProposal(foreignExistingOwner, self.ObjectiveAssigned, &alphaOwner, true, false)
	assertUniformNotVisible(t, err, "owner-beta", betaPart)
	foreignCloseEntry := foreignExistingOwner.Clone()
	foreignCloseEntry.Objective.Kind = self.ObjectiveAssigned
	foreignCloseEntry.Objective.ProposalState = "accepted"
	foreignCloseEntry.Owed = true
	foreignCloseEntry.DutyStatus = "open"
	_, err = self.CloseIntentionDuty(foreignCloseEntry, nil, true, false)
	assertUniformNotVisible(t, err, "owner-beta", betaPart)
	_, err = self.WithdrawIntention(foreignCloseEntry, true)
	assertUniformNotVisible(t, err, "owner-beta", betaPart)
	foreignExistingInvalid := invalidEntry.Clone()
	foreignExistingInvalid.Objective.OwnerRefs = []self.Ref{{ScopeRef: betaPart}}
	_, err = self.AdoptProposal(foreignExistingInvalid, self.ObjectiveAssigned, nil, true, false)
	assertUniformNotVisible(t, err, "999", "id", betaPart)
	_, err = self.CloseIntentionDuty(foreignExistingInvalid, nil, true, false)
	assertUniformNotVisible(t, err, "999", "id", betaPart)
	_, err = self.WithdrawIntention(foreignExistingInvalid, false)
	assertUniformNotVisible(t, err, "999", "id", betaPart)
	foreignLinkEntry := invalidEntry.Clone()
	foreignLinkEntry.Links = []self.SourceNativeLink{{Role: "goal", NativeID: "g-f", Status: self.LinkStatusLinked, Ref: &badOwnerRef}}
	_, err = self.AdoptProposal(foreignLinkEntry, self.ObjectiveAssigned, nil, true, false)
	assertUniformNotVisible(t, err, "999", betaPart)
	_, err = self.CloseIntentionDuty(foreignLinkEntry, nil, true, false)
	assertUniformNotVisible(t, err, "999", betaPart)
	_, err = self.WithdrawIntention(foreignLinkEntry, false)
	assertUniformNotVisible(t, err, "999", betaPart)

	// 5. ledger.HostStateRevision drift against current binding (even when host.HostStateRevision matches binding!) MUST fail with DiagPinChanged.
	ledgerStaleHostRev := ledgerAlpha.Clone()
	ledgerStaleHostRev.HostStateRevision = "hs-9"
	if _, err := self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &ledgerStaleHostRev, true, hostAlpha, "build-18", now); err == nil {
		t.Fatal("OverlayOperational must fail with DiagPinChanged when ledger.HostStateRevision != binding.HostStateRevision")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("expected DiagPinChanged on stale ledger.HostStateRevision, got %+v (err=%v)", se, err)
		}
	}
	ledgerAheadHostRev := ledgerAlpha.Clone()
	ledgerAheadHostRev.HostStateRevision = "hs-11"
	if _, err := self.OverlayOperational(ctx, bindingAlpha, facetAlpha, &ledgerAheadHostRev, true, hostAlpha, "build-18", now); err == nil {
		t.Fatal("OverlayOperational must fail with DiagPinChanged when ledger.HostStateRevision advances ahead of binding")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("expected DiagPinChanged on advanced ledger.HostStateRevision, got %+v (err=%v)", se, err)
		}
	}
	// RestoreOperationalAsSuccessor must also reject mismatched liveLedger.HostStateRevision vs host.HostStateRevision.
	if _, _, err := self.RestoreOperationalAsSuccessor(ctx, genAlpha, facetAlpha, &ledgerStaleHostRev, true, hostAlpha, 2, "build-18", now); err == nil {
		t.Fatal("RestoreOperationalAsSuccessor must fail when liveLedger.HostStateRevision != host.HostStateRevision")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("expected DiagPinChanged on restore ledger host rev mismatch, got %+v (err=%v)", se, err)
		}
	}
}
