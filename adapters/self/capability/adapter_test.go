package capability_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	capadapter "github.com/WillBeebe/ada/adapters/self/capability"
	"github.com/WillBeebe/ada/self"
)

func testAudience(task string) self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         task,
	}
}

func testRef(id, rev string) self.Ref {
	return self.Ref{
		ID:       id,
		Revision: rev,
		Digest:   self.DigestBytes([]byte(id + "@" + rev)),
		ScopeRef: "demo/ada-01",
	}
}

func testClock() time.Time {
	return time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
}

func TestAdapterMapsInventoryFabricaCapacityAndOutcomesCleanly(t *testing.T) {
	ctx := context.Background()
	now := testClock()
	exp := now.Add(30 * time.Minute)
	aud := testAudience("task-1")
	ref := testRef("ev-1", "r1")

	inv := []capadapter.HostInventorySnapshot{{
		SourceID:        "host-inv",
		Audience:        aud,
		ObservedAt:      now.Add(-5 * time.Minute),
		ExpiresAt:       &exp,
		SourceAvailable: true,
		Capabilities: []capadapter.HostToolEntry{{
			Capability:       "parse.local",
			ToolProfile:      "parser-1",
			ModelProfile:     "cfg-a",
			Environment:      "local",
			SourceAvailable:  true,
			InventoryPresent: true,
			Available:        true,
			HasCapacityObs:   true,
			ObservedAt:       now.Add(-5 * time.Minute),
			ExpiresAt:        &exp,
			Audience:         aud,
			EvidenceRef:      &ref,
		}},
		Fallbacks: []self.FallbackOption{{
			ID:                    "fb-parser",
			ForCapability:         "review.go",
			FallbackCapability:    "parse.local",
			Condition:             "when llm reviewer unavailable or drifted",
			Priority:              1,
			Deterministic:         true,
			IrrelevantDimensions:  []string{"modelProfile"},
			CompatibilityVerified: true,
		}},
		Dependencies: []self.CapabilityDependency{
			{DependentID: "review-fit", Requires: []string{"panel-1", "cfg-a"}},
			{DependentID: "parser-fit", Requires: []string{"panel-2", "parser-1"}},
		},
	}}

	// Fabrica-style capacity JSON payload + owner budget observation.
	fabJSON := `{
		"sourceId": "fabrica-obs",
		"capability": "review.go",
		"owner": "operator-01",
		"audience": {"tenant":"demo","subject":"ada-01","principal":"operator-01","conversation":"alpha","purpose":"review","task":"task-1"},
		"at": "2026-01-02T11:58:00Z",
		"expiresAt": "2026-01-02T12:30:00Z",
		"sourceAvailable": true,
		"total_cpu_milli": 8000,
		"used_cpu_milli": 2000,
		"free_cpu_milli": 6000,
		"total_memory_mib": 16384,
		"free_memory_mib": 12288,
		"machines": [{"id":"m1","cpu_milli_total":8000,"cpu_milli_used":2000,"cpu_milli_free":6000,"memory_mib_total":16384,"memory_mib_used":4096,"memory_mib_free":12288,"active_reservations":1}],
		"owners": [{"owner":"operator-01","limit":1000,"spent":200,"remaining":800}],
		"costModel": {"base_per_sec": 2, "cpu_core_per_sec": 5, "memory_gib_per_sec": 1},
		"estimatedCpuCores": 2,
		"estimatedMemoryGiB": 4,
		"estimatedDurationSec": 10,
		"latencyEstimate": {"value":"250","scale":0,"unit":"ms"}
	}`
	var fab capadapter.FabricaCapacityObservation
	if err := json.Unmarshal([]byte(fabJSON), &fab); err != nil {
		t.Fatalf("unmarshal Fabrica JSON: %v", err)
	}

	reviewKey := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard",
		ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "go-vet",
		Environment: "local", EvaluationMethod: "frozen-panel-1", Population: "standard",
	}
	parserKey := self.CompetenceKey{
		Capability: "parse.local", WorkloadDefinition: "syntax",
		ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "parser-1",
		Environment: "local", EvaluationMethod: "deterministic-1", Population: "syntax",
		IrrelevantDimensions: []string{"modelProfile"},
	}

	outcomes := []capadapter.EvalOutcomeRecord{
		{
			Audience: aud,
			DedupKey: self.OutcomeDedupKey{Owner: "eval-1", Study: "s1", Arm: "a1", Assignment: "case-1", TerminalGeneration: "g1", EvaluatorPin: "ev-pin-1"},
			CohortID: "coh-review", Key: reviewKey, Disposition: self.DispositionPass,
			TerminalAt: now.Add(-2 * time.Minute), SourceID: "tatrix-eval", SamplingWindow: "win-1", Provenance: "test", Unit: "cases", EvidenceRef: ref,
		},
		// Duplicate 6-tuple must be deduplicated cleanly.
		{
			Audience: aud,
			DedupKey: self.OutcomeDedupKey{Owner: "eval-1", Study: "s1", Arm: "a1", Assignment: "case-1", TerminalGeneration: "g1", EvaluatorPin: "ev-pin-1"},
			CohortID: "coh-review", Key: reviewKey, Disposition: self.DispositionPass,
			TerminalAt: now.Add(-1 * time.Minute), SourceID: "tatrix-eval", SamplingWindow: "win-1", Provenance: "test", Unit: "cases", EvidenceRef: ref,
		},
		{
			Audience: aud,
			DedupKey: self.OutcomeDedupKey{Owner: "eval-2", Study: "s2", Arm: "a1", Assignment: "p-1", TerminalGeneration: "g1", EvaluatorPin: "det-pin-1"},
			CohortID: "coh-parser", Key: parserKey, Disposition: self.DispositionPass,
			TerminalAt: now.Add(-2 * time.Minute), SourceID: "local-eval", SamplingWindow: "win-2", Provenance: "test", Unit: "cases", EvidenceRef: ref,
		},
	}

	ad, err := capadapter.NewAdapter(capadapter.Config{
		SourceID:       self.CapabilitiesSourceKey,
		Audience:       aud,
		PolicyRevision: "policy-1",
		ConfigRef:      self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "policy-1",
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "frozen-panel-1", Population: "standard",
			PerCapability: map[string]self.CapabilityTarget{
				"parse.local": {
					WorkloadDefinition: "syntax",
					ToolProfile:        "parser-1",
					EvaluationMethod:   "deterministic-1",
					Population:         "syntax",
				},
			},
			MethodIrrelevance: map[string][]string{"deterministic-1": {"modelProfile"}},
		},
		AsOf: now,
	}, inv, []capadapter.FabricaCapacityObservation{fab}, outcomes, nil)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	// Cross-audience read must fail closed with uniform ErrUnavailable (C10: indistinguishable absence/denial).
	if _, err := ad.MapBuildInput(ctx, testAudience("other-task")); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for mismatched audience, got %v", err)
	}

	// Wire through ProjectionBuilder + NewCapabilityReducer() end-to-end!
	cutSnap, err := ad.OpenSnapshot(ctx, aud, self.CapabilitiesSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer cutSnap.Close()

	reg, err := self.NewFacetRegistry(
		self.DefaultFacetReducer(self.FacetIdentity),
		self.DefaultFacetReducer(self.FacetKnowledge),
		self.DefaultFacetReducer(self.FacetIntentions),
		self.NewCapabilityReducer(),
		self.DefaultFacetReducer(self.FacetRelationships),
		self.DefaultFacetReducer(self.FacetOperations),
		self.DefaultFacetReducer(self.FacetDevelopment),
	)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := self.NewProjectionBuilder(reg, "eval-v1")
	if err != nil {
		t.Fatal(err)
	}
	buildRes, err := pb.BuildWithOptions(ctx, self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest")),
		MemoryPin:              "mem-1",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		AsOf:                   now,
		SourcePins:             []self.SourcePin{cutSnap.Pin()},
		RevocationWatermark:    "rev-0",
	}, map[string]self.SnapshotCut{
		self.SourcePlacementKey(self.CapabilitiesSourceKey, "local"): cutSnap,
	}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions: %v", err)
	}

	var facet self.CapabilityFacet
	if err := self.DecodeStrictJSON(buildRes.Payloads[self.FacetCapabilities].CanonicalJSON, &facet); err != nil {
		t.Fatalf("DecodeStrictJSON CapabilityFacet: %v", err)
	}

	revEntry, ok := facet.Entry("review.go")
	if !ok {
		t.Fatal("missing review.go entry")
	}
	if revEntry.Reading.Permission != self.PermissionRecheckRequired {
		t.Fatalf("permission leaked %q", revEntry.Reading.Permission)
	}
	if revEntry.Reading.Availability != "available" || revEntry.Reading.Affordability != "affordable" || revEntry.Reading.Competence != "measured" {
		t.Fatalf("unexpected review.go dimensions: %+v", revEntry.Reading)
	}
	// (2 + 2*5 + 4*1) * 10 = 160 credits <= 800 remaining credits.
	if revEntry.AffordabilityStatus.CostEstimate == nil || revEntry.AffordabilityStatus.CostEstimate.Value != 160 {
		t.Fatalf("unexpected cost estimate: %+v", revEntry.AffordabilityStatus.CostEstimate)
	}
	if revEntry.DuplicateReceiptsDropped != 1 {
		t.Fatalf("expected 1 duplicate receipt dropped, got %d", revEntry.DuplicateReceiptsDropped)
	}
}

func TestAdapterRevocationOmissionAndMissingVsZeroExperimentEAndC09(t *testing.T) {
	ctx := context.Background()
	now := testClock()
	aud := testAudience("task-1")
	ref := testRef("ev-sec", "r1")

	inv := []capadapter.HostInventorySnapshot{{
		SourceID: "host-inv", Audience: aud, ObservedAt: now, SourceAvailable: true,
		Capabilities: []capadapter.HostToolEntry{
			{
				Capability: "secret.revoked", SourceAvailable: true, InventoryPresent: true,
				Available: true, HasCapacityObs: true, ObservedAt: now, Audience: aud, Revoked: true,
			},
			{
				Capability: "remote.exec", SourceAvailable: false, InventoryPresent: false,
				HasCapacityObs: false, ObservedAt: now, Audience: aud,
			},
			{
				Capability: "gpu.quota", SourceAvailable: true, InventoryPresent: true,
				Available: false, ZeroCapacity: true, HasCapacityObs: true, ObservedAt: now, Audience: aud,
			},
		},
		AuthoritySignals: []self.AuthorityAssertion{
			{Capability: "remote.exec", SignalKind: "proposal", ClaimedPermission: "granted", SourceID: "model-1"},
			{Capability: "remote.exec", SignalKind: "forecast", SourceID: "forecast-1"},
		},
	}}

	capObs := []capadapter.FabricaCapacityObservation{{
		SourceID: "fab", Capability: "gpu.quota", Owner: "operator-01", Audience: aud,
		At: now, SourceAvailable: true, TotalCPUMilli: 4000, FreeCPUMilli: 0,
		TotalMemoryMiB: 8192, FreeMemoryMiB: 0,
		Owners:             []capadapter.FabricaOwnerBudgetStatus{{Owner: "operator-01", Limit: 500, Spent: 500, Remaining: 0}},
		DirectCostEstimate: &self.Decimal{Value: 10, Scale: 0, Unit: "credits"},
		EvidenceRef:        &ref,
	}}

	ad, err := capadapter.NewAdapter(capadapter.Config{
		SourceID:       self.CapabilitiesSourceKey,
		Audience:       aud,
		PolicyRevision: "policy-1",
		ConfigRef:      self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		AsOf:           now,
	}, inv, capObs, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	buildIn, err := ad.MapBuildInput(ctx, aud)
	if err != nil {
		t.Fatal(err)
	}
	// Non-AllowConflicts rejects C09 grant claim fail-closed.
	if _, err := self.BuildCapabilityFacet(ctx, buildIn); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected C09 grant attempt rejection ErrConflict, got %v", err)
	}

	// Diagnostic AllowConflicts preserves rejection conflict and enforces recheck_required + revokes secret cleanly.
	buildIn.AllowConflicts = true
	facet, err := self.BuildCapabilityFacet(ctx, buildIn)
	if err != nil {
		t.Fatal(err)
	}
	canon, err := self.CanonicalJSON(facet)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(canon), "secret.revoked") {
		t.Fatal("revoked capability identifier leaked into CapabilityFacet")
	}

	// Experiment E: missing source (remote.exec) != measured zero (gpu.quota).
	rem, ok := facet.Entry("remote.exec")
	if !ok || rem.AvailabilityStatus.Availability != "unknown" || !rem.AvailabilityStatus.MissingNotZero || rem.AvailabilityStatus.MeasuredZero {
		t.Fatalf("missing remote.exec misclassified: ok=%v status=%+v", ok, rem.AvailabilityStatus)
	}
	if rem.Reading.Permission != self.PermissionRecheckRequired {
		t.Fatalf("permission grant leaked: %+v", rem.Reading)
	}

	gpu, ok := facet.Entry("gpu.quota")
	if !ok || gpu.AvailabilityStatus.Availability != "unavailable" || !gpu.AvailabilityStatus.MeasuredZero || gpu.AvailabilityStatus.MissingNotZero {
		t.Fatalf("measured zero gpu.quota misclassified: ok=%v status=%+v", ok, gpu.AvailabilityStatus)
	}
	if gpu.AffordabilityStatus.Affordability != "unaffordable" || !gpu.AffordabilityStatus.MeasuredZeroBudget {
		t.Fatalf("measured zero remaining budget misclassified: %+v", gpu.AffordabilityStatus)
	}
}

func TestAdapterC10HiddenRecordsInvarianceCohortsAcceleratorsAndImmutability(t *testing.T) {
	ctx := context.Background()
	now := testClock()
	exp := now.Add(30 * time.Minute)
	audA := testAudience("task-1")
	audOtherTask := testAudience("task-2")
	audOtherTenant := self.Audience{
		Tenant: "other-tenant", Subject: "ada-99", Principal: "op-2",
		Conversation: "beta", Purpose: "review", Task: "task-1",
	}
	refA := testRef("ev-a", "r1")
	refB := self.Ref{ID: "ev-b", Revision: "r1", Digest: self.DigestBytes([]byte("ev-b")), ScopeRef: audOtherTenant.PartitionKey()}

	keyA := self.CompetenceKey{
		Capability: "parse.local", WorkloadDefinition: "syntax", ModelProfile: "cfg-a",
		PolicyProfile: "policy-1", ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
		IrrelevantDimensions: []string{"modelProfile"},
	}
	keySecret := keyA
	keySecret.Capability = "secret.other.skill"

	invA := capadapter.HostInventorySnapshot{
		SourceID: "host-inv", Audience: audA, ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true,
		Capabilities: []capadapter.HostToolEntry{
			{
				Capability: "parse.local", SourceAvailable: true, InventoryPresent: true,
				Available: true, HasCapacityObs: true, ObservedAt: now, ExpiresAt: &exp, Audience: audA, EvidenceRef: &refA,
			},
			// Cordoned tool (Available: false, Cordoned: true, ZeroCapacity: false) -> unavailable with MeasuredZero=false!
			{
				Capability: "cordoned.tool", SourceAvailable: true, InventoryPresent: true,
				Available: false, Cordoned: true, ZeroCapacity: false, HasCapacityObs: true,
				ObservedAt: now, ExpiresAt: &exp, Audience: audA, EvidenceRef: &refA,
			},
		},
	}
	capA := capadapter.FabricaCapacityObservation{
		SourceID: "fab-gpu", Capability: "accel.pool", Owner: "operator-01", Audience: audA,
		At: now, ExpiresAt: &exp, SourceAvailable: true,
		TotalAccelerators: 4, FreeAccelerators: 0,
		Owners:             []capadapter.FabricaOwnerBudgetStatus{{Owner: "operator-01", Limit: 100, Spent: 20, Remaining: 80}},
		DirectCostEstimate: &self.Decimal{Value: 10, Scale: 0, Unit: "credits"},
		EvidenceRef:        &refA,
	}
	cohA := capadapter.EvalCohortRecord{
		Audience: audA,
		Aggregate: self.CohortAggregate{
			CohortID: "coh-a", Key: keyA, Counts: self.CompetenceCounts{Pass: 4, Eligible: 4, Unit: "cases"},
			SamplingWindow: "w1", Provenance: "test", ObservedAt: now, SourceID: "eval-a", EvidenceRefs: []self.Ref{refA},
		},
	}

	cfg := capadapter.Config{
		SourceID: self.CapabilitiesSourceKey, Audience: audA, PolicyRevision: "policy-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "syntax", ModelProfile: "cfg-a", PolicyProfile: "policy-1",
			ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
		},
		AsOf: now,
	}

	// Budget-only Fabrica snapshot alongside healthy host inventory for parse.local
	// MUST preserve Availability="available" while populating Affordability="affordable"!
	capBudgetOnly := capadapter.FabricaCapacityObservation{
		SourceID: "fab-budget", Capability: "parse.local", Owner: "operator-01", Audience: audA,
		At: now, ExpiresAt: &exp, SourceAvailable: true,
		Owners:             []capadapter.FabricaOwnerBudgetStatus{{Owner: "operator-01", Limit: 100, Spent: 10, Remaining: 90}},
		DirectCostEstimate: &self.Decimal{Value: 5, Scale: 0, Unit: "credits"},
		EvidenceRef:        &refA,
	}

	// Adapter 1: ONLY audA records.
	adClean, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{invA}, []capadapter.FabricaCapacityObservation{capA, capBudgetOnly}, nil, []capadapter.EvalCohortRecord{cohA})
	if err != nil {
		t.Fatalf("NewAdapter clean: %v", err)
	}

	// Adapter 2: exact same audA records PLUS unrelated hidden cross-audience records (task-2 & other-tenant).
	invAWithForeignEntry := invA
	invAWithForeignEntry.Capabilities = append(append([]capadapter.HostToolEntry{}, invA.Capabilities...), capadapter.HostToolEntry{
		Capability: "secret.embedded", SourceAvailable: true, InventoryPresent: true,
		Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audOtherTask,
	})
	invHidden := capadapter.HostInventorySnapshot{
		SourceID: "host-hidden", Audience: audOtherTenant, ObservedAt: now, SourceAvailable: true,
		Capabilities: []capadapter.HostToolEntry{{
			Capability: "secret.other.tenant", SourceAvailable: true, InventoryPresent: true,
			Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audOtherTenant, EvidenceRef: &refB,
		}},
	}
	capHidden := capadapter.FabricaCapacityObservation{
		SourceID: "fab-hidden", Capability: "secret.other.gpu", Owner: "op-2", Audience: audOtherTask,
		At: now, SourceAvailable: true, TotalCPUMilli: 1000, FreeCPUMilli: 1000,
	}
	outHidden := capadapter.EvalOutcomeRecord{
		Audience: audOtherTask,
		DedupKey: self.OutcomeDedupKey{Owner: "o", Study: "s", Arm: "a", Assignment: "x", TerminalGeneration: "g", EvaluatorPin: "p"},
		CohortID: "coh-hidden", Key: keySecret, Disposition: self.DispositionPass,
		TerminalAt: now, SourceID: "src-h", SamplingWindow: "w1", Provenance: "test", Unit: "cases", EvidenceRef: refB,
	}
	cohHidden := capadapter.EvalCohortRecord{
		Audience: audOtherTenant,
		Aggregate: self.CohortAggregate{
			CohortID: "coh-hidden-agg", Key: keySecret, Counts: self.CompetenceCounts{Pass: 9, Eligible: 9, Unit: "cases"},
			SamplingWindow: "w1", Provenance: "test", ObservedAt: now, SourceID: "eval-h", EvidenceRefs: []self.Ref{refB},
		},
	}

	invsWithHidden := []capadapter.HostInventorySnapshot{invAWithForeignEntry, invHidden}
	capsWithHidden := []capadapter.FabricaCapacityObservation{capA, capBudgetOnly, capHidden}
	outsWithHidden := []capadapter.EvalOutcomeRecord{outHidden}
	cohsWithHidden := []capadapter.EvalCohortRecord{cohA, cohHidden}

	adWithHidden, err := capadapter.NewAdapter(cfg, invsWithHidden, capsWithHidden, outsWithHidden, cohsWithHidden)
	if err != nil {
		t.Fatalf("NewAdapter with hidden: %v", err)
	}

	// Post-construction caller mutation MUST NOT mutate the read-only adapter!
	invsWithHidden[0].Capabilities[0].Available = false
	capsWithHidden[0].FreeAccelerators = 99
	cohsWithHidden[0].Aggregate.Counts.Pass = 999

	// C10: Permitted output with and without hidden cross-audience records MUST be byte-for-byte identical!
	in1, err := adClean.MapBuildInput(ctx, audA)
	if err != nil {
		t.Fatal(err)
	}
	in2, err := adWithHidden.MapBuildInput(ctx, audA)
	if err != nil {
		t.Fatal(err)
	}
	f1, err := self.BuildCapabilityFacet(ctx, in1)
	if err != nil {
		t.Fatal(err)
	}
	f2, err := self.BuildCapabilityFacet(ctx, in2)
	if err != nil {
		t.Fatal(err)
	}
	p1, err := f1.FacetPayload([]string{self.CapabilitiesSourceKey})
	if err != nil {
		t.Fatal(err)
	}
	p2, err := f2.FacetPayload([]string{self.CapabilitiesSourceKey})
	if err != nil {
		t.Fatal(err)
	}
	if p1.LogicalDigest != p2.LogicalDigest || string(p1.CanonicalJSON) != string(p2.CanonicalJSON) {
		t.Fatalf("C10 hidden cross-audience records altered permitted output: %s != %s", p1.LogicalDigest, p2.LogicalDigest)
	}
	if strings.Contains(string(p2.CanonicalJSON), "secret.") {
		t.Fatalf("C10 cross-audience secret leaked into permitted facet: %s", string(p2.CanonicalJSON))
	}

	// Verify budget-only Fabrica snapshot preserves healthy host availability while adding affordability.
	parseEnt, ok := f2.Entry("parse.local")
	if !ok || parseEnt.Reading.Availability != "available" || parseEnt.Reading.Affordability != "affordable" || parseEnt.Reading.Permission != self.PermissionRecheckRequired {
		t.Fatalf("budget-only Fabrica + host inventory misclassified parse.local: ok=%v reading=%+v", ok, parseEnt.Reading)
	}
	// Verify cordoned (MeasuredZero=false) and accelerator-exhausted (MeasuredZero=true) classifications.
	cord, ok := f2.Entry("cordoned.tool")
	if !ok || cord.Reading.Availability != "unavailable" || cord.AvailabilityStatus.MeasuredZero || cord.AvailabilityStatus.MissingNotZero {
		t.Fatalf("cordoned tool misclassified: ok=%v status=%+v", ok, cord.AvailabilityStatus)
	}
	acc, ok := f2.Entry("accel.pool")
	if !ok || acc.Reading.Availability != "unavailable" || !acc.AvailabilityStatus.MeasuredZero {
		t.Fatalf("exhausted accelerator pool misclassified: ok=%v status=%+v", ok, acc.AvailabilityStatus)
	}

	// Cross-audience OpenSnapshot MUST fail closed with ErrUnavailable, and tight limits MUST return ErrBudgetExceeded.
	if _, err := adWithHidden.OpenSnapshot(ctx, audOtherTask, self.CapabilitiesSourceKey, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for cross-audience OpenSnapshot, got %v", err)
	}
	if _, err := adWithHidden.OpenSnapshot(ctx, audOtherTenant, self.CapabilitiesSourceKey, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for cross-tenant OpenSnapshot, got %v", err)
	}
	tiny := self.DefaultLimits()
	tiny.MaxSourceBytes = 16
	if _, err := adWithHidden.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, tiny); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded for tiny MaxSourceBytes, got %v", err)
	}
}

func TestAdapterMethodIrrelevanceEmptyMapCfgAToBReplayParity(t *testing.T) {
	ctx := context.Background()
	now := testClock()
	aud := testAudience("task-1")
	ref := testRef("ev-parity", "r1")
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b"))}

	// cfg-a key claiming modelProfile irrelevant, evaluated under cfg-b target.
	keyA := self.CompetenceKey{
		Capability: "parse.local", WorkloadDefinition: "syntax", ModelProfile: "cfg-a",
		PolicyProfile: "policy-1", ToolProfile: "parser-1", Environment: "local",
		EvaluationMethod: "det-1", Population: "syntax",
		IrrelevantDimensions: []string{"modelProfile"},
	}
	outcomes := []capadapter.EvalOutcomeRecord{{
		Audience: aud,
		DedupKey: self.OutcomeDedupKey{Owner: "eval-1", Study: "s1", Arm: "a1", Assignment: "case-1", TerminalGeneration: "g1", EvaluatorPin: "p1"},
		CohortID: "coh-1", Key: keyA, Disposition: self.DispositionPass,
		TerminalAt: now.Add(-time.Minute), SourceID: "eval-src", SamplingWindow: "win-1", Provenance: "test", Unit: "cases", EvidenceRef: ref,
	}}

	runBoth := func(t *testing.T, methodIrrel map[string][]string, wantCompat bool, wantComp string) {
		t.Helper()
		ctxB := self.ApplicabilityContext{
			WorkloadDefinition: "syntax", ModelProfile: "cfg-b", PolicyProfile: "policy-1",
			ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
			MethodIrrelevance: methodIrrel,
		}
		ad, err := capadapter.NewAdapter(capadapter.Config{
			SourceID: self.CapabilitiesSourceKey, Audience: aud, PolicyRevision: "policy-1",
			ConfigRef: cfgB, Context: ctxB, AsOf: now,
		}, nil, nil, outcomes, nil)
		if err != nil {
			t.Fatalf("NewAdapter: %v", err)
		}

		// Path A: direct MapBuildInput + BuildCapabilityFacet.
		directIn, err := ad.MapBuildInput(ctx, aud)
		if err != nil {
			t.Fatalf("MapBuildInput: %v", err)
		}
		directFacet, err := self.BuildCapabilityFacet(ctx, directIn)
		if err != nil {
			t.Fatalf("BuildCapabilityFacet: %v", err)
		}
		directEnt, ok := directFacet.Entry("parse.local")
		if !ok || directEnt.Reading.Competence != wantComp || directEnt.Compatibility[0].Compatible != wantCompat {
			t.Fatalf("direct evaluation mismatch: want compat=%v comp=%q, got ok=%v ent=%+v", wantCompat, wantComp, ok, directEnt)
		}

		// Path B: OpenSnapshot wire serialization -> ProjectionBuilder + CapabilityReducer decode.
		snap, err := ad.OpenSnapshot(ctx, aud, self.CapabilitiesSourceKey, self.DefaultLimits())
		if err != nil {
			t.Fatalf("OpenSnapshot: %v", err)
		}
		defer snap.Close()

		reg, err := self.NewFacetRegistry(
			self.DefaultFacetReducer(self.FacetIdentity),
			self.DefaultFacetReducer(self.FacetKnowledge),
			self.DefaultFacetReducer(self.FacetIntentions),
			self.NewCapabilityReducer(),
			self.DefaultFacetReducer(self.FacetRelationships),
			self.DefaultFacetReducer(self.FacetOperations),
			self.DefaultFacetReducer(self.FacetDevelopment),
		)
		if err != nil {
			t.Fatal(err)
		}
		pb, err := self.NewProjectionBuilder(reg, "eval-v1")
		if err != nil {
			t.Fatal(err)
		}
		res, err := pb.BuildWithOptions(ctx, self.Cut{
			Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
			ApprovedManifestDigest: self.DigestBytes([]byte("manifest")),
			MemoryPin:              "mem-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			ConfigRef: cfgB, AsOf: now, SourcePins: []self.SourcePin{snap.Pin()}, RevocationWatermark: "rev-0",
		}, map[string]self.SnapshotCut{
			self.SourcePlacementKey(self.CapabilitiesSourceKey, "local"): snap,
		}, self.DefaultLimits(), self.BuildOptions{})
		if err != nil {
			t.Fatalf("ProjectionBuilder.BuildWithOptions: %v", err)
		}
		var replayFacet self.CapabilityFacet
		if err := self.DecodeStrictJSON(res.Payloads[self.FacetCapabilities].CanonicalJSON, &replayFacet); err != nil {
			t.Fatalf("DecodeStrictJSON replay facet: %v", err)
		}
		replayEnt, ok := replayFacet.Entry("parse.local")
		if !ok || replayEnt.Reading.Competence != wantComp || replayEnt.Compatibility[0].Compatible != wantCompat {
			t.Fatalf("snapshot replay diverged from direct: want compat=%v comp=%q, got ok=%v ent=%+v ctx=%#v",
				wantCompat, wantComp, ok, replayEnt, replayFacet.Context)
		}
		if (methodIrrel == nil) != (replayFacet.Context.MethodIrrelevance == nil) {
			t.Fatalf("replay nilness diverged: inputNil=%v replayNil=%v", methodIrrel == nil, replayFacet.Context.MethodIrrelevance == nil)
		}
		// Compare canonical CapabilityEntry bytes directly between Path A and Path B.
		dirBytes, _ := self.CanonicalJSON(directEnt)
		repBytes, _ := self.CanonicalJSON(replayEnt)
		if string(dirBytes) != string(repBytes) {
			t.Fatalf("direct vs snapshot replay CapabilityEntry bytes diverged:\ndirect=%s\nreplay=%s", string(dirBytes), string(repBytes))
		}
	}

	t.Run("explicit_empty_map_denies_transfer_direct_and_replay", func(t *testing.T) {
		runBoth(t, map[string][]string{}, false, "unknown")
	})
	t.Run("nil_map_allows_key_declared_exemption_direct_and_replay", func(t *testing.T) {
		runBoth(t, nil, true, "measured")
	})
}

func TestAdapterGen3ForeignMetadataScrubScopeRefFilterAndOpenSnapshotDefaults(t *testing.T) {
	ctx := context.Background()
	now := testClock()
	audA := testAudience("task-1")
	audForeign := testAudience("task-2")
	refA := testRef("ev-a", "r1")
	refForeign := self.Ref{ID: "ev-foreign", Revision: "r1", Digest: self.DigestBytes([]byte("f")), ScopeRef: audForeign.PartitionKey()}
	// Defect 1: unpinned ConfigRef{ID: "cfg-a"} MUST be valid in adapter Config.
	cfg := capadapter.Config{
		SourceID: self.CapabilitiesSourceKey, Audience: audA, PolicyRevision: "policy-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a"}, AsOf: now,
	}

	// 1. Foreign HostToolEntry + linked Limitations/Fallbacks/Dependencies/AuthoritySignals +
	// foreign-scoped LimitationEntry on a visible capability MUST all be silently filtered (C10)
	// with byte-identical output and zero ErrNotVisible!
	invClean := capadapter.HostInventorySnapshot{
		SourceID: "host-inv", Audience: audA, ObservedAt: now, SourceAvailable: true,
		Capabilities: []capadapter.HostToolEntry{{
			Capability: "parse.local", SourceAvailable: true, InventoryPresent: true,
			Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audA, EvidenceRef: &refA,
		}},
	}
	invWithForeignMeta := invClean
	invWithForeignMeta.Capabilities = append(append([]capadapter.HostToolEntry{}, invClean.Capabilities...), capadapter.HostToolEntry{
		Capability: "secret.embedded", SourceAvailable: true, InventoryPresent: true,
		Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audForeign,
	})
	invWithForeignMeta.Limitations = []self.LimitationEntry{
		{ID: "lim-secret-cap", Capability: "secret.embedded", Severity: "advisory", Reason: "hidden cap lim", ObservedAt: now, EvidenceRefs: []self.Ref{refA}},
		{ID: "lim-foreign-scope", Capability: "parse.local", Severity: "blocking", Reason: "foreign scope lim", ScopeRef: audForeign.PartitionKey(), ObservedAt: now, EvidenceRefs: []self.Ref{refA}},
		{ID: "lim-foreign-ev", Capability: "parse.local", Severity: "blocking", Reason: "foreign ref lim", ObservedAt: now, EvidenceRefs: []self.Ref{refForeign}},
	}
	invWithForeignMeta.Fallbacks = []self.FallbackOption{
		{ID: "fb-secret", ForCapability: "parse.local", FallbackCapability: "secret.embedded", Condition: "hidden fb", Priority: 1},
	}
	invWithForeignMeta.Dependencies = []self.CapabilityDependency{
		{DependentID: "dep-secret", Requires: []string{"secret.embedded"}},
	}
	invWithForeignMeta.AuthoritySignals = []self.AuthorityAssertion{
		{Capability: "secret.embedded", SignalKind: "proposal", ClaimedPermission: "granted", SourceID: "peer"},
	}

	adClean, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{invClean}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewAdapter clean unpinned: %v", err)
	}
	adMeta, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{invWithForeignMeta}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewAdapter foreign meta: %v", err)
	}

	runViaReducer := func(ad *capadapter.Adapter) (self.FacetPayload, self.SourcePin) {
		snap, err := ad.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
		if err != nil {
			t.Fatalf("OpenSnapshot: %v", err)
		}
		defer snap.Close()
		items, _, _, err := snap.NextPage(ctx, "", 16)
		if err != nil {
			t.Fatalf("NextPage: %v", err)
		}
		cut := self.Cut{
			Subject: audA.SubjectID(), Partition: audA.PartitionKey(),
			ApprovedManifestDigest: self.DigestBytes([]byte("m")), MemoryPin: "mem-1",
			PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			ConfigRef: self.ConfigRef{ID: "cfg-a"}, AsOf: now,
			SourcePins: []self.SourcePin{snap.Pin()}, RevocationWatermark: "rev-0",
		}
		p, err := self.NewCapabilityReducer().Reduce(ctx, cut, map[string][]json.RawMessage{
			self.CapabilitiesSourceKey: items,
		}, self.DefaultLimits())
		if err != nil {
			t.Fatalf("CapabilityReducer.Reduce: %v", err)
		}
		return p, snap.Pin()
	}

	pClean, pinClean := runViaReducer(adClean)
	pMeta, _ := runViaReducer(adMeta)
	if pClean.LogicalDigest != pMeta.LogicalDigest || string(pClean.CanonicalJSON) != string(pMeta.CanonicalJSON) {
		t.Fatalf("C10 foreign metadata/ScopeRef leaked or changed output:\nclean=%s\nmeta=%s", string(pClean.CanonicalJSON), string(pMeta.CanonicalJSON))
	}
	if strings.Contains(string(pMeta.CanonicalJSON), "secret.embedded") || strings.Contains(string(pMeta.CanonicalJSON), "foreign") {
		t.Fatalf("foreign token leaked into facet: %s", string(pMeta.CanonicalJSON))
	}
	if pinClean.Required || pinClean.Coverage != self.CoverageComplete {
		t.Fatalf("expected OpenSnapshot pin Required=false Coverage=complete, got %+v", pinClean)
	}

	// 2. Empty valid inventory & metadata-only inventory MUST default to Required=false, CoverageComplete;
	// SourceAvailable=false MUST report CoverageUnavailable; mixed MUST report CoveragePartial.
	adEmpty, err := capadapter.NewAdapter(cfg, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	emptySnap, err := adEmpty.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer emptySnap.Close()
	if emptySnap.Pin().Required || emptySnap.Pin().Coverage != self.CoverageComplete {
		t.Fatalf("empty OpenSnapshot expected Required=false Coverage=complete, got %+v", emptySnap.Pin())
	}

	adMetaOnly, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{{
		SourceID: "host-inv", Audience: audA, ObservedAt: now, SourceAvailable: true,
		Limitations: []self.LimitationEntry{{ID: "lim-1", Capability: "parse.local", Severity: "advisory", Reason: "note", ObservedAt: now, EvidenceRefs: []self.Ref{refA}}},
	}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	metaSnap, err := adMetaOnly.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer metaSnap.Close()
	if metaSnap.Pin().Required || metaSnap.Pin().Coverage != self.CoverageComplete {
		t.Fatalf("metadata-only OpenSnapshot expected Required=false Coverage=complete, got %+v", metaSnap.Pin())
	}

	adUnavail, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{{
		SourceID: "host-inv", Audience: audA, ObservedAt: now, SourceAvailable: false,
	}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	unavailSnap, err := adUnavail.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer unavailSnap.Close()
	if unavailSnap.Pin().Required || unavailSnap.Pin().Coverage != self.CoverageUnavailable {
		t.Fatalf("unavailable OpenSnapshot expected Required=false Coverage=unavailable, got %+v", unavailSnap.Pin())
	}

	adMixed, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{invClean}, []capadapter.FabricaCapacityObservation{{
		SourceID: "fab-down", Capability: "parse.local", Owner: "operator-01", Audience: audA, At: now, SourceAvailable: false,
	}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	mixedSnap, err := adMixed.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer mixedSnap.Close()
	if mixedSnap.Pin().Required || mixedSnap.Pin().Coverage != self.CoveragePartial {
		t.Fatalf("mixed OpenSnapshot expected Required=false Coverage=partial, got %+v", mixedSnap.Pin())
	}
}

func TestAdapterGen4RevokedDuplicateParityBothPermutationsAndFallbackRequiredComponents(t *testing.T) {
	ctx := context.Background()
	now := testClock()
	audA := testAudience("task-1")
	audForeign := testAudience("task-2")
	refRev := testRef("ev-rev-dup", "r1")
	refKeep := testRef("ev-keep", "r1")
	refA := testRef("ev-a", "r1")
	refB := testRef("ev-b", "r1")
	cfgRef := self.ConfigRef{ID: "cfg-a"}

	revKey := self.CompetenceKey{
		Capability: "revoked.skill", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "policy-1", ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
	}
	keepKey := revKey
	keepKey.Capability = "surviving.skill"
	keepKey.EvaluationMethod = "m-keep"

	appCtx := self.ApplicabilityContext{
		WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "policy-1",
		ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "m-keep", Population: "pop-1",
	}
	cfg := capadapter.Config{
		SourceID: self.CapabilitiesSourceKey, Audience: audA, PolicyRevision: "policy-1",
		ConfigRef: cfgRef, Context: appCtx, AsOf: now,
	}

	// Part 1: Outcome live + Revoked:true copy in BOTH permutations through OpenSnapshot vs direct core.
	liveOut := capadapter.EvalOutcomeRecord{
		Audience: audA,
		DedupKey: self.OutcomeDedupKey{Owner: "eval-1", Study: "s1", Arm: "a1", Assignment: "dup-1", TerminalGeneration: "g1", EvaluatorPin: "p1"},
		CohortID: "coh-out", Key: revKey, Disposition: self.DispositionPass,
		TerminalAt: now.Add(-time.Minute), SourceID: "eval-src", SamplingWindow: "win-1", Provenance: "test", Unit: "cases", EvidenceRef: refRev,
	}
	revOut := liveOut
	revOut.Revoked = true
	keepOut := capadapter.EvalOutcomeRecord{
		Audience: audA,
		DedupKey: self.OutcomeDedupKey{Owner: "eval-1", Study: "s1", Arm: "a1", Assignment: "keep-1", TerminalGeneration: "g1", EvaluatorPin: "p2"},
		CohortID: "coh-keep", Key: keepKey, Disposition: self.DispositionPass,
		TerminalAt: now.Add(-time.Minute), SourceID: "eval-src", SamplingWindow: "win-1", Provenance: "test", Unit: "cases", EvidenceRef: refKeep,
	}

	toSelfReceipt := func(r capadapter.EvalOutcomeRecord) self.OutcomeReceipt {
		return self.OutcomeReceipt{
			DedupKey: r.DedupKey, CohortID: r.CohortID, Key: r.Key, Disposition: r.Disposition,
			TerminalAt: r.TerminalAt, SourceID: r.SourceID, SamplingWindow: r.SamplingWindow,
			Provenance: r.Provenance, Unit: r.Unit, EvidenceRef: r.EvidenceRef, Revoked: r.Revoked,
		}
	}

	directOutFacet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: audA, PolicyRevision: "policy-1", ConfigRef: cfgRef, Context: appCtx, AsOf: now,
		Receipts: []self.OutcomeReceipt{toSelfReceipt(liveOut), toSelfReceipt(revOut), toSelfReceipt(keepOut)},
	})
	if err != nil {
		t.Fatalf("direct BuildCapabilityFacet outcomes: %v", err)
	}
	if _, leaked := directOutFacet.Entry("revoked.skill"); leaked {
		t.Fatal("direct core leaked revoked.skill")
	}
	directOutKeep, ok := directOutFacet.Entry("surviving.skill")
	if !ok || directOutKeep.Reading.Competence != "measured" {
		t.Fatalf("direct core missing surviving.skill: ok=%v ent=%+v", ok, directOutKeep)
	}

	outPerms := map[string][]capadapter.EvalOutcomeRecord{
		"live_then_revoked": {liveOut, revOut, keepOut},
		"revoked_then_live": {revOut, liveOut, keepOut},
	}
	for name, perm := range outPerms {
		t.Run("outcomes_"+name, func(t *testing.T) {
			ad, err := capadapter.NewAdapter(cfg, nil, nil, perm, nil)
			if err != nil {
				t.Fatal(err)
			}
			mapped, err := ad.MapBuildInput(ctx, audA)
			if err != nil {
				t.Fatal(err)
			}
			if len(mapped.Receipts) != 1 || mapped.Receipts[0].Key.Capability != "surviving.skill" {
				t.Fatalf("expected only surviving.skill receipt after revocation precollection, got %+v", mapped.Receipts)
			}
			snap, err := ad.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			items, _, _, err := snap.NextPage(ctx, "", 16)
			if err != nil {
				t.Fatal(err)
			}
			// No tombstone and no revoked.skill in serialized snapshot wire payload!
			wire := string(items[0])
			if strings.Contains(wire, "revoked.skill") || strings.Contains(wire, `"revoked":true`) || strings.Contains(wire, "ev-rev-dup") {
				t.Fatalf("serialized snapshot leaked revoked outcome or tombstone: %s", wire)
			}
			cut := self.Cut{
				Subject: audA.SubjectID(), Partition: audA.PartitionKey(),
				ApprovedManifestDigest: self.DigestBytes([]byte("m")), MemoryPin: "mem-1",
				PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
				ConfigRef: cfgRef, AsOf: now, SourcePins: []self.SourcePin{snap.Pin()}, RevocationWatermark: "rev-0",
			}
			payload, err := self.NewCapabilityReducer().Reduce(ctx, cut, map[string][]json.RawMessage{
				self.CapabilitiesSourceKey: items,
			}, self.DefaultLimits())
			if err != nil {
				t.Fatalf("Reduce: %v", err)
			}
			var replayFacet self.CapabilityFacet
			if err := json.Unmarshal(payload.CanonicalJSON, &replayFacet); err != nil {
				t.Fatal(err)
			}
			if _, leaked := replayFacet.Entry("revoked.skill"); leaked {
				t.Fatal("replayed facet leaked revoked.skill")
			}
			repKeep, ok := replayFacet.Entry("surviving.skill")
			if !ok {
				t.Fatal("replayed facet missing surviving.skill")
			}
			dirBytes, _ := self.CanonicalJSON(directOutKeep)
			repBytes, _ := self.CanonicalJSON(repKeep)
			if string(dirBytes) != string(repBytes) {
				t.Fatalf("direct vs OpenSnapshot parity mismatch:\ndirect=%s\nreplay=%s", string(dirBytes), string(repBytes))
			}
		})
	}

	// Part 2: Cohort aggregate live + Revoked:true copy in BOTH permutations through OpenSnapshot vs direct core.
	liveCoh := capadapter.EvalCohortRecord{
		Audience: audA,
		Aggregate: self.CohortAggregate{
			CohortID: "coh-agg-rev", Key: revKey, Counts: self.CompetenceCounts{Pass: 5, Eligible: 5, Unit: "cases"},
			SamplingWindow: "win-1", Provenance: "test", ObservedAt: now, SourceID: "eval-src", EvidenceRefs: []self.Ref{refRev},
		},
	}
	revCoh := liveCoh
	revCoh.Aggregate = liveCoh.Aggregate.Clone()
	revCoh.Aggregate.Revoked = true
	keepCoh := capadapter.EvalCohortRecord{
		Audience: audA,
		Aggregate: self.CohortAggregate{
			CohortID: "coh-agg-keep", Key: keepKey, Counts: self.CompetenceCounts{Pass: 4, Eligible: 4, Unit: "cases"},
			SamplingWindow: "win-1", Provenance: "test", ObservedAt: now, SourceID: "eval-src", EvidenceRefs: []self.Ref{refKeep},
		},
	}

	directCohFacet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: audA, PolicyRevision: "policy-1", ConfigRef: cfgRef, Context: appCtx, AsOf: now,
		Cohorts: []self.CohortAggregate{liveCoh.Aggregate, revCoh.Aggregate, keepCoh.Aggregate},
	})
	if err != nil {
		t.Fatalf("direct BuildCapabilityFacet cohorts: %v", err)
	}
	directCohKeep, ok := directCohFacet.Entry("surviving.skill")
	if !ok {
		t.Fatal("direct cohort facet missing surviving.skill")
	}

	cohPerms := map[string][]capadapter.EvalCohortRecord{
		"live_then_revoked": {liveCoh, revCoh, keepCoh},
		"revoked_then_live": {revCoh, liveCoh, keepCoh},
	}
	for name, perm := range cohPerms {
		t.Run("cohorts_"+name, func(t *testing.T) {
			ad, err := capadapter.NewAdapter(cfg, nil, nil, nil, perm)
			if err != nil {
				t.Fatal(err)
			}
			mapped, err := ad.MapBuildInput(ctx, audA)
			if err != nil {
				t.Fatal(err)
			}
			if len(mapped.Cohorts) != 1 || mapped.Cohorts[0].CohortID != "coh-agg-keep" {
				t.Fatalf("expected only coh-agg-keep after revocation precollection, got %+v", mapped.Cohorts)
			}
			snap, err := ad.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			items, _, _, err := snap.NextPage(ctx, "", 16)
			if err != nil {
				t.Fatal(err)
			}
			wire := string(items[0])
			if strings.Contains(wire, "revoked.skill") || strings.Contains(wire, "coh-agg-rev") || strings.Contains(wire, `"revoked":true`) {
				t.Fatalf("serialized snapshot leaked revoked cohort or tombstone: %s", wire)
			}
			cut := self.Cut{
				Subject: audA.SubjectID(), Partition: audA.PartitionKey(),
				ApprovedManifestDigest: self.DigestBytes([]byte("m")), MemoryPin: "mem-1",
				PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
				ConfigRef: cfgRef, AsOf: now, SourcePins: []self.SourcePin{snap.Pin()}, RevocationWatermark: "rev-0",
			}
			payload, err := self.NewCapabilityReducer().Reduce(ctx, cut, map[string][]json.RawMessage{
				self.CapabilitiesSourceKey: items,
			}, self.DefaultLimits())
			if err != nil {
				t.Fatalf("Reduce: %v", err)
			}
			var replayFacet self.CapabilityFacet
			if err := json.Unmarshal(payload.CanonicalJSON, &replayFacet); err != nil {
				t.Fatal(err)
			}
			if _, leaked := replayFacet.Entry("revoked.skill"); leaked {
				t.Fatal("replayed cohort facet leaked revoked.skill")
			}
			repKeep, ok := replayFacet.Entry("surviving.skill")
			if !ok {
				t.Fatal("replayed cohort facet missing surviving.skill")
			}
			dirBytes, _ := self.CanonicalJSON(directCohKeep)
			repBytes, _ := self.CanonicalJSON(repKeep)
			if string(dirBytes) != string(repBytes) {
				t.Fatalf("direct vs OpenSnapshot cohort parity mismatch:\ndirect=%s\nreplay=%s", string(dirBytes), string(repBytes))
			}
		})
	}

	// Part 3: C10 fallback RequiredComponents scrub with BOTH endpoints cap.A and cap.B visible!
	inv := capadapter.HostInventorySnapshot{
		SourceID: "host-inv", Audience: audA, ObservedAt: now, SourceAvailable: true,
		Capabilities: []capadapter.HostToolEntry{
			{
				Capability: "cap.A", ToolProfile: "tool-a", SourceAvailable: true, InventoryPresent: true,
				Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audA, EvidenceRef: &refA,
			},
			{
				Capability: "cap.B", ToolProfile: "tool-b", SourceAvailable: true, InventoryPresent: true,
				Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audA, EvidenceRef: &refB,
			},
			{
				Capability: "hidden.tool.X", ToolProfile: "hidden-prof-X", SourceAvailable: true, InventoryPresent: true,
				Available: true, HasCapacityObs: true, ObservedAt: now, Audience: audForeign,
			},
		},
		Fallbacks: []self.FallbackOption{
			{
				ID: "fb-hidden-cap", ForCapability: "cap.A", FallbackCapability: "cap.B",
				Condition: "requires hidden tool cap", Priority: 1, RequiredComponents: []string{"hidden.tool.X"},
			},
			{
				ID: "fb-hidden-prof", ForCapability: "cap.A", FallbackCapability: "cap.B",
				Condition: "requires hidden tool profile", Priority: 2, RequiredComponents: []string{"hidden-prof-X"},
			},
			{
				ID: "fb-clean", ForCapability: "cap.A", FallbackCapability: "cap.B",
				Condition: "clean visible fallback", Priority: 3, RequiredComponents: []string{"cap.B"},
			},
		},
	}
	adFB, err := capadapter.NewAdapter(cfg, []capadapter.HostInventorySnapshot{inv}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	mappedFB, err := adFB.MapBuildInput(ctx, audA)
	if err != nil {
		t.Fatal(err)
	}
	if len(mappedFB.Fallbacks) != 1 || mappedFB.Fallbacks[0].ID != "fb-clean" {
		t.Fatalf("expected only fb-clean after RequiredComponents scrub, got %+v", mappedFB.Fallbacks)
	}
	snapFB, err := adFB.OpenSnapshot(ctx, audA, self.CapabilitiesSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer snapFB.Close()
	fbItems, _, _, err := snapFB.NextPage(ctx, "", 16)
	if err != nil {
		t.Fatal(err)
	}
	fbWire := string(fbItems[0])
	for _, hidden := range []string{"hidden.tool.X", "hidden-prof-X", "fb-hidden-cap", "fb-hidden-prof"} {
		if strings.Contains(fbWire, hidden) {
			t.Fatalf("serialized snapshot leaked hidden RequiredComponent token %q: %s", hidden, fbWire)
		}
	}
}
