package readingpolicy_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"

	"github.com/WillBeebe/ada/self/internal/readingpolicy"
)

func TestFariSourceDigestLock(t *testing.T) {
	raw, err := os.ReadFile("reading.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if got != readingpolicy.FariSourceDigest {
		t.Fatalf("reading.fari digest %s != locked %s; run go generate ./self/internal/readingpolicy", got, readingpolicy.FariSourceDigest)
	}
	if readingpolicy.FariModule != "readingpolicy" || readingpolicy.FariEdition != "fari 5" || readingpolicy.FariTarget != "go_lib" {
		t.Fatalf("unexpected Fari metadata: module=%q edition=%q target=%q",
			readingpolicy.FariModule, readingpolicy.FariEdition, readingpolicy.FariTarget)
	}
}

func TestEvaluateProfileParityAndTasklessNeverExpands(t *testing.T) {
	cases := []struct {
		profile    string
		hasTask    bool
		wantAllow  bool
		wantTarget uint32
		wantFilter bool
		wantScope  string
		wantDiag   string
	}{
		{"identity", false, true, 500, false, "exact_taskless", ""},
		{"identity", true, true, 500, false, "exact_task", ""},
		{"wake", false, true, 1500, false, "exact_taskless", ""},
		{"wake", true, true, 1500, false, "exact_task", ""},
		{"task", false, false, 2000, false, "exact_task", "unavailable"},
		{"task", true, true, 2000, false, "exact_task", ""},
		{"relationship", false, true, 1000, false, "exact_taskless", ""},
		{"relationship", true, true, 1000, false, "exact_task", ""},
		{"reflection", false, true, 0, false, "exact_taskless", ""},
		{"investigation", false, true, 0, true, "exact_taskless", ""},
		{"investigation", true, true, 0, true, "exact_task", ""},
		{"unknown", true, false, 0, false, "invalid", "incompatible"},
		{"", false, false, 0, false, "invalid", "incompatible"},
	}
	for _, tc := range cases {
		dec, err := readingpolicy.TryEvaluateProfile(tc.profile, tc.hasTask)
		if err != nil {
			t.Fatalf("TryEvaluateProfile(%q, %v): %v", tc.profile, tc.hasTask, err)
		}
		if dec.ExpandsAllTasks {
			t.Fatalf("profile %q hasTask=%v unexpectedly expanded all tasks", tc.profile, tc.hasTask)
		}
		if dec.Allowed != tc.wantAllow || dec.InitialTokenTarget != tc.wantTarget ||
			dec.AllowsClaimFilter != tc.wantFilter || dec.TaskScope != tc.wantScope || dec.Diagnostic != tc.wantDiag {
			t.Fatalf("TryEvaluateProfile(%q, %v) = %+v, want allow=%v target=%d filter=%v scope=%q diag=%q",
				tc.profile, tc.hasTask, dec, tc.wantAllow, tc.wantTarget, tc.wantFilter, tc.wantScope, tc.wantDiag)
		}
	}
}

func TestClassifyItemOrderMandatoryBeforeOptional(t *testing.T) {
	profiles := []string{"identity", "wake", "task", "relationship", "reflection", "investigation"}
	for _, p := range profiles {
		for _, k := range []string{"veto", "hold", "duty", "operation_uncertain", "subject_identity", "incarnation", "config_change"} {
			dec, err := readingpolicy.TryClassifyItemOrder(p, "operations", k)
			if err != nil || !dec.Included || !dec.Mandatory || dec.OrderBucket >= 100 {
				t.Fatalf("profile=%q kind=%q got %+v err=%v", p, k, dec, err)
			}
		}
	}
	// Unknown profile/kind drops cleanly.
	if dec, err := readingpolicy.TryClassifyItemOrder("bogus", "operations", "veto"); err != nil || dec.Included {
		t.Fatalf("bogus profile included: %+v err=%v", dec, err)
	}
	if dec, err := readingpolicy.TryClassifyItemOrder("wake", "knowledge", "mystery"); err != nil || dec.Included {
		t.Fatalf("unknown kind included: %+v err=%v", dec, err)
	}
	// Charter mandatory in identity, optional in wake, dropped in investigation.
	if d, _ := readingpolicy.TryClassifyItemOrder("identity", "identity", "charter"); !d.Mandatory {
		t.Fatalf("charter must be mandatory in identity: %+v", d)
	}
	if d, _ := readingpolicy.TryClassifyItemOrder("wake", "identity", "charter"); !d.Included || d.Mandatory {
		t.Fatalf("charter must be optional in wake: %+v", d)
	}
	if d, _ := readingpolicy.TryClassifyItemOrder("investigation", "identity", "charter"); d.Included {
		t.Fatalf("charter should be dropped in investigation: %+v", d)
	}
	// Development only included when facet is development.
	if d, _ := readingpolicy.TryClassifyItemOrder("reflection", "knowledge", "development"); d.Included {
		t.Fatalf("development in wrong facet should be dropped: %+v", d)
	}
	if d, _ := readingpolicy.TryClassifyItemOrder("reflection", "development", "development"); !d.Included || d.Mandatory {
		t.Fatalf("development in development facet should be optional: %+v", d)
	}
}

func TestAdmitBudgetAndCachePolicy(t *testing.T) {
	base := readingpolicy.BudgetInput{
		SerializedBytes: 100, MaxBytes: 100, ItemCount: 2, MaxItems: 2,
		TokenCount: 25, MaxTokens: 25, EnforceTokens: true,
		RefCount: 4, MaxReferences: 4, EnforceReferences: true,
	}
	for _, mandatory := range []bool{true, false} {
		in := base
		in.IsMandatory = mandatory
		if d, err := readingpolicy.TryAdmitBudget(in); err != nil || !d.Admit || d.RejectReading || d.TruncatedOptional {
			t.Fatalf("exact boundary mandatory=%v -> %+v err=%v", mandatory, d, err)
		}
		over := in
		over.SerializedBytes = 101
		d, err := readingpolicy.TryAdmitBudget(over)
		if err != nil || d.Admit || d.RejectReading != mandatory || d.TruncatedOptional == mandatory || d.Diagnostic != "budget_exceeded" {
			t.Fatalf("overflow mandatory=%v -> %+v err=%v", mandatory, d, err)
		}
	}
	// No invalidation source disables caching even when requested.
	if d, err := readingpolicy.TryCheckCachePolicy(readingpolicy.CachePolicyInput{
		HasInvalidationSource: false, CacheRequested: true, EpochMatches: true, WatermarkMatches: true,
	}); err != nil || d.AllowCache || d.AllowHit || !d.ClearCache {
		t.Fatalf("cache allowed without invalidation source: %+v err=%v", d, err)
	}
	if d, err := readingpolicy.TryCheckCachePolicy(readingpolicy.CachePolicyInput{
		HasInvalidationSource: true, CacheRequested: true, EpochMatches: true, WatermarkMatches: true,
	}); err != nil || !d.AllowCache || !d.AllowHit || d.ClearCache {
		t.Fatalf("valid cache hit denied: %+v err=%v", d, err)
	}
	if d, err := readingpolicy.TryCheckCachePolicy(readingpolicy.CachePolicyInput{
		HasInvalidationSource: true, CacheRequested: true, EpochMatches: false, WatermarkMatches: true,
	}); err != nil || d.AllowHit || !d.ClearCache {
		t.Fatalf("stale epoch hit allowed: %+v err=%v", d, err)
	}
}

func TestAdmitOutputAndReceiptPair(t *testing.T) {
	okIn := readingpolicy.AdmissionInput{
		BindingValid: true, AudienceMatches: true, ProfileMatches: true,
		GenerationMatches: true, MemoryPinMatches: true, PolicyMatches: true,
		DisclosureMatches: true, ConfigMatches: true, HostRevMatches: true,
		LedgerCheckpointMatches: true, LedgerIsolated: true, EpochMatches: true,
		WatermarkKnown: true, WatermarkMatches: true, EnvelopeValid: true,
		ChunkIndex: 0, MandatoryCompleteInChunk: true,
	}
	if d, err := readingpolicy.TryAdmitOutput(okIn); err != nil || !d.Admit {
		t.Fatalf("valid admission denied: %+v err=%v", d, err)
	}
	badCases := []struct {
		name         string
		mut          func(*readingpolicy.AdmissionInput)
		wantDiag     string
		wantCollapse bool
		wantRebuild  bool
	}{
		{"invalid_binding", func(i *readingpolicy.AdmissionInput) { i.BindingValid = false }, "incompatible", false, false},
		{"audience_mismatch", func(i *readingpolicy.AdmissionInput) { i.AudienceMatches = false }, "unavailable", true, false},
		{"ledger_not_isolated", func(i *readingpolicy.AdmissionInput) { i.LedgerIsolated = false }, "unavailable", true, false},
		{"revocation_uncertain", func(i *readingpolicy.AdmissionInput) { i.RevocationUncertain = true }, "outcome_uncertain", false, false},
		{"watermark_unknown", func(i *readingpolicy.AdmissionInput) { i.WatermarkKnown = false }, "outcome_uncertain", false, false},
		{"quarantined", func(i *readingpolicy.AdmissionInput) { i.Quarantined = true }, "outcome_uncertain", false, false},
		{"epoch_drift", func(i *readingpolicy.AdmissionInput) { i.EpochMatches = false }, "pin_changed", false, true},
		{"revoked", func(i *readingpolicy.AdmissionInput) { i.Revoked = true }, "pin_changed", false, true},
		{"expired", func(i *readingpolicy.AdmissionInput) { i.Expired = true }, "pin_changed", false, true},
		{"checkpoint_drift", func(i *readingpolicy.AdmissionInput) { i.LedgerCheckpointMatches = false }, "pin_changed", false, true},
		{"partial_mandatory_chunk", func(i *readingpolicy.AdmissionInput) { i.MandatoryCompleteInChunk = false }, "budget_exceeded", false, false},
	}
	for _, tc := range badCases {
		in := okIn
		tc.mut(&in)
		d, err := readingpolicy.TryAdmitOutput(in)
		if err != nil || d.Admit || d.Diagnostic != tc.wantDiag || d.CollapseNotVisible != tc.wantCollapse || d.RebuildRequired != tc.wantRebuild {
			t.Fatalf("%s -> %+v err=%v", tc.name, d, err)
		}
	}
	// Chunk 1 does not require mandatory_complete_in_chunk.
	ch1 := okIn
	ch1.ChunkIndex = 1
	ch1.MandatoryCompleteInChunk = false
	if d, err := readingpolicy.TryAdmitOutput(ch1); err != nil || !d.Admit {
		t.Fatalf("chunk 1 denied: %+v err=%v", d, err)
	}

	// Receipt pair: out of scope beats same_ref; delivery cannot equal review.
	if d, err := readingpolicy.TryEvaluateReceiptPair(readingpolicy.ReceiptCheckInput{
		HasDelivery: true, DeliveryKindOk: true, DeliveryScopeOk: false,
		HasReview: true, ReviewKindOk: true, ReviewScopeOk: true, SameRef: true,
	}); err != nil || d.Valid || !d.CollapseNotVisible || d.Diagnostic != "unavailable" {
		t.Fatalf("out-of-scope receipt not collapsed: %+v err=%v", d, err)
	}
	if d, err := readingpolicy.TryEvaluateReceiptPair(readingpolicy.ReceiptCheckInput{
		HasDelivery: true, DeliveryKindOk: true, DeliveryScopeOk: true, DeliveryMatchesTarget: true,
		HasReview: true, ReviewKindOk: true, ReviewScopeOk: true, ReviewMatchesTarget: true, SameRef: true,
	}); err != nil || d.Valid || d.Diagnostic != "conflict" {
		t.Fatalf("same_ref receipt not rejected: %+v err=%v", d, err)
	}
	if d, err := readingpolicy.TryEvaluateReceiptPair(readingpolicy.ReceiptCheckInput{
		HasDelivery: true, DeliveryKindOk: true, DeliveryScopeOk: true, DeliveryMatchesTarget: false,
		HasReview: false,
	}); err != nil || !d.Valid || d.DeliveryStatus != "unknown" || d.ReviewStatus != "unknown" {
		t.Fatalf("stale delivery receipt -> %+v err=%v", d, err)
	}
}
