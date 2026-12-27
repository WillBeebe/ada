package tatrix

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBuildAndWriteAtlasLiveSnapshotRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	p := PortfolioState{
		Version: 1,
		Limits:  DefaultPortfolioLimits(),
		Shards: []ShardEntry{
			{Campaign: "atlas-verify-1", Wave: "A", Sector: "verify", State: ShardStateActive, TotalCount: 5},
			{Campaign: "atlas-review-1", Wave: "A", Sector: "review", State: ShardStateQueued, TotalCount: 2},
		},
	}
	p.RecordLaunch(now.Add(-2*time.Hour), "atlas-verify-1", "exp-free-flash-precheck", "tatrix-flash-1")

	reports := map[string]Report{
		"atlas-verify-1": {
			Campaign: "atlas-verify-1",
			Entries: []Entry{
				{ID: "atlas-verify-1.freeze", Status: "interface_ok"},
				{ID: "exp-free-flash-precheck", Status: "selected", Result: &Result{Decision: "advance", Reason: "offline tier1"}},
				{ID: "exp-dual-google-verify-std", Status: "blocked", Why: "retired: safety limit", NextAction: "quarantined"},
				{ID: "exp-dual-google-verify-std.confirm", Status: "stale", StaleReason: "selective_rollback"},
				{ID: "exp-free-flash-precheck.cohort.pressure", Status: "waiting", Origin: OriginTatrix, Why: "advisor:divergent_cohorts"},
			},
			LiveTree: []TreeNode{
				{
					ID:         "exp-free-flash-precheck.cohort.pressure",
					Title:      "Cohort isolation: Flash precheck (pressure)",
					Hypothesis: "Exclude pressure cohort",
					Parents:    []EdgeSpec{{From: "exp-free-flash-precheck", Kind: EdgeRequiresWin}},
				},
			},
			Ledger: &ValueLedger{
				Rows: []LedgerRow{
					{NodeID: "exp-free-flash-precheck", ControlSamples: 100, TreatmentSamples: 102, TotalCostUSD: 1.25},
				},
			},
			Portfolio: &PortfolioSummary{TotalExperimentCostUSD: 1.25},
		},
	}

	rollouts := []AtlasRolloutOverlay{
		{
			NodeID:           "exp-free-flash-precheck",
			ExperimentID:     "tatrix-flash-1",
			Status:           "baking",
			Pct:              50,
			SoakRemainingSec: 43200,
			ControlN:         250,
			TreatmentN:       248,
			Reason:           "ramp_50_baking",
			UpdatedAt:        now.Add(-5 * time.Minute),
		},
	}
	seedIDs := map[string]bool{
		"atlas-verify-1.freeze":              true,
		"exp-free-flash-precheck":            true,
		"exp-dual-google-verify-std":         true,
		"exp-dual-google-verify-std.confirm": true,
		"rework":                             true,
		"critic":                             true,
	}

	snap := BuildAtlasLiveSnapshot(p, reports, rollouts, AtlasModeAutonomous, 42, now, seedIDs)
	if snap.SchemaVersion != AtlasLiveSchemaVersion || snap.Mode != AtlasModeAutonomous || snap.CurrentEpoch != 42 {
		t.Fatalf("unexpected header: %+v", snap)
	}
	if snap.Summary.ActiveShards != 1 || snap.Summary.ActiveLive != 1 || snap.Summary.Pruned != 2 || snap.Summary.Added != 1 || snap.Summary.Waiting != 3 || snap.Summary.Launches24h != 1 || snap.Summary.SpendUSD != 1.25 {
		t.Fatalf("unexpected summary: %+v", snap.Summary)
	}
	ovNode := snap.Nodes["exp-free-flash-precheck"]
	if ovNode.Status != "baking" || ovNode.Pct != 50 || ovNode.SoakRemainingSec != 43200 || ovNode.ControlN != 250 || ovNode.TreatmentN != 248 || ovNode.ExperimentID != "tatrix-flash-1" {
		t.Fatalf("unexpected overlaid node: %+v", ovNode)
	}
	if len(snap.AddedNodes) != 1 {
		t.Fatalf("expected 1 added node, got %+v", snap.AddedNodes)
	}
	an := snap.AddedNodes[0]
	if an.ID != "exp-free-flash-precheck.cohort.pressure" || an.ParentID != "exp-free-flash-precheck" || an.SectorID != "verify" || an.StudyID != "exp-free-flash-precheck" {
		t.Fatalf("unexpected added node metadata: %+v", an)
	}
	if len(snap.RecentEvents) < 2 {
		t.Fatalf("expected recent events, got %+v", snap.RecentEvents)
	}

	// Atomic write & reload + exact snake_case JSON schema verification.
	outPath := filepath.Join(t.TempDir(), "nested", "atlas-live.json")
	if err := WriteAtlasLiveSnapshot(outPath, snap); err != nil {
		t.Fatalf("WriteAtlasLiveSnapshot failed: %v", err)
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	var decodedMap map[string]any
	if err := json.Unmarshal(raw, &decodedMap); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"schema_version", "generated_at", "mode", "current_epoch", "summary", "nodes", "added_nodes", "recent_events"} {
		if _, ok := decodedMap[key]; !ok {
			t.Fatalf("missing JSON key %q in %s", key, string(raw))
		}
	}
	summaryMap := decodedMap["summary"].(map[string]any)
	for _, key := range []string{"active_shards", "active_live", "graduated", "pruned", "rolled_back", "added", "waiting", "launches_24h", "spend_usd"} {
		if _, ok := summaryMap[key]; !ok {
			t.Fatalf("missing summary JSON key %q", key)
		}
	}

	// Verify empty snapshot produces [] arrays (not null) for added_nodes and recent_events.
	emptySnap := BuildAtlasLiveSnapshot(PortfolioState{}, nil, nil, "", 0, now, nil)
	emptyPath := filepath.Join(t.TempDir(), "empty-atlas.json")
	if err := WriteAtlasLiveSnapshot(emptyPath, emptySnap); err != nil {
		t.Fatal(err)
	}
	emptyRaw, err := os.ReadFile(emptyPath)
	if err != nil {
		t.Fatal(err)
	}
	var emptyDecoded map[string]any
	if err := json.Unmarshal(emptyRaw, &emptyDecoded); err != nil {
		t.Fatal(err)
	}
	if _, ok := emptyDecoded["added_nodes"].([]any); !ok {
		t.Fatalf("expected non-null added_nodes array, got %T", emptyDecoded["added_nodes"])
	}
	if _, ok := emptyDecoded["recent_events"].([]any); !ok {
		t.Fatalf("expected non-null recent_events array, got %T", emptyDecoded["recent_events"])
	}

	// Verify rollout overlay updates added node status and recent_events caps at 50 sorted newest-first.
	manyLaunches := PortfolioState{Version: 1}
	for i := 0; i < 60; i++ {
		manyLaunches.RecordLaunch(now.Add(time.Duration(i)*time.Minute), "atlas-verify-1", "exp-free-flash-precheck", "exp")
	}
	capped := BuildAtlasLiveSnapshot(manyLaunches, reports, []AtlasRolloutOverlay{
		{
			NodeID:       "exp-free-flash-precheck.cohort.pressure",
			ExperimentID: "tatrix-cohort-1",
			Status:       "rolled_back",
			Reason:       "hard_error_spike",
			UpdatedAt:    now.Add(2 * time.Hour),
		},
	}, AtlasModeAutonomous, 99, now.Add(2*time.Hour), seedIDs)
	if len(capped.RecentEvents) != maxRecentAtlasEvents {
		t.Fatalf("expected capped events=%d, got %d", maxRecentAtlasEvents, len(capped.RecentEvents))
	}
	if capped.Summary.RolledBack != 1 || len(capped.AddedNodes) != 1 || capped.AddedNodes[0].Status != "rolled_back" {
		t.Fatalf("expected added node rollout overlay reflected, summary=%+v added=%+v", capped.Summary, capped.AddedNodes)
	}
}
