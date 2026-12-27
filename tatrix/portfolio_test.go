package tatrix

import (
	"archive/zip"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func makeSeedGraph(campaign string, nodeIDs ...string) Graph {
	pol := DefaultStandingAuthorization("atlas-draft")
	pol.AllowOffline = false
	pol.AllowCanary = false
	pol.AllowProduction = false
	pol.AllowRollback = false
	pol.DataPermitted = false
	pol.SharedSpendCeilingMillicents = 1
	pol.SharedConcurrencyCeiling = 1
	nodes := make([]Node, 0, len(nodeIDs))
	for i, id := range nodeIDs {
		n := Node{
			ID:                     id,
			Title:                  "Title " + id,
			Hypothesis:             "Hypothesis for " + id,
			Comparator:             "baseline",
			PrimaryMetric:          "wtu_consumed_est",
			ExposureWindow:         "24h",
			StoppingRule:           "sprt",
			ExpectedCostMillicents: 1,
			RollbackPath:           "restore-control",
			Target:                 TargetOffline,
			Kind:                   "experiment",
		}
		if i > 0 {
			n.After = []string{nodeIDs[0]}
		}
		nodes = append(nodes, n)
	}
	return Graph{
		Campaign: campaign,
		Policy:   &pol,
		Nodes:    nodes,
	}
}

func writeTestSeedDirAndZip(t *testing.T, graphs []Graph) (dirPath, zipPath string) {
	t.Helper()
	dirPath = filepath.Join(t.TempDir(), "seed-dir")
	if err := os.MkdirAll(dirPath, 0700); err != nil {
		t.Fatal(err)
	}
	zipPath = filepath.Join(t.TempDir(), "seed.zip")
	zf, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(zf)
	for _, g := range graphs {
		raw, err := json.MarshalIndent(g, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dirPath, g.Campaign+".json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		w, err := zw.Create(g.Campaign + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zf.Close(); err != nil {
		t.Fatal(err)
	}
	return dirPath, zipPath
}

func TestPortfolioSeedWaveOrderingAndZipDirParity(t *testing.T) {
	// Deliberately provide shards out of wave order.
	graphs := []Graph{
		makeSeedGraph("atlas-frontier-2", "research"),
		makeSeedGraph("atlas-tools-1", "select"),
		makeSeedGraph("atlas-context-1", "context"),
		makeSeedGraph("atlas-continuity-1", "continuity"),
		makeSeedGraph("atlas-verify-2", "quorum", "quorum.confirm"),
		makeSeedGraph("atlas-verify-1", "exp-free-flash-precheck", "exp-dual-google-verify-std"),
		makeSeedGraph("atlas-review-1", "rework", "critic"),
		makeSeedGraph("atlas-topology-1", "topology"),
	}
	seedDir, seedZip := writeTestSeedDirAndZip(t, graphs)
	now := time.Date(2026, 12, 26, 6, 0, 0, 0, time.UTC)

	dirRoot := filepath.Join(t.TempDir(), "portfolio-dir")
	zipRoot := filepath.Join(t.TempDir(), "portfolio-zip")

	stDir, err := SeedPortfolio(dirRoot, seedDir, PortfolioLimits{}, nil, now)
	if err != nil {
		t.Fatalf("SeedPortfolio dir failed: %v", err)
	}
	stZip, err := SeedPortfolio(zipRoot, seedZip, PortfolioLimits{}, nil, now)
	if err != nil {
		t.Fatalf("SeedPortfolio zip failed: %v", err)
	}

	if stDir.SeedDigest == "" || stDir.SeedDigest != stZip.SeedDigest {
		t.Fatalf("SeedDigest mismatch: dir=%q zip=%q", stDir.SeedDigest, stZip.SeedDigest)
	}
	if stDir.TotalSeedNodes != 11 || stZip.TotalSeedNodes != 11 {
		t.Fatalf("unexpected TotalSeedNodes: dir=%d zip=%d", stDir.TotalSeedNodes, stZip.TotalSeedNodes)
	}
	wantOrder := []string{
		"atlas-verify-1",
		"atlas-verify-2",
		"atlas-review-1",
		"atlas-continuity-1",
		"atlas-context-1",
		"atlas-topology-1",
		"atlas-tools-1",
		"atlas-frontier-2",
	}
	var gotDirOrder, gotZipOrder []string
	for _, s := range stDir.Shards {
		gotDirOrder = append(gotDirOrder, s.Campaign)
		if _, err := os.Stat(s.File); err != nil {
			t.Fatalf("missing extracted shard %s: %v", s.File, err)
		}
	}
	for _, s := range stZip.Shards {
		gotZipOrder = append(gotZipOrder, s.Campaign)
		if _, err := os.Stat(s.File); err != nil {
			t.Fatalf("missing extracted zip shard %s: %v", s.File, err)
		}
	}
	if !slices.Equal(gotDirOrder, wantOrder) || !slices.Equal(gotZipOrder, wantOrder) {
		t.Fatalf("wave order mismatch:\ndir=%v\nzip=%v\nwant=%v", gotDirOrder, gotZipOrder, wantOrder)
	}

	// Verify defaults applied cleanly and round-trip matches.
	if stZip.Limits != DefaultPortfolioLimits() {
		t.Fatalf("unexpected limits: %+v", stZip.Limits)
	}
	loaded, err := LoadPortfolio(zipRoot)
	if err != nil {
		t.Fatalf("LoadPortfolio failed: %v", err)
	}
	if loaded.SeedDigest != stZip.SeedDigest || len(loaded.Shards) != len(wantOrder) {
		t.Fatalf("round-trip mismatch: %+v", loaded)
	}

	// Verify DefaultNectereFlagBindings entries.
	bindings := DefaultNectereFlagBindings()
	if b, ok := bindings["exp-free-flash-precheck"]; !ok || !b.Enabled || b.FlagKey != "flash_precheck_witness" || b.Runner != RunnerLiveFlag {
		t.Fatalf("unexpected exp-free-flash-precheck binding: %+v ok=%v", b, ok)
	}
	if b, ok := bindings["exp-dual-google-verify-std"]; !ok || b.Enabled || b.FlagKey != "dual_google_verify_std" || b.Runner != RunnerLiveFlag {
		t.Fatalf("unexpected exp-dual-google-verify-std binding: %+v ok=%v", b, ok)
	}
	for _, id := range []string{"depth", "starter", "rework", "critic", "context", "inquiry", "consilium"} {
		b, ok := bindings[id]
		if !ok || !b.Enabled || b.Runner != RunnerOfflineReplay {
			t.Fatalf("unexpected offline_replay binding for %s: %+v ok=%v", id, b, ok)
		}
	}
}

func TestPortfolio24hCadenceConcurrencyCapAndNextReady(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	st := PortfolioState{
		Version: 1,
		Limits:  DefaultPortfolioLimits(), // MaxActiveShards=2, MaxConcurrentLive=2, MaxLaunchesPer24h=1
		Shards: []ShardEntry{
			{Campaign: "atlas-verify-1", Wave: "A", Sector: "verify", State: ShardStateQueued, TotalCount: 3},
			{Campaign: "atlas-verify-2", Wave: "A", Sector: "verify", State: ShardStateQueued, TotalCount: 2},
			{Campaign: "atlas-review-1", Wave: "A", Sector: "review", State: ShardStateQueued, TotalCount: 2},
			{Campaign: "atlas-tools-1", Wave: "D", Sector: "tools", State: ShardStateQueued, TotalCount: 2},
		},
	}

	// NextReadyShards respects MaxActiveShards=2.
	ready := st.NextReadyShards(10)
	if !slices.Equal(ready, []int{0, 1}) {
		t.Fatalf("expected [0 1], got %v", ready)
	}

	// Concurrency cap: activeLive=2 blocks launch even with 0 recent launches.
	if ok, reason := st.CanLaunchLive(now, 2); ok || reason == "" {
		t.Fatalf("expected concurrency cap rejection, got ok=%v reason=%q", ok, reason)
	}
	if ok, reason := st.CanLaunchLive(now, 1); !ok {
		t.Fatalf("expected launch allowed at activeLive=1, got %q", reason)
	}

	// Record an old launch (>7d) and a fresh launch at now.
	st.RecentLaunches = append(st.RecentLaunches, LaunchRecord{
		Timestamp:    now.Add(-8 * 24 * time.Hour),
		Campaign:     "atlas-old-1",
		NodeID:       "old",
		ExperimentID: "exp-old",
	})
	st.RecordLaunch(now, "atlas-verify-1", "exp-free-flash-precheck", "tatrix-flash-1")
	if len(st.RecentLaunches) != 1 {
		t.Fatalf("expected >7d launch pruned, got %d records", len(st.RecentLaunches))
	}
	if st.Shards[0].State != ShardStateActive || !slices.Equal(st.Shards[0].ActiveNodeIDs, []string{"exp-free-flash-precheck"}) {
		t.Fatalf("shard not activated by RecordLaunch: %+v", st.Shards[0])
	}

	// 23h59m later: still blocked by 24h launch cadence.
	if n := st.LaunchesInLast24h(now.Add(23*time.Hour + 59*time.Minute)); n != 1 {
		t.Fatalf("expected 1 launch in last 24h at 23h59m, got %d", n)
	}
	if ok, _ := st.CanLaunchLive(now.Add(23*time.Hour+59*time.Minute), 1); ok {
		t.Fatal("expected launch blocked at 23h59m")
	}

	// Exactly 24h later: allowed again.
	if n := st.LaunchesInLast24h(now.Add(24 * time.Hour)); n != 0 {
		t.Fatalf("expected 0 launches in last 24h at 24h, got %d", n)
	}
	if ok, reason := st.CanLaunchLive(now.Add(24*time.Hour), 1); !ok {
		t.Fatalf("expected launch allowed at 24h, got %q", reason)
	}

	// With 1 active shard, NextReadyShards returns only 1 more queued shard.
	ready = st.NextReadyShards(5)
	if !slices.Equal(ready, []int{1}) {
		t.Fatalf("expected [1] with 1 active shard, got %v", ready)
	}
	// Mark shard 1 active too -> NextReadyShards returns empty.
	st.Shards[1].State = ShardStateActive
	if got := st.NextReadyShards(5); len(got) != 0 {
		t.Fatalf("expected empty NextReadyShards at MaxActiveShards, got %v", got)
	}

	// RefreshShardSummary transitions active -> completed and opens next slot.
	st.RefreshShardSummary(0, Report{
		Campaign: "atlas-verify-1",
		Entries: []Entry{
			{ID: "a", Status: "interface_ok"},
			{ID: "b", Status: "selected"},
			{ID: "c", Status: "stale"},
		},
	})
	if st.Shards[0].State != ShardStateCompleted || st.Shards[0].CompletedCount != 2 || st.Shards[0].PrunedCount != 1 {
		t.Fatalf("unexpected refreshed summary: %+v", st.Shards[0])
	}
	ready = st.NextReadyShards(5)
	if !slices.Equal(ready, []int{2}) {
		t.Fatalf("expected [2] after shard 0 completed, got %v", ready)
	}

	// SavePortfolio atomic round-trip and verify no leftover temp files.
	root := t.TempDir()
	if err := SavePortfolio(root, st); err != nil {
		t.Fatalf("SavePortfolio failed: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != portfolioFileName {
		t.Fatalf("unexpected files in portfolio dir: %v", entries)
	}
}

func TestPortfolioAll16SectorsWaveOrderAndSeedRejections(t *testing.T) {
	allSectors := []string{
		"verify", "review", "observability", "continuity",
		"reason", "memory", "context", "routing",
		"topology", "schedule", "mesh", "council",
		"tools", "planning", "resources", "frontier",
	}
	var graphs []Graph
	for i := len(allSectors) - 1; i >= 0; i-- {
		sec := allSectors[i]
		graphs = append(graphs, makeSeedGraph("atlas-"+sec+"-1", sec+"-node"))
	}
	seedDir, _ := writeTestSeedDirAndZip(t, graphs)
	st, err := SeedPortfolio(filepath.Join(t.TempDir(), "all16"), seedDir, PortfolioLimits{}, nil, time.Now().UTC())
	if err != nil {
		t.Fatalf("SeedPortfolio all16 failed: %v", err)
	}
	if len(st.Shards) != 16 {
		t.Fatalf("expected 16 shards, got %d", len(st.Shards))
	}
	for i, sec := range allSectors {
		if st.Shards[i].Sector != sec {
			t.Fatalf("index %d: got sector %q want %q", i, st.Shards[i].Sector, sec)
		}
	}

	// Reject quarantined treatment, cycle, and empty directory.
	badQuarantine := makeSeedGraph("atlas-verify-9", "A3")
	qDir, _ := writeTestSeedDirAndZip(t, []Graph{badQuarantine})
	if _, err := SeedPortfolio(filepath.Join(t.TempDir(), "badq"), qDir, PortfolioLimits{}, nil, time.Now().UTC()); err == nil {
		t.Fatal("expected quarantined seed graph to fail")
	}
	badCycle := Graph{
		Campaign: "atlas-verify-8",
		Nodes: []Node{
			{ID: "a", After: []string{"b"}},
			{ID: "b", After: []string{"a"}},
		},
	}
	cDir, _ := writeTestSeedDirAndZip(t, []Graph{badCycle})
	if _, err := SeedPortfolio(filepath.Join(t.TempDir(), "badc"), cDir, PortfolioLimits{}, nil, time.Now().UTC()); err == nil {
		t.Fatal("expected cyclic seed graph to fail")
	}
	emptyDir := t.TempDir()
	if _, err := SeedPortfolio(filepath.Join(t.TempDir(), "bade"), emptyDir, PortfolioLimits{}, nil, time.Now().UTC()); err == nil {
		t.Fatal("expected empty seed dir to fail")
	}
}
