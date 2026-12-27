package tatrix

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	ShardStateQueued    = "queued"
	ShardStateActive    = "active"
	ShardStateCompleted = "completed"
	ShardStatePruned    = "pruned"
	ShardStatePaused    = "paused"

	RunnerLiveFlag      = "live_flag"
	RunnerOfflineReplay = "offline_replay"
	RunnerUnbuilt       = "unbuilt"

	portfolioFileName       = "portfolio.json"
	maxSeedJSONBytes  int64 = 8 << 20
	launchRetention         = 7 * 24 * time.Hour
	launchWindow24h         = 24 * time.Hour
)

// PortfolioLimits bounds cross-shard scheduling, concurrent live/offline runs,
// daily live launches, and per-campaign spend.
type PortfolioLimits struct {
	MaxActiveShards                int    `json:"max_active_shards"`
	MaxConcurrentLive              int    `json:"max_concurrent_live"`
	MaxLaunchesPer24h              int    `json:"max_launches_per_24h"`
	MaxConcurrentOffline           int    `json:"max_concurrent_offline"`
	CampaignSpendCeilingMillicents uint64 `json:"campaign_spend_ceiling_millicents"`
}

// DefaultPortfolioLimits returns the conservative cross-shard operating limits.
func DefaultPortfolioLimits() PortfolioLimits {
	return PortfolioLimits{
		MaxActiveShards:                2,
		MaxConcurrentLive:              2,
		MaxLaunchesPer24h:              1,
		MaxConcurrentOffline:           2,
		CampaignSpendCeilingMillicents: 5_000_000,
	}
}

// ShardEntry tracks a single seeded experiment shard and its durable summary state.
type ShardEntry struct {
	Campaign           string    `json:"campaign"`
	File               string    `json:"file"`
	State              string    `json:"state"`
	StateDir           string    `json:"state_dir"`
	Wave               string    `json:"wave"`
	Sector             string    `json:"sector"`
	TotalCount         int       `json:"total_count"`
	CompletedCount     int       `json:"completed_count"`
	PrunedCount        int       `json:"pruned_count"`
	ActiveNodeIDs      []string  `json:"active_node_ids,omitempty"`
	LastLaunchAt       time.Time `json:"last_launch_at,omitempty"`
	PredecessorReceipt string    `json:"predecessor_receipt,omitempty"`
}

// LaunchRecord logs a live experiment launch for 24h cadence gating and audit.
type LaunchRecord struct {
	Timestamp    time.Time `json:"timestamp"`
	Campaign     string    `json:"campaign"`
	NodeID       string    `json:"node_id"`
	ExperimentID string    `json:"experiment_id"`
}

// FlagBinding binds an atlas node ID to its Nectere flag/layer or offline replay runner.
type FlagBinding struct {
	NodeID        string `json:"node_id"`
	FlagKey       string `json:"flag_key,omitempty"`
	Layer         string `json:"layer,omitempty"`
	LayerMode     string `json:"layer_mode,omitempty"`
	PrimaryMetric string `json:"primary_metric"`
	Runner        string `json:"runner"`
	Enabled       bool   `json:"enabled"`
}

// PortfolioState is the durable cross-shard portfolio catalog and scheduling ledger.
type PortfolioState struct {
	Version        int                    `json:"version"`
	SeedDigest     string                 `json:"seed_digest"`
	UpdatedAt      time.Time              `json:"updated_at"`
	Limits         PortfolioLimits        `json:"limits"`
	Shards         []ShardEntry           `json:"shards"`
	RecentLaunches []LaunchRecord         `json:"recent_launches,omitempty"`
	FlagBindings   map[string]FlagBinding `json:"flag_bindings,omitempty"`
	TotalSeedNodes int                    `json:"total_seed_nodes"`
}

var waveSectorOrder = map[string]struct {
	wave       string
	waveRank   int
	sectorRank int
}{
	"verify":        {wave: "A", waveRank: 0, sectorRank: 0},
	"review":        {wave: "A", waveRank: 0, sectorRank: 1},
	"observability": {wave: "A", waveRank: 0, sectorRank: 2},
	"continuity":    {wave: "A", waveRank: 0, sectorRank: 3},
	"reason":        {wave: "B", waveRank: 1, sectorRank: 0},
	"memory":        {wave: "B", waveRank: 1, sectorRank: 1},
	"context":       {wave: "B", waveRank: 1, sectorRank: 2},
	"routing":       {wave: "B", waveRank: 1, sectorRank: 3},
	"topology":      {wave: "C", waveRank: 2, sectorRank: 0},
	"schedule":      {wave: "C", waveRank: 2, sectorRank: 1},
	"mesh":          {wave: "C", waveRank: 2, sectorRank: 2},
	"council":       {wave: "C", waveRank: 2, sectorRank: 3},
	"tools":         {wave: "D", waveRank: 3, sectorRank: 0},
	"planning":      {wave: "D", waveRank: 3, sectorRank: 1},
	"resources":     {wave: "D", waveRank: 3, sectorRank: 2},
	"frontier":      {wave: "D", waveRank: 3, sectorRank: 3},
}

func waveRankForWave(wave string) int {
	switch strings.ToUpper(strings.TrimSpace(wave)) {
	case "A":
		return 0
	case "B":
		return 1
	case "C":
		return 2
	case "D":
		return 3
	default:
		return 99
	}
}

func parseCampaignWaveSector(campaign string) (wave, sector string) {
	c := strings.TrimSpace(campaign)
	if strings.HasPrefix(c, "atlas-") {
		rest := strings.TrimPrefix(c, "atlas-")
		if idx := strings.LastIndex(rest, "-"); idx > 0 {
			sector = rest[:idx]
		} else {
			sector = rest
		}
	}
	if info, ok := waveSectorOrder[sector]; ok {
		return info.wave, sector
	}
	return "", sector
}

func compareShardOrder(a, b ShardEntry) int {
	wa, sa := shardSortRanks(a)
	wb, sb := shardSortRanks(b)
	if wa != wb {
		if wa < wb {
			return -1
		}
		return 1
	}
	if sa != sb {
		if sa < sb {
			return -1
		}
		return 1
	}
	return strings.Compare(a.Campaign, b.Campaign)
}

func shardSortRanks(s ShardEntry) (waveRank, sectorRank int) {
	if info, ok := waveSectorOrder[s.Sector]; ok {
		return info.waveRank, info.sectorRank
	}
	return waveRankForWave(s.Wave), 99
}

// DefaultNectereFlagBindings returns the default pilot live flag and offline replay bindings.
func DefaultNectereFlagBindings() map[string]FlagBinding {
	return map[string]FlagBinding{
		"exp-free-flash-precheck": {
			NodeID:        "exp-free-flash-precheck",
			FlagKey:       "flash_precheck_witness",
			Layer:         "verify_staging",
			LayerMode:     "orthogonal",
			PrimaryMetric: "wtu_consumed_est",
			Runner:        RunnerLiveFlag,
			Enabled:       true,
		},
		"exp-dual-google-verify-std": {
			NodeID:        "exp-dual-google-verify-std",
			FlagKey:       "dual_google_verify_std",
			Layer:         "verification",
			LayerMode:     "exclusive",
			PrimaryMetric: "wtu_consumed_est",
			Runner:        RunnerLiveFlag,
			Enabled:       false,
		},
		"depth": {
			NodeID:        "depth",
			PrimaryMetric: "wasted_wakes",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
		"starter": {
			NodeID:        "starter",
			PrimaryMetric: "cold_log_loss",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
		"rework": {
			NodeID:        "rework",
			PrimaryMetric: "log_loss",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
		"critic": {
			NodeID:        "critic",
			PrimaryMetric: "log_loss",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
		"context": {
			NodeID:        "context",
			PrimaryMetric: "tokens_per_accepted_root",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
		"inquiry": {
			NodeID:        "inquiry",
			PrimaryMetric: "route_error_rate",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
		"consilium": {
			NodeID:        "consilium",
			PrimaryMetric: "missed_incidents",
			Runner:        RunnerOfflineReplay,
			Enabled:       true,
		},
	}
}

type loadedSeedShard struct {
	entry   ShardEntry
	raw     []byte
	rawHash string
	nodeCnt int
}

// SeedPortfolio deterministically extracts/copies campaign graphs from a ZIP or directory
// into rootDir/shards/, sorts shards by wave priority and campaign name, and writes portfolio.json atomically.
func SeedPortfolio(rootDir, seedPath string, limits PortfolioLimits, bindings map[string]FlagBinding, now time.Time) (PortfolioState, error) {
	rootDir = strings.TrimSpace(rootDir)
	seedPath = strings.TrimSpace(seedPath)
	if rootDir == "" || seedPath == "" {
		return PortfolioState{}, errors.New("tatrix: portfolio rootDir and seedPath are required")
	}
	if limits == (PortfolioLimits{}) {
		limits = DefaultPortfolioLimits()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	info, err := os.Stat(seedPath)
	if err != nil {
		return PortfolioState{}, fmt.Errorf("tatrix: stat seed path: %w", err)
	}

	var loaded []loadedSeedShard
	if info.IsDir() {
		loaded, err = readSeedDir(rootDir, seedPath)
	} else {
		loaded, err = readSeedZip(rootDir, seedPath)
	}
	if err != nil {
		return PortfolioState{}, err
	}
	if len(loaded) == 0 {
		return PortfolioState{}, fmt.Errorf("tatrix: no campaign JSON shards found in %s", seedPath)
	}

	// Reject duplicate campaign IDs before touching disk.
	seenCampaign := make(map[string]struct{}, len(loaded))
	for _, item := range loaded {
		if _, dup := seenCampaign[item.entry.Campaign]; dup {
			return PortfolioState{}, fmt.Errorf("tatrix: duplicate campaign shard %q", item.entry.Campaign)
		}
		seenCampaign[item.entry.Campaign] = struct{}{}
	}

	sort.SliceStable(loaded, func(i, j int) bool {
		return compareShardOrder(loaded[i].entry, loaded[j].entry) < 0
	})

	shardsDir := filepath.Join(rootDir, "shards")
	if err := os.MkdirAll(shardsDir, 0700); err != nil {
		return PortfolioState{}, fmt.Errorf("tatrix: create shards dir: %w", err)
	}

	digestHash := sha256.New()
	digestHash.Write([]byte("tatrix.portfolio/v1\x00"))

	shards := make([]ShardEntry, 0, len(loaded))
	totalNodes := 0
	for _, item := range loaded {
		if err := writeAtomicBytes(item.entry.File, item.raw); err != nil {
			return PortfolioState{}, fmt.Errorf("tatrix: write shard %s: %w", item.entry.Campaign, err)
		}
		fmt.Fprintf(digestHash, "%s\x00%s\n", item.entry.Campaign, item.rawHash)
		shards = append(shards, item.entry)
		totalNodes += item.nodeCnt
	}

	clonedBindings := cloneFlagBindings(bindings)
	if bindings == nil {
		clonedBindings = DefaultNectereFlagBindings()
	}

	st := PortfolioState{
		Version:        1,
		SeedDigest:     hex.EncodeToString(digestHash.Sum(nil)),
		UpdatedAt:      now,
		Limits:         limits,
		Shards:         shards,
		RecentLaunches: []LaunchRecord{},
		FlagBindings:   clonedBindings,
		TotalSeedNodes: totalNodes,
	}
	if err := SavePortfolio(rootDir, st); err != nil {
		return PortfolioState{}, err
	}
	return st, nil
}

func readSeedDir(rootDir, dir string) ([]loadedSeedShard, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("tatrix: read seed dir: %w", err)
	}
	var out []loadedSeedShard
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".json") || name == portfolioFileName {
			continue
		}
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("tatrix: open seed file %s: %w", name, err)
		}
		raw, rErr := io.ReadAll(io.LimitReader(f, maxSeedJSONBytes+1))
		cErr := f.Close()
		if rErr != nil {
			return nil, fmt.Errorf("tatrix: read seed file %s: %w", name, rErr)
		}
		if cErr != nil {
			return nil, cErr
		}
		if int64(len(raw)) > maxSeedJSONBytes {
			return nil, fmt.Errorf("tatrix: seed file %s exceeds %d bytes", name, maxSeedJSONBytes)
		}
		item, err := parseSeedGraph(rootDir, name, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func readSeedZip(rootDir, zipPath string) ([]loadedSeedShard, error) {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("tatrix: open seed zip: %w", err)
	}
	defer zr.Close()

	var out []loadedSeedShard
	for _, zf := range zr.File {
		if zf.FileInfo().IsDir() {
			continue
		}
		if !strings.HasSuffix(strings.ToLower(zf.Name), ".json") {
			continue
		}
		rc, err := zf.Open()
		if err != nil {
			return nil, fmt.Errorf("tatrix: open zip entry %s: %w", zf.Name, err)
		}
		raw, rErr := io.ReadAll(io.LimitReader(rc, maxSeedJSONBytes+1))
		cErr := rc.Close()
		if rErr != nil {
			return nil, fmt.Errorf("tatrix: read zip entry %s: %w", zf.Name, rErr)
		}
		if cErr != nil {
			return nil, cErr
		}
		if int64(len(raw)) > maxSeedJSONBytes {
			return nil, fmt.Errorf("tatrix: zip entry %s exceeds %d bytes", zf.Name, maxSeedJSONBytes)
		}
		item, err := parseSeedGraph(rootDir, zf.Name, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func parseSeedGraph(rootDir, sourceName string, raw []byte) (loadedSeedShard, error) {
	var g Graph
	if err := json.Unmarshal(raw, &g); err != nil {
		return loadedSeedShard{}, fmt.Errorf("tatrix: parse seed graph %s: %w", sourceName, err)
	}
	if _, err := g.Validate(nil); err != nil {
		return loadedSeedShard{}, fmt.Errorf("tatrix: invalid seed graph %s (%s): %w", g.Campaign, sourceName, err)
	}
	if strings.Contains(g.Campaign, "..") {
		return loadedSeedShard{}, fmt.Errorf("tatrix: invalid campaign identifier %q", g.Campaign)
	}
	wave, sector := parseCampaignWaveSector(g.Campaign)
	sum := sha256.Sum256(raw)
	return loadedSeedShard{
		entry: ShardEntry{
			Campaign:   g.Campaign,
			File:       filepath.Join(rootDir, "shards", g.Campaign+".json"),
			State:      ShardStateQueued,
			StateDir:   filepath.Join(rootDir, "states", g.Campaign),
			Wave:       wave,
			Sector:     sector,
			TotalCount: len(g.Nodes),
		},
		raw:     raw,
		rawHash: hex.EncodeToString(sum[:]),
		nodeCnt: len(g.Nodes),
	}, nil
}

func cloneFlagBindings(in map[string]FlagBinding) map[string]FlagBinding {
	if in == nil {
		return nil
	}
	out := make(map[string]FlagBinding, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func writeAtomicBytes(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".tatrix-shard-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// LoadPortfolio loads portfolio.json from rootDir.
func LoadPortfolio(rootDir string) (PortfolioState, error) {
	rootDir = strings.TrimSpace(rootDir)
	if rootDir == "" {
		return PortfolioState{}, errors.New("tatrix: portfolio rootDir is required")
	}
	b, err := os.ReadFile(filepath.Join(rootDir, portfolioFileName))
	if err != nil {
		return PortfolioState{}, fmt.Errorf("tatrix: read portfolio: %w", err)
	}
	var st PortfolioState
	if err := json.Unmarshal(b, &st); err != nil {
		return PortfolioState{}, fmt.Errorf("tatrix: decode portfolio: %w", err)
	}
	if st.FlagBindings == nil {
		st.FlagBindings = map[string]FlagBinding{}
	}
	return st, nil
}

// SavePortfolio persists st atomically (temp+sync+rename+dir-sync) to rootDir/portfolio.json.
func SavePortfolio(rootDir string, st PortfolioState) error {
	rootDir = strings.TrimSpace(rootDir)
	if rootDir == "" {
		return errors.New("tatrix: portfolio rootDir is required")
	}
	if err := os.MkdirAll(rootDir, 0700); err != nil {
		return fmt.Errorf("tatrix: create portfolio dir: %w", err)
	}
	if st.Version == 0 {
		st.Version = 1
	}
	return save(filepath.Join(rootDir, portfolioFileName), st)
}

// LaunchesInLast24h counts live launches within the rolling 24-hour window ending at now.
func (p PortfolioState) LaunchesInLast24h(now time.Time) int {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	cutoff := now.Add(-launchWindow24h)
	count := 0
	for _, rec := range p.RecentLaunches {
		if rec.Timestamp.After(cutoff) {
			count++
		}
	}
	return count
}

// CanLaunchLive evaluates cross-shard concurrency and 24h launch cadence caps.
func (p PortfolioState) CanLaunchLive(now time.Time, activeLive int) (bool, string) {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if p.Limits.MaxConcurrentLive <= 0 || activeLive >= p.Limits.MaxConcurrentLive {
		return false, fmt.Sprintf("max_concurrent_live_reached (%d/%d)", activeLive, p.Limits.MaxConcurrentLive)
	}
	recent := p.LaunchesInLast24h(now)
	if p.Limits.MaxLaunchesPer24h <= 0 || recent >= p.Limits.MaxLaunchesPer24h {
		return false, fmt.Sprintf("max_launches_per_24h_reached (%d/%d)", recent, p.Limits.MaxLaunchesPer24h)
	}
	return true, ""
}

// RecordLaunch appends a live launch record, prunes launches older than 7 days,
// and updates the matching shard summary metadata.
func (p *PortfolioState) RecordLaunch(now time.Time, campaign, nodeID, expID string) {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	pruneBefore := now.Add(-launchRetention)
	kept := make([]LaunchRecord, 0, len(p.RecentLaunches)+1)
	for _, rec := range p.RecentLaunches {
		if !rec.Timestamp.Before(pruneBefore) {
			kept = append(kept, rec)
		}
	}
	kept = append(kept, LaunchRecord{
		Timestamp:    now,
		Campaign:     campaign,
		NodeID:       nodeID,
		ExperimentID: expID,
	})
	p.RecentLaunches = kept
	p.UpdatedAt = now

	for i := range p.Shards {
		if p.Shards[i].Campaign != campaign {
			continue
		}
		p.Shards[i].LastLaunchAt = now
		if p.Shards[i].State == "" || p.Shards[i].State == ShardStateQueued {
			p.Shards[i].State = ShardStateActive
		}
		if nodeID != "" && !slices.Contains(p.Shards[i].ActiveNodeIDs, nodeID) {
			p.Shards[i].ActiveNodeIDs = append(p.Shards[i].ActiveNodeIDs, nodeID)
		}
		break
	}
}

// NextReadyShards returns shard slice indices in wave-priority order that can be
// activated next without exceeding Limits.MaxActiveShards (or limit if > 0).
func (p PortfolioState) NextReadyShards(limit int) []int {
	active := 0
	var candidates []int
	for i, s := range p.Shards {
		switch s.State {
		case ShardStateActive:
			active++
		case "", ShardStateQueued:
			candidates = append(candidates, i)
		}
	}
	avail := p.Limits.MaxActiveShards - active
	if avail <= 0 || len(candidates) == 0 {
		return nil
	}
	if limit > 0 && limit < avail {
		avail = limit
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return compareShardOrder(p.Shards[candidates[i]], p.Shards[candidates[j]]) < 0
	})
	if len(candidates) > avail {
		candidates = candidates[:avail]
	}
	return candidates
}

// RefreshShardSummary updates shard idx counts, active node list, and state from rep.
func (p *PortfolioState) RefreshShardSummary(idx int, rep Report) {
	if idx < 0 || idx >= len(p.Shards) {
		return
	}
	s := &p.Shards[idx]
	if len(rep.Entries) > 0 {
		s.TotalCount = len(rep.Entries)
	}
	completed := 0
	pruned := 0
	var activeIDs []string
	for _, e := range rep.Entries {
		isRetired := e.Status == "blocked" && (strings.HasPrefix(e.Why, "retired:") || e.NextAction == "quarantined" || (e.Result != nil && e.Result.Decision == "retire"))
		switch {
		case e.Status == "stale" || isRetired:
			pruned++
		case e.Status == "selected" || e.Status == "fallback" || e.Status == "interface_ok" || e.Status == "blocked":
			completed++
		case e.Status == "running" || e.Status == "held":
			activeIDs = append(activeIDs, e.ID)
		}
	}
	s.CompletedCount = completed
	s.PrunedCount = pruned
	s.ActiveNodeIDs = activeIDs

	if s.State != ShardStatePaused && s.TotalCount > 0 {
		switch {
		case pruned == s.TotalCount:
			s.State = ShardStatePruned
		case completed+pruned == s.TotalCount:
			s.State = ShardStateCompleted
		case len(activeIDs) > 0 || completed > 0 || pruned > 0:
			s.State = ShardStateActive
		}
	}
}
