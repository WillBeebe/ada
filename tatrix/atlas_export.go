package tatrix

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	// AtlasLiveSchemaVersion identifies the living atlas JSON snapshot contract.
	AtlasLiveSchemaVersion = "nectere-atlas-live/v1"

	AtlasModeDryRun     = "dry_run"
	AtlasModeAutonomous = "autonomous"

	maxRecentAtlasEvents = 50
)

// AtlasLiveSnapshot is the top-level nectere-atlas-live/v1 payload consumed by
// atlas.html (?live=) and nectere-exp-dashboard (/api/tatrix/atlas-live).
type AtlasLiveSnapshot struct {
	SchemaVersion string                   `json:"schema_version"`
	GeneratedAt   time.Time                `json:"generated_at"`
	Mode          string                   `json:"mode"`
	CurrentEpoch  int64                    `json:"current_epoch"`
	Summary       AtlasLiveSummary         `json:"summary"`
	Nodes         map[string]AtlasLiveNode `json:"nodes"`
	AddedNodes    []AtlasAddedNode         `json:"added_nodes"`
	RecentEvents  []AtlasLiveEvent         `json:"recent_events"`
}

// AtlasLiveSummary aggregates portfolio-wide rollout and outcome counts.
type AtlasLiveSummary struct {
	ActiveShards int     `json:"active_shards"`
	ActiveLive   int     `json:"active_live"`
	Graduated    int     `json:"graduated"`
	Pruned       int     `json:"pruned"`
	RolledBack   int     `json:"rolled_back"`
	Added        int     `json:"added"`
	Waiting      int     `json:"waiting"`
	Launches24h  int     `json:"launches_24h"`
	SpendUSD     float64 `json:"spend_usd"`
}

// AtlasLiveNode captures the live or offline overlay state for one atlas node.
type AtlasLiveNode struct {
	Status           string    `json:"status"`
	Pct              int       `json:"pct"`
	SoakRemainingSec int64     `json:"soak_remaining_sec"`
	ControlN         uint64    `json:"control_n"`
	TreatmentN       uint64    `json:"treatment_n"`
	Decision         string    `json:"decision,omitempty"`
	Reason           string    `json:"reason,omitempty"`
	ExperimentID     string    `json:"experiment_id,omitempty"`
	UpdatedAt        time.Time `json:"updated_at,omitempty"`
}

// AtlasAddedNode records a dynamically evolved node added by Tatrix beyond the seed catalog.
type AtlasAddedNode struct {
	ID         string    `json:"id"`
	Campaign   string    `json:"campaign"`
	ParentID   string    `json:"parent_id,omitempty"`
	SectorID   string    `json:"sector_id,omitempty"`
	StudyID    string    `json:"study_id,omitempty"`
	Title      string    `json:"title,omitempty"`
	Hypothesis string    `json:"hypothesis,omitempty"`
	Role       string    `json:"role,omitempty"`
	Status     string    `json:"status"`
	Reason     string    `json:"reason,omitempty"`
	CreatedAt  time.Time `json:"created_at,omitempty"`
}

// AtlasLiveEvent describes a recent portfolio or rollout event for the atlas feed.
type AtlasLiveEvent struct {
	Timestamp time.Time `json:"timestamp"`
	Kind      string    `json:"kind"`
	NodeID    string    `json:"node_id,omitempty"`
	Summary   string    `json:"summary"`
}

// AtlasRolloutOverlay projects live Nectere rollout state onto an atlas node ID.
type AtlasRolloutOverlay struct {
	NodeID           string    `json:"node_id"`
	ExperimentID     string    `json:"experiment_id"`
	Status           string    `json:"status"`
	Pct              int       `json:"pct"`
	SoakRemainingSec int64     `json:"soak_remaining_sec"`
	ControlN         uint64    `json:"control_n"`
	TreatmentN       uint64    `json:"treatment_n"`
	Reason           string    `json:"reason,omitempty"`
	UpdatedAt        time.Time `json:"updated_at,omitempty"`
}

// BuildAtlasLiveSnapshot constructs a deterministic nectere-atlas-live/v1 snapshot
// from PortfolioState, per-campaign Tatrix reports, and live Nectere rollout overlays.
func BuildAtlasLiveSnapshot(
	p PortfolioState,
	reports map[string]Report,
	rollouts []AtlasRolloutOverlay,
	mode string,
	epoch int64,
	now time.Time,
	seedNodeIDs map[string]bool,
) AtlasLiveSnapshot {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	mode = normalizeAtlasMode(mode)

	snap := AtlasLiveSnapshot{
		SchemaVersion: AtlasLiveSchemaVersion,
		GeneratedAt:   now,
		Mode:          mode,
		CurrentEpoch:  epoch,
		Summary: AtlasLiveSummary{
			Launches24h: p.LaunchesInLast24h(now),
		},
		Nodes:        map[string]AtlasLiveNode{},
		AddedNodes:   []AtlasAddedNode{},
		RecentEvents: []AtlasLiveEvent{},
	}

	for _, s := range p.Shards {
		if s.State == ShardStateActive {
			snap.Summary.ActiveShards++
		}
	}

	// Process campaigns in deterministic shard order first, then any extra reports sorted by key.
	seenCampaigns := make(map[string]bool, len(p.Shards))
	orderedCampaigns := make([]string, 0, len(p.Shards)+len(reports))
	for _, s := range p.Shards {
		if !seenCampaigns[s.Campaign] {
			seenCampaigns[s.Campaign] = true
			orderedCampaigns = append(orderedCampaigns, s.Campaign)
		}
	}
	var extraCampaigns []string
	for c := range reports {
		if !seenCampaigns[c] {
			extraCampaigns = append(extraCampaigns, c)
		}
	}
	slices.Sort(extraCampaigns)
	orderedCampaigns = append(orderedCampaigns, extraCampaigns...)

	events := []AtlasLiveEvent{}
	addedIdxByID := map[string]int{}

	for _, campaign := range orderedCampaigns {
		rep, ok := reports[campaign]
		if !ok {
			continue
		}
		campName := firstNonEmpty(rep.Campaign, campaign)
		_, sectorID := parseCampaignWaveSector(campName)

		snap.Summary.SpendUSD += reportSpendUSD(rep)

		rowByID := make(map[string]LedgerRow)
		if rep.Ledger != nil {
			for _, r := range rep.Ledger.Rows {
				rowByID[r.NodeID] = r
			}
		}
		treeByID := make(map[string]TreeNode, len(rep.LiveTree))
		for _, tn := range rep.LiveTree {
			treeByID[tn.ID] = tn
		}

		for _, e := range rep.Entries {
			row := rowByID[e.ID]
			tn := treeByID[e.ID]

			status := deriveAtlasNodeStatus(e)
			decision := ""
			var ctrlN, trtN uint64
			if row.ControlSamples > 0 || row.TreatmentSamples > 0 {
				ctrlN = row.ControlSamples
				trtN = row.TreatmentSamples
			}
			var resReason string
			if e.Result != nil {
				decision = e.Result.Decision
				resReason = e.Result.Reason
				if ctrlN == 0 && e.Result.ControlMetrics != nil {
					ctrlN = e.Result.ControlMetrics.Samples
				}
				if trtN == 0 && e.Result.TreatmentMetrics != nil {
					trtN = e.Result.TreatmentMetrics.Samples
				}
			}
			reason := firstNonEmpty(e.StaleReason, resReason, e.Why)
			snap.Nodes[e.ID] = AtlasLiveNode{
				Status:     status,
				ControlN:   ctrlN,
				TreatmentN: trtN,
				Decision:   decision,
				Reason:     reason,
				UpdatedAt:  now,
			}

			if isAddedAtlasNode(e, seedNodeIDs) {
				parentID := deriveParentID(e.ID, tn, row)
				studyID := deriveStudyID(firstNonEmpty(parentID, e.ID))
				added := AtlasAddedNode{
					ID:         e.ID,
					Campaign:   campName,
					ParentID:   parentID,
					SectorID:   sectorID,
					StudyID:    studyID,
					Title:      firstNonEmpty(tn.Title, row.Title, e.ID),
					Hypothesis: firstNonEmpty(tn.Hypothesis, row.Hypothesis, e.Why),
					Role:       deriveAtlasRole(e.ID),
					Status:     status,
					Reason:     reason,
					CreatedAt:  now,
				}
				addedIdxByID[e.ID] = len(snap.AddedNodes)
				snap.AddedNodes = append(snap.AddedNodes, added)
				events = append(events, AtlasLiveEvent{
					Timestamp: now,
					Kind:      "added",
					NodeID:    e.ID,
					Summary:   fmt.Sprintf("Tatrix added follow-up %s (%s)", e.ID, status),
				})
			} else if status == "rolled_back" || status == "retired" {
				events = append(events, AtlasLiveEvent{
					Timestamp: now,
					Kind:      status,
					NodeID:    e.ID,
					Summary:   fmt.Sprintf("%s %s: %s", e.ID, status, firstNonEmpty(reason, "guardrail")),
				})
			}
		}
	}

	// Overlay live Nectere rollout state onto nodes.
	for _, ov := range rollouts {
		id := strings.TrimSpace(ov.NodeID)
		if id == "" {
			continue
		}
		cur := snap.Nodes[id]
		if ov.Status != "" {
			cur.Status = ov.Status
		} else if cur.Status == "" {
			cur.Status = "running"
		}
		if ov.ExperimentID != "" {
			cur.ExperimentID = ov.ExperimentID
		}
		cur.Pct = ov.Pct
		cur.SoakRemainingSec = ov.SoakRemainingSec
		if ov.ControlN > 0 {
			cur.ControlN = ov.ControlN
		}
		if ov.TreatmentN > 0 {
			cur.TreatmentN = ov.TreatmentN
		}
		if ov.Reason != "" {
			cur.Reason = ov.Reason
		}
		if !ov.UpdatedAt.IsZero() {
			cur.UpdatedAt = ov.UpdatedAt.UTC()
		} else if cur.UpdatedAt.IsZero() {
			cur.UpdatedAt = now
		}
		snap.Nodes[id] = cur

		if idx, isAdded := addedIdxByID[id]; isAdded {
			snap.AddedNodes[idx].Status = cur.Status
			snap.AddedNodes[idx].Reason = cur.Reason
		}
		if ov.Status != "" && !ov.UpdatedAt.IsZero() {
			events = append(events, AtlasLiveEvent{
				Timestamp: ov.UpdatedAt.UTC(),
				Kind:      "rollout",
				NodeID:    id,
				Summary:   fmt.Sprintf("%s %s at %d%% (%s)", id, ov.Status, ov.Pct, firstNonEmpty(ov.Reason, ov.ExperimentID)),
			})
		}
	}

	// Tally final node statuses consistently across reports + rollout overlays.
	for _, n := range snap.Nodes {
		switch normalizeAtlasStatusBucket(n.Status) {
		case "graduated":
			snap.Summary.Graduated++
		case "active_live":
			snap.Summary.ActiveLive++
		case "rolled_back":
			snap.Summary.RolledBack++
		case "pruned":
			snap.Summary.Pruned++
		case "waiting":
			snap.Summary.Waiting++
		}
	}
	for id := range seedNodeIDs {
		if _, reported := snap.Nodes[id]; !reported {
			snap.Summary.Waiting++
		}
	}
	snap.Summary.Added = len(snap.AddedNodes)

	sort.SliceStable(snap.AddedNodes, func(i, j int) bool {
		if snap.AddedNodes[i].Campaign != snap.AddedNodes[j].Campaign {
			return snap.AddedNodes[i].Campaign < snap.AddedNodes[j].Campaign
		}
		return snap.AddedNodes[i].ID < snap.AddedNodes[j].ID
	})

	for _, lr := range p.RecentLaunches {
		events = append(events, AtlasLiveEvent{
			Timestamp: lr.Timestamp.UTC(),
			Kind:      "launch",
			NodeID:    lr.NodeID,
			Summary:   fmt.Sprintf("Launched %s (%s)", lr.NodeID, lr.ExperimentID),
		})
	}
	sort.SliceStable(events, func(i, j int) bool {
		if !events[i].Timestamp.Equal(events[j].Timestamp) {
			return events[i].Timestamp.After(events[j].Timestamp)
		}
		if events[i].Kind != events[j].Kind {
			return events[i].Kind < events[j].Kind
		}
		if events[i].NodeID != events[j].NodeID {
			return events[i].NodeID < events[j].NodeID
		}
		return events[i].Summary < events[j].Summary
	})
	if len(events) > maxRecentAtlasEvents {
		events = events[:maxRecentAtlasEvents]
	}
	snap.RecentEvents = events

	return snap
}

// WriteAtlasLiveSnapshot atomically writes snap to path (temp+sync+rename+dir-sync).
func WriteAtlasLiveSnapshot(path string, snap AtlasLiveSnapshot) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return errors.New("tatrix: atlas snapshot path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("tatrix: create atlas export dir: %w", err)
	}
	if snap.SchemaVersion == "" {
		snap.SchemaVersion = AtlasLiveSchemaVersion
	}
	snap.Mode = normalizeAtlasMode(snap.Mode)
	if snap.Nodes == nil {
		snap.Nodes = map[string]AtlasLiveNode{}
	}
	if snap.AddedNodes == nil {
		snap.AddedNodes = []AtlasAddedNode{}
	}
	if snap.RecentEvents == nil {
		snap.RecentEvents = []AtlasLiveEvent{}
	}
	return save(path, snap)
}

func normalizeAtlasMode(mode string) string {
	switch strings.TrimSpace(mode) {
	case AtlasModeAutonomous:
		return AtlasModeAutonomous
	default:
		return AtlasModeDryRun
	}
}

func deriveAtlasNodeStatus(e Entry) string {
	if e.RollbackStatus == "rolled_back" {
		return "rolled_back"
	}
	if e.Status == "stale" {
		return "pruned"
	}
	isRetired := e.Status == "blocked" && (strings.HasPrefix(e.Why, "retired:") || e.NextAction == "quarantined" || (e.Result != nil && e.Result.Decision == "retire"))
	if isRetired {
		return "retired"
	}
	if e.Status == "" {
		return "waiting"
	}
	return e.Status
}

func normalizeAtlasStatusBucket(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "graduated", "selected":
		return "graduated"
	case "running", "baking", "awaiting_graduation_approval":
		return "active_live"
	case "rolled_back":
		return "rolled_back"
	case "pruned", "stale", "retired", "retire":
		return "pruned"
	case "", "waiting":
		return "waiting"
	default:
		return "other"
	}
}

func reportSpendUSD(rep Report) float64 {
	if rep.Portfolio != nil && rep.Portfolio.TotalExperimentCostUSD > 0 {
		return rep.Portfolio.TotalExperimentCostUSD
	}
	var sum float64
	if rep.Ledger != nil {
		for _, r := range rep.Ledger.Rows {
			sum += r.TotalCostUSD
		}
		if sum > 0 {
			return sum
		}
	}
	for _, e := range rep.Entries {
		sum += float64(e.SpendMillicents) / 100_000.0
	}
	return sum
}

func isAddedAtlasNode(e Entry, seedNodeIDs map[string]bool) bool {
	if len(seedNodeIDs) > 0 && !seedNodeIDs[e.ID] {
		return true
	}
	return e.Origin == OriginTatrix || strings.Contains(e.ID, ".cohort.") || strings.HasPrefix(e.Why, "advisor:")
}

func deriveParentID(nodeID string, tn TreeNode, row LedgerRow) string {
	if len(tn.Parents) > 0 && tn.Parents[0].From != "" {
		return tn.Parents[0].From
	}
	if len(row.Parents) > 0 && row.Parents[0].From != "" {
		return row.Parents[0].From
	}
	if prefix, _, ok := strings.Cut(nodeID, ".cohort."); ok {
		return prefix
	}
	return ""
}

func deriveStudyID(id string) string {
	base, _, _ := strings.Cut(strings.TrimSpace(id), ".")
	return base
}

func deriveAtlasRole(nodeID string) string {
	switch {
	case strings.HasSuffix(nodeID, ".confirm"):
		return "holdout"
	case strings.Contains(nodeID, ".both") || strings.HasSuffix(nodeID, "-pair"):
		return "combine"
	case strings.HasSuffix(nodeID, ".freeze"):
		return "freeze"
	default:
		return "dev"
	}
}
