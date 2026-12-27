package reconcile

import (
	"context"
	"fmt"
	"strings"

	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	coretatrix "github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/eventum/trigger"
)

// ReconcileWhy unifies Tatrix causal explanation, Eventum wake/receipt watermark,
// and Nectere managed rollout & rollback provenance without a second state DB.
type ReconcileWhy struct {
	Explanation     coretatrix.WhyExplanation            `json:"explanation"`
	EventumWake     *trigger.CampaignWakeState           `json:"eventum_wake,omitempty"`
	NectereRollouts []tatrixadapter.ManagedRolloutRecord `json:"nectere_rollouts,omitempty"`
	EvidenceUnknown bool                                 `json:"evidence_unknown"`
}

// Why builds a complete provenance answer for nodeID surfacing source, wake,
// campaign revision, decision, operation, result, and rollback connection
// while preserving "unknown" when evidence is absent or incomplete.
func (b *Bridge) Why(ctx context.Context, nodeID string) (ReconcileWhy, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	exp, err := coretatrix.Why(ctx, b.campaignDir, nodeID)
	if err != nil {
		return ReconcileWhy{}, err
	}

	out := ReconcileWhy{
		Explanation:     exp,
		EvidenceUnknown: exp.EvidenceStatus == "" || exp.EvidenceStatus == "unknown",
	}

	campaignID := b.CampaignID()
	if b.port != nil && campaignID != "" {
		if st, ok, werr := b.port.LookupCampaignWake(ctx, campaignID); werr == nil && ok {
			stCopy := st
			out.EventumWake = &stCopy
			if exp.Wake == "" || exp.Wake == "unknown" {
				if st.LastAckReceipt != "" {
					exp.Wake = fmt.Sprintf("wake_gen=%d drained=%d ack=%s", st.WakeGeneration, st.DrainedThroughSeq, st.LastAckReceipt)
				} else if st.WakeGeneration > 0 {
					exp.Wake = fmt.Sprintf("wake_gen=%d drained=%d pending=%d", st.WakeGeneration, st.DrainedThroughSeq, st.PendingFacts)
				}
			}
		}
	}

	if b.ledger != nil {
		if recs, lerr := b.ledger.FindByNode(campaignID, nodeID); lerr == nil && len(recs) > 0 {
			out.NectereRollouts = recs
			var rbRefs []string
			for _, rec := range recs {
				if rb, ok := rec.Receipts[tatrixadapter.StageRollback]; ok {
					rbRefs = append(rbRefs, fmt.Sprintf("nectere:%s:%s:%s", rec.ExperimentID, rb.Status, rb.Reference))
				} else if rec.RollbackRef != "" {
					rbRefs = append(rbRefs, fmt.Sprintf("nectere:%s:ref=%s", rec.ExperimentID, rec.RollbackRef))
				}
			}
			if len(rbRefs) > 0 {
				if exp.RollbackConnection == "" || exp.RollbackConnection == "none" || exp.RollbackConnection == "configured" {
					exp.RollbackConnection = strings.Join(rbRefs, "; ")
				} else {
					exp.RollbackConnection += "; " + strings.Join(rbRefs, "; ")
				}
				if strings.Contains(exp.RollbackConnection, "rolled_back") && exp.RollbackStatus != "rolled_back" {
					exp.RollbackStatus = "rolled_back"
				}
			}
		}
	}

	out.Explanation = exp
	return out, nil
}
