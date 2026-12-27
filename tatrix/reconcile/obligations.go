package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/localtrial"
	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	coretatrix "github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

func slotsMapFromStore(store *ada.DurableStore) map[string]ada.OutboxSlot {
	slots := store.Slots()
	out := make(map[string]ada.OutboxSlot, len(slots))
	for _, s := range slots {
		out[s.OperationID] = s
	}
	return out
}

func (b *Bridge) reconcileOpenObligationsLocked(ctx context.Context, snap coretatrix.CampaignSnapshot) ([]ada.ReconcileOutcome, int, error) {
	hasSending := false
	hasManagedSending := false
	hasGenericSending := false
	held := 0
	for _, s := range snap.Slots {
		if s.Status == ada.SlotSending {
			hasSending = true
			if s.ActionKind == actionManagedRollout {
				hasManagedSending = true
			} else {
				hasGenericSending = true
			}
		} else if s.Status == ada.SlotHeld {
			held++
		}
	}
	if !hasSending {
		return nil, held, nil
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(b.campaignDir, scope, snap.TotalBudget)
	if err != nil {
		return nil, held, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return nil, held, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	rx := &bridgeReceiver{
		bridge:      b,
		campaignDir: b.campaignDir,
		slotsByOp:   slotsMapFromStore(store),
		forceDedup:  hasManagedSending && !hasGenericSending && b.coord != nil,
	}
	host, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:        store,
		Manifest:     obligationManifest(snap.ScopeSubject),
		Receiver:     rx,
		ModelVersion: snap.ScopeSubject,
	})
	if err != nil {
		return nil, held, err
	}
	outcomes, err := host.ReconcileSending(ctx, true)
	if err != nil {
		return nil, held, err
	}
	for _, o := range outcomes {
		if o.Status == ada.SlotHeld {
			held++
		}
	}
	return outcomes, held, nil
}

func (b *Bridge) loadIntakeObservations(store *ada.DurableStore, recordRef string) ([]coretatrix.JobObservation, error) {
	if store == nil || strings.TrimSpace(recordRef) == "" {
		return nil, nil
	}
	for _, req := range store.Requests() {
		if req.KeyDigest != recordRef && req.ReceiptID != recordRef && req.Spec.InputDigest != recordRef {
			continue
		}
		if req.Spec.ActionKind != actionIntakePayload || strings.TrimSpace(req.Spec.Payload) == "" {
			return nil, nil
		}
		var env observationIntakeEnvelope
		if err := json.Unmarshal([]byte(req.Spec.Payload), &env); err != nil {
			return nil, fmt.Errorf("tatrix-reconcile: decode durable intake payload %s: %w", recordRef, err)
		}
		if env.SourceKind != "" && !tatrixadapter.IsAllowedProductSourceKind(env.SourceKind) {
			return nil, nil
		}
		return env.Observations, nil
	}
	return nil, nil
}

type bridgeReceiver struct {
	bridge      *Bridge
	campaignDir string
	slotsByOp   map[string]ada.OutboxSlot
	forceDedup  bool
}

func (r *bridgeReceiver) DurableDeduplication() bool {
	return r.forceDedup || r.bridge.durableDedup
}

func (r *bridgeReceiver) Lookup(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	if slot, ok := r.slotsByOp[opID]; ok && slot.ActionKind == actionManagedRollout {
		return r.lookupManagedSlot(ctx, slot, opID)
	}
	// 1. Check standard Tatrix per-op receipt (<opID>.json).
	if rcpt, ok := coretatrix.LookupReceiptRef(r.campaignDir, opID); ok {
		return effect.Applied, ada.DeliveryReceipt{
			OperationID: opID,
			Applied:     true,
			ReceiptRef:  rcpt,
			ActualCost:  1,
		}, nil
	}
	// 2. Check T03 localtrial verifiable receipt artifact.
	if lr, err := localtrial.ReadReceiptFile(r.campaignDir, opID); err == nil {
		return effect.Applied, ada.DeliveryReceipt{
			OperationID: opID,
			Applied:     true,
			ReceiptRef:  "sha256:" + lr.ReceiptDigest,
			ActualCost:  1,
		}, nil
	}
	// 3. Check custom downstream lookup hook (e.g., Nectere experiment or test stub) BEFORE any retry.
	if r.bridge.opLookup != nil {
		return r.bridge.opLookup(ctx, opID)
	}
	return effect.Uncertain, ada.DeliveryReceipt{OperationID: opID}, nil
}

func decodeManagedSlotRequest(slot ada.OutboxSlot) (tatrixadapter.LaunchRequest, string, error) {
	var req tatrixadapter.LaunchRequest
	if strings.TrimSpace(slot.Payload) != "" {
		if err := json.Unmarshal([]byte(slot.Payload), &req); err != nil {
			return tatrixadapter.LaunchRequest{}, "", err
		}
	}
	expID := strings.TrimSpace(req.ExperimentID)
	if expID == "" && strings.HasPrefix(slot.Destination, "nectere:") {
		expID = strings.TrimPrefix(slot.Destination, "nectere:")
	}
	if expID == "" && req.NodeID != "" {
		expID = tatrixadapter.ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
	}
	if expID != "" && req.ExperimentID == "" {
		req.ExperimentID = expID
	}
	return req, expID, nil
}

func (r *bridgeReceiver) lookupManagedSlot(_ context.Context, slot ada.OutboxSlot, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	_, expID, err := decodeManagedSlotRequest(slot)
	if err != nil || expID == "" {
		return effect.Uncertain, ada.DeliveryReceipt{OperationID: opID}, nil
	}
	ledger := r.bridge.ledger
	if ledger == nil && r.bridge.coord != nil {
		ledger = r.bridge.coord.Ledger()
	}
	if ledger == nil {
		return effect.Uncertain, ada.DeliveryReceipt{OperationID: opID}, nil
	}
	rec, ok, lErr := ledger.Get(expID)
	if lErr != nil {
		return effect.Uncertain, ada.DeliveryReceipt{OperationID: opID}, lErr
	}
	if ok && rec.IsOwnedByTatrix() {
		return effect.Applied, ada.DeliveryReceipt{
			OperationID: opID,
			Applied:     true,
			ReceiptRef:  rec.ExperimentID,
			ActualCost:  1,
		}, nil
	}
	if r.bridge.coord != nil {
		return effect.ProvenAbsent, ada.DeliveryReceipt{OperationID: opID}, nil
	}
	return effect.Uncertain, ada.DeliveryReceipt{OperationID: opID}, nil
}

func (r *bridgeReceiver) Send(ctx context.Context, slot ada.OutboxSlot) (ada.DeliveryReceipt, error) {
	if slot.ActionKind == actionManagedRollout {
		if r.bridge.coord == nil {
			return ada.DeliveryReceipt{}, errors.New("tatrix-reconcile: RolloutCoordinator is required for managed launch recovery")
		}
		req, _, err := decodeManagedSlotRequest(slot)
		if err != nil {
			return ada.DeliveryReceipt{}, fmt.Errorf("tatrix-reconcile: decode managed rollout slot %s: %w", slot.OperationID, err)
		}
		res, lErr := r.bridge.coord.LaunchExperiment(ctx, req)
		if lErr != nil {
			return ada.DeliveryReceipt{}, lErr
		}
		return ada.DeliveryReceipt{
			OperationID: slot.OperationID,
			Applied:     true,
			ReceiptRef:  res.Record.ExperimentID,
			ActualCost:  1,
		}, nil
	}
	if r.bridge.opSend != nil {
		return r.bridge.opSend(ctx, slot)
	}
	return ada.DeliveryReceipt{}, errors.New("tatrix-reconcile: external send handler unavailable for bridge receiver")
}

type managedLaunchReceiver struct {
	coord *tatrixadapter.RolloutCoordinator
	req   tatrixadapter.LaunchRequest
	out   *tatrixadapter.LaunchResult
}

func (m *managedLaunchReceiver) DurableDeduplication() bool { return true }

func (m *managedLaunchReceiver) Lookup(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	if m.coord == nil || m.coord.Ledger() == nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	}
	rec, ok, err := m.coord.Ledger().Get(m.req.ExperimentID)
	if err == nil && ok && rec.IsOwnedByTatrix() {
		return effect.Applied, ada.DeliveryReceipt{
			OperationID: opID,
			Applied:     true,
			ReceiptRef:  rec.ExperimentID,
			ActualCost:  1,
		}, nil
	}
	return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
}

func (m *managedLaunchReceiver) Send(ctx context.Context, slot ada.OutboxSlot) (ada.DeliveryReceipt, error) {
	res, err := m.coord.LaunchExperiment(ctx, m.req)
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	if m.out != nil {
		*m.out = res
	}
	return ada.DeliveryReceipt{
		OperationID: slot.OperationID,
		Applied:     true,
		ReceiptRef:  res.Record.ExperimentID,
		ActualCost:  1,
	}, nil
}
