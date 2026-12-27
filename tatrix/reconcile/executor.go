package reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"

	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
)

// WakeExecutor implements eventum/contract.Executor so Eventum's workflow engine
// invokes Bridge.ReconcileWake cleanly without polling or second-scheduler timers.
type WakeExecutor struct {
	bridge *Bridge

	mu       sync.Mutex
	byKey    map[contract.Key]contract.Observation
	byHandle map[contract.Handle]contract.Observation
}

var _ contract.Executor = (*WakeExecutor)(nil)

func newWakeExecutor(b *Bridge) *WakeExecutor {
	return &WakeExecutor{
		bridge:   b,
		byKey:    make(map[contract.Key]contract.Observation),
		byHandle: make(map[contract.Handle]contract.Observation),
	}
}

// Capabilities advertises verified completion and key lookup support to Eventum.
func (e *WakeExecutor) Capabilities(context.Context) (contract.ExecutorCapabilities, error) {
	return contract.ExecutorCapabilities{
		Adapter:         "ada-tatrix-reconcile",
		Version:         "1",
		IdempotentStart: true,
		LookupByKey:     true,
		VerifyLevels:    []contract.VerifyLevel{contract.VerifyAccepted, contract.VerifyCompleted},
	}, nil
}

// Start reconciles one coalesced campaign wake delivered by Eventum's Engine
// and records its durable receipt keyed by cmd.EffectKey.
func (e *WakeExecutor) Start(ctx context.Context, cmd contract.Command) (contract.Handle, error) {
	campaignID, _ := cmd.Inputs["campaign_id"].(string)
	if campaignID == "" {
		campaignID = e.bridge.CampaignID()
	}
	sinceSeq := inputUint64(cmd.Inputs["since_seq"])
	throughSeq := inputUint64(cmd.Inputs["through_seq"])
	wakeGen := inputUint64(cmd.Inputs["wake_generation"])
	wakeRevRaw, hasWakeRev := cmd.Inputs["latest_graph_revision"]
	wakeRev := inputInt64(wakeRevRaw)

	res, err := e.bridge.ReconcileWake(ctx, WakeRequest{
		CampaignID:       campaignID,
		SinceSeq:         sinceSeq,
		ThroughSeq:       throughSeq,
		GraphRevision:    wakeRev,
		HasGraphRevision: hasWakeRev,
		WakeGeneration:   wakeGen,
		WakeEffectKey:    cmd.EffectKey,
		WakeRunKey:       cmd.RunKey,
	})
	if err != nil {
		return "", err
	}
	if res.CursorHeldByGaps || (throughSeq > 0 && res.DrainedThroughSeq < throughSeq) {
		reason := contract.ReasonApplyUnknown
		if res.CursorHeldByGaps {
			reason = contract.ReasonWaitingDependency
		}
		return "", contract.NewError(
			contract.ErrKindDenied,
			reason,
			fmt.Sprintf("wake incomplete at seq=%d before through_seq=%d (gaps=%v)", res.DrainedThroughSeq, throughSeq, res.CursorHeldByGaps),
		)
	}

	now := e.bridge.nowFn()
	handle := makeWakeHandle(cmd.EffectKey)
	dig := digestWakeOutcome(res)
	outRef := res.AckReceipt
	if outRef == "" && res.DrainedThroughSeq > 0 {
		outRef = trigger.FormatAckReceipt(res.DrainedThroughSeq, string(dig)[:12])
	}

	obs := contract.Observation{
		Handle:       handle,
		EffectKey:    cmd.EffectKey,
		Status:       contract.EffectCompleted,
		ObservedAt:   now,
		CompletedAt:  &now,
		OutputDigest: dig,
		OutputRef:    outRef,
		ResultHash:   dig,
	}

	e.mu.Lock()
	e.byKey[cmd.EffectKey] = obs
	e.byHandle[handle] = obs
	e.mu.Unlock()
	return handle, nil
}

// Lookup inspects both in-memory observations and durable Ada/Eventum wake
// state so interrupted runs recover deterministically by cmd.EffectKey.
func (e *WakeExecutor) Lookup(ctx context.Context, key contract.Key) (contract.Observation, error) {
	e.mu.Lock()
	obs, ok := e.byKey[key]
	e.mu.Unlock()
	if ok {
		return obs, nil
	}

	// Recover from durable Eventum effect / Ada campaign state if restarted between commit and settle.
	if port := e.bridge.port; port != nil {
		if eff, eok, eerr := port.LookupEffect(ctx, key); eerr == nil && eok &&
			(eff.Status == contract.EffectAccepted || eff.Status == contract.EffectCompleted) &&
			strings.TrimSpace(eff.ReceiptRef) != "" {
			now := e.bridge.nowFn()
			h := eff.Handle
			if h == "" {
				h = makeWakeHandle(key)
			}
			obs = contract.Observation{
				Handle:      h,
				EffectKey:   key,
				Status:      contract.EffectCompleted,
				ObservedAt:  now,
				CompletedAt: &now,
				OutputRef:   eff.ReceiptRef,
			}
			return obs, nil
		}
	}
	return contract.Observation{}, contract.NewError(contract.ErrKindNotStarted, contract.ReasonNotStarted, "wake effect not started")
}

// Inspect returns the observed state for h.
func (e *WakeExecutor) Inspect(_ context.Context, h contract.Handle) (contract.Observation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	obs, ok := e.byHandle[h]
	if !ok {
		return contract.Observation{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonNotFound, "wake handle missing")
	}
	return obs, nil
}

// Cancel marks h cancelled in-memory.
func (e *WakeExecutor) Cancel(_ context.Context, h contract.Handle) (contract.Observation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	obs, ok := e.byHandle[h]
	if !ok {
		return contract.Observation{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonNotFound, "wake handle missing")
	}
	obs.Status = contract.EffectCancelled
	obs.ObservedAt = e.bridge.nowFn()
	e.byHandle[h] = obs
	return obs, nil
}

// Verify promotes a completed wake observation into bound Eventum Evidence.
func (e *WakeExecutor) Verify(_ context.Context, expected contract.Pins, obs contract.Observation) (contract.Evidence, error) {
	if obs.EffectKey != "" && obs.EffectKey != expected.EffectKey {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonInvalidTransition, "effect_key mismatch on wake verification")
	}
	now := e.bridge.nowFn()
	return contract.Evidence{
		Verified:         obs.Status == contract.EffectCompleted || obs.Status == contract.EffectAccepted,
		Level:            expected.RequiredLevel,
		ReceiptRef:       obs.OutputRef,
		Handle:           obs.Handle,
		EffectKey:        expected.EffectKey,
		RunKey:           expected.RunKey,
		ResultHash:       obs.ResultHash,
		OutputDigest:     obs.OutputDigest,
		CompletedAt:      now,
		VerifiedAt:       now,
		PolicyVersion:    "1",
		PolicyDigest:     expected.PolicyDigest,
		InputFingerprint: expected.InputFingerprint,
	}, nil
}

func makeWakeHandle(key contract.Key) contract.Handle {
	s := string(key)
	if len(s) > 16 {
		s = s[:16]
	}
	if s == "" {
		s = "wake"
	}
	return contract.Handle("tatrix-wake-" + s)
}

func digestWakeOutcome(res WakeOutcome) contract.Digest {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d:%d:%d:%d:%v:%v",
		res.CampaignID, res.WakeGeneration, res.CampaignRevision,
		res.DrainedThroughSeq, res.ImportedObservations, res.FilteredCount,
		res.Paused, res.CursorHeldByGaps)))
	return contract.Digest(hex.EncodeToString(sum[:]))
}

func inputUint64(v any) uint64 {
	switch tv := v.(type) {
	case int64:
		if tv > 0 {
			return uint64(tv)
		}
	case int:
		if tv > 0 {
			return uint64(tv)
		}
	case uint64:
		return tv
	}
	return 0
}

func inputInt64(v any) int64 {
	switch tv := v.(type) {
	case int64:
		return tv
	case int:
		return int64(tv)
	case uint64:
		return int64(tv)
	}
	return 0
}
