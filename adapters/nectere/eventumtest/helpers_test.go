package eventumtest_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

func testManifest(scope mater.Scope) mater.ProfileManifest {
	return adaptertest.TestManifest(scope, "eventum-reviewwatch")
}

func finalizedGate(t *testing.T) *mater.WindowGate {
	t.Helper()
	return adaptertest.FinalizedGate(t)
}

func waitSlots(t *testing.T, store *ada.DurableStore, want int) {
	t.Helper()
	adaptertest.WaitSlots(t, store, want)
}

func openTempReviewWatchStore(t *testing.T, opts reviewwatch.SQLiteOptions) (*reviewwatch.SQLiteStore, string) {
	t.Helper()
	return adaptertest.OpenTempReviewWatchStore(t, opts)
}

func submitAndPlanOne(t *testing.T, dir string, scope mater.Scope, budget int64, rx ada.Receiver, faults *ada.ObligationFaults, reqID, payload string, maxCost int64) (*ada.DurableStore, *ada.ObligationHost, mater.PurposeProof) {
	t.Helper()
	obStore, err := ada.OpenDurableStore(dir, scope, budget)
	if err != nil {
		t.Fatalf("OpenDurableStore(%q) failed: %v", dir, err)
	}
	oh, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore,
		Manifest:      testManifest(scope),
		Receiver:      rx,
		ModelVersion:  "contract-v1",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
		Faults:        faults,
	})
	if err != nil {
		t.Fatalf("NewObligationHost() failed: %v", err)
	}
	key := mater.RequestKey{Scope: scope, AuthSource: "operator", RequestID: reqID}
	bind := mater.RequestBinding{Destination: "eventum", Conversation: "conv-contract", Purpose: "repair", BodyDigest: "sha256:" + reqID}
	spec := ada.IntakeSpec{SlotName: "slot-" + reqID, ActionKind: "repair", Payload: payload, MaxCost: maxCost, InputDigest: "sha256:in-" + reqID}
	if _, _, err := oh.Submit(key, bind, spec); err != nil {
		t.Fatalf("Submit(%q) failed: %v", reqID, err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- oh.Run(t.Context()) }()
	waitSlots(t, obStore, 1)
	if err := oh.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() failed: %v", err)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("Run() failed: %v", err)
	}
	return obStore, oh, mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)
}

type loopbackEnv struct {
	host      *turnloopapi.ReviewHost
	swarmID   string
	principal string
	validPort evnectere.ReviewPort
	badAuth   evnectere.ReviewPort
	serverURL string
}

func newLoopbackReviewEnv(t *testing.T, principal string) *loopbackEnv {
	t.Helper()
	lp := loopbacktest.StartLoopbackPort(t, principal, "contract-valid-bearer-token")
	return &loopbackEnv{
		host:      lp.Host,
		swarmID:   lp.SwarmID,
		principal: lp.Principal,
		validPort: lp.Client,
		badAuth:   lp.NewUnauthorizedClient(t, "contract-wrong-bearer-token"),
		serverURL: lp.Server.URL,
	}
}

func (e *loopbackEnv) createRepairablePayload(t *testing.T, taskName, deliverable string) (evnectere.ReviewSlotProjection, string) {
	t.Helper()
	proj, err := e.host.CreateRepairableSlot(t.Context(), e.swarmID, taskName, deliverable, "process_crashed")
	if err != nil {
		t.Fatalf("CreateRepairableSlot(%q) failed: %v", taskName, err)
	}
	raw, err := json.Marshal(adaeventum.RepairPayload{
		SwarmID:            e.swarmID,
		Subject:            &proj.Subject,
		Slot:               &proj.Slot,
		ExpectedEpoch:      proj.Epoch,
		ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          "process_crashed",
	})
	if err != nil {
		t.Fatalf("json.Marshal(RepairPayload) failed: %v", err)
	}
	return proj, string(raw)
}

type countingReviewPort struct {
	inner       evnectere.ReviewPort
	repairCalls atomic.Int64
	lookupCalls atomic.Int64
}

func (p *countingReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return p.inner.ReviewCapabilities(ctx)
}

func (p *countingReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return p.inner.ObserveReviews(ctx, scope, afterCursor)
}

func (p *countingReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	return p.inner.SnapshotReviews(ctx, scope)
}

func (p *countingReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	p.repairCalls.Add(1)
	return p.inner.RepairPendingSlot(ctx, req)
}

func (p *countingReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey string, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	p.lookupCalls.Add(1)
	return p.inner.LookupRepair(ctx, scope, effectKey, expectedCanonicalDigest)
}
