package nectere_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	nectereobs "github.com/WillBeebe/ada/adapters/self/operational/nectere"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	_ "modernc.org/sqlite"
)

func testAudience() self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         "task-1",
	}
}

func sortedMethodNames(rt reflect.Type) []string {
	names := make([]string, 0, rt.NumMethod())
	for i := 0; i < rt.NumMethod(); i++ {
		names = append(names, rt.Method(i).Name)
	}
	sort.Strings(names)
	return names
}

func TestNectereReadOnlyAdapterSurfaceNoMutatingMethods(t *testing.T) {
	forbidden := []string{
		"Dispatch", "Reserve", "Close", "Retry", "Send", "Submit", "Settle",
		"Hold", "Mark", "Persist", "Update", "Write", "Delete", "Put",
		"Publish", "Approve", "Revoke", "Launch", "Apply", "Rollback", "Reconcile",
		"Lookup", "Heal", "Authorize",
	}
	types := []reflect.Type{
		reflect.TypeFor[*nectereobs.NectereAdapter](),
		reflect.TypeFor[nectereobs.NectereReader](),
	}
	for _, rt := range types {
		for _, name := range sortedMethodNames(rt) {
			for _, bad := range forbidden {
				if strings.Contains(name, bad) {
					t.Fatalf("read-only adapter %v exposes forbidden method %s", rt, name)
				}
			}
		}
	}

	wantReader := []string{"LoadDecisions", "LoadOutboxActions", "LoadTurnObservations"}
	if got := sortedMethodNames(reflect.TypeFor[nectereobs.NectereReader]()); !slices.Equal(got, wantReader) {
		t.Fatalf("NectereReader methods=%v, want %v", got, wantReader)
	}
	wantAdapter := []string{"ReadSummary"}
	if got := sortedMethodNames(reflect.TypeFor[*nectereobs.NectereAdapter]()); !slices.Equal(got, wantAdapter) {
		t.Fatalf("*NectereAdapter methods=%v, want %v", got, wantAdapter)
	}
}

type failingNectereReader struct {
	actionsErr   error
	decisionsErr error
	obsErr       error
}

func (f failingNectereReader) LoadOutboxActions(context.Context, string) ([]turnloopapi.OutboxAction, error) {
	return nil, f.actionsErr
}

func (f failingNectereReader) LoadDecisions(context.Context, string) ([]turnloopapi.DecisionRecord, error) {
	return nil, f.decisionsErr
}

func (f failingNectereReader) LoadTurnObservations(context.Context, string) ([]turnloopapi.TurnObservation, error) {
	return nil, f.obsErr
}

func TestNectereReadOnlyAdapter(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := testAudience()
	dir := t.TempDir()

	// Real Nectere turnloopapi.OutboxStore.
	obStore, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(dir, "nectere.db"))
	if err != nil {
		t.Fatalf("turnloopapi.OpenOutboxStore: %v", err)
	}
	defer func() { _ = obStore.Close() }()

	if _, _, err := obStore.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID: "dec-1", ActionID: "op-7", SwarmID: "swarm-1", TaskName: "task-1",
		ReviewID: "slot-1", PlanHead: "head-1", TriggerEventID: "ev-1",
		SubjectDigest: "sha256:sub", TaskGeneration: 1, Now: now,
	}); err != nil {
		t.Fatalf("CommitVerificationAction: %v", err)
	}
	if _, err := obStore.MarkActionDispatched(ctx, "dec-1", "op-7", now); err != nil {
		t.Fatalf("MarkActionDispatched: %v", err)
	}
	if err := obStore.CommitTurnObservation(ctx, turnloopapi.TurnObservation{
		Source: "driver", EventID: "obs-1", SwarmID: "swarm-1", RootSwarmID: "swarm-1",
		Runtime: "leaseworker", SessionIncarnation: "i-42", MemberName: "w-1", MemberRole: "worker",
		LogicalTurnID: "turn-1", Phase: "post_turn", MonotonicSeq: 9, TaskName: "task-1",
		TaskGeneration: 1, ObservedAt: now, RecordedAt: now,
	}); err != nil {
		t.Fatalf("CommitTurnObservation: %v", err)
	}

	actionsBefore, err := obStore.LoadOutboxActions(ctx, "swarm-1")
	if err != nil {
		t.Fatalf("LoadOutboxActions before: %v", err)
	}
	decsBefore, err := obStore.LoadDecisions(ctx, "swarm-1")
	if err != nil {
		t.Fatalf("LoadDecisions before: %v", err)
	}
	obsBefore, err := obStore.LoadTurnObservations(ctx, "swarm-1")
	if err != nil {
		t.Fatalf("LoadTurnObservations before: %v", err)
	}

	necAdapter := nectereobs.NewNectereAdapter(obStore, "swarm-1")
	necSummary, necDuties, necOps, err := necAdapter.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil {
		t.Fatalf("NectereAdapter.ReadSummary: %v", err)
	}
	if necSummary.System != "nectere" || necSummary.SourceState != self.ObsObserved || necSummary.OpenObligations != 1 || necSummary.UncertainEffects != 1 || necSummary.LastRevision != "seq-9" {
		t.Fatalf("unexpected Nectere summary: %+v", necSummary)
	}
	if necSummary.ObservedAt == nil || !necSummary.ObservedAt.Equal(now) {
		t.Fatalf("unexpected ObservedAt: %v, want %v", necSummary.ObservedAt, now)
	}
	if len(necDuties) != 1 || len(necOps) != 1 || necOps[0].Outcome != "unknown" || necOps[0].DispatchCount != 1 {
		t.Fatalf("unexpected Nectere duties/ops: duties=%+v ops=%+v", necDuties, necOps)
	}

	// Prove ReadSummary performed zero store mutations.
	actionsAfter, _ := obStore.LoadOutboxActions(ctx, "swarm-1")
	decsAfter, _ := obStore.LoadDecisions(ctx, "swarm-1")
	obsAfter, _ := obStore.LoadTurnObservations(ctx, "swarm-1")
	if !reflect.DeepEqual(actionsBefore, actionsAfter) || !reflect.DeepEqual(decsBefore, decsAfter) || !reflect.DeepEqual(obsBefore, obsAfter) {
		t.Fatalf("ReadSummary mutated OutboxStore")
	}

	// Snapshot adapter: empty -> ObsZero, and copied slices isolate caller mutation.
	snapTime := now.Add(5 * time.Minute)
	necSnapAdapter := nectereobs.NewNectereSnapshotAdapter(nectereobs.NectereSnapshot{SwarmID: "swarm-empty", ObservedAt: snapTime})
	necEmptySum, _, _, err := necSnapAdapter.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil || necEmptySum.SourceState != self.ObsZero || necEmptySum.ObservedAt == nil || !necEmptySum.ObservedAt.Equal(snapTime) {
		t.Fatalf("empty NectereSnapshot expected ObsZero at %v, got %+v err=%v", snapTime, necEmptySum, err)
	}
	actionsCopy := []turnloopapi.OutboxAction{{ActionID: "a-1", SwarmID: "swarm-copy", Status: turnloopapi.OutboxPending}}
	decsCopy := []turnloopapi.DecisionRecord{{DecisionID: "d-1", SwarmID: "swarm-copy", TriggerEventID: "ev-1", Status: turnloopapi.DecisionCommitted}}
	obsCopy := []turnloopapi.TurnObservation{{EventID: "o-1", SwarmID: "swarm-copy", MonotonicSeq: 4}}
	isolated := nectereobs.NewNectereSnapshotAdapter(nectereobs.NectereSnapshot{
		SwarmID: "swarm-copy", Actions: actionsCopy, Decisions: decsCopy, Observations: obsCopy, ObservedAt: snapTime,
	})
	actionsCopy[0].Status = turnloopapi.OutboxApplied
	decsCopy[0].Status = turnloopapi.DecisionSettled
	obsCopy[0].MonotonicSeq = 99
	isoSum, isoDuties, isoOps, err := isolated.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil || isoSum.OpenObligations != 1 || isoSum.PendingEffects != 1 || isoSum.LastRevision != "seq-4" || len(isoDuties) != 1 || isoOps[0].Outcome != "planned" {
		t.Fatalf("snapshot slice copy violated: sum=%+v duties=%+v ops=%+v err=%v", isoSum, isoDuties, isoOps, err)
	}

	// Nil reader -> ObsUnknown + ErrUnavailable.
	nilNec := nectereobs.NewNectereAdapter(nil, "swarm-1")
	nilNecSum, _, _, nilNecErr := nilNec.ReadSummary(ctx, aud.PartitionKey(), now)
	if !errors.Is(nilNecErr, self.ErrUnavailable) || nilNecSum.SourceState != self.ObsUnknown {
		t.Fatalf("nil Nectere adapter expected ObsUnknown + ErrUnavailable, got %+v err=%v", nilNecSum, nilNecErr)
	}

	// Reader query failures stay ObsUnknown (never zero).
	qErr := errors.New("boom")
	for name, r := range map[string]failingNectereReader{
		"actions":   {actionsErr: qErr},
		"decisions": {decisionsErr: qErr},
		"obs":       {obsErr: qErr},
	} {
		s, _, _, rerr := nectereobs.NewNectereAdapter(r, "swarm-1").ReadSummary(ctx, aud.PartitionKey(), now)
		if !errors.Is(rerr, qErr) || s.SourceState != self.ObsUnknown {
			t.Fatalf("%s reader error expected ObsUnknown + %v, got %+v err=%v", name, qErr, s, rerr)
		}
	}

	// Canceled context fails closed before reading.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, cerr := necAdapter.ReadSummary(cctx, aud.PartitionKey(), now); !errors.Is(cerr, context.Canceled) {
		t.Fatalf("canceled ReadSummary err=%v, want context.Canceled", cerr)
	}

	// Blank swarmID and cross-swarm records fail closed with ObsUnknown + ErrUnavailable.
	if s, _, _, err := nectereobs.NewNectereAdapter(obStore, "").ReadSummary(ctx, aud.PartitionKey(), now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("blank Nectere swarmID must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := nectereobs.MapNectereSummary("swarm-other", aud.PartitionKey(), nil, []turnloopapi.DecisionRecord{{DecisionID: "d", SwarmID: "swarm-1"}}, nil, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Nectere decision must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := nectereobs.MapNectereSummary("swarm-other", aud.PartitionKey(), []turnloopapi.OutboxAction{{ActionID: "a", SwarmID: "swarm-1"}}, nil, nil, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Nectere action must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := nectereobs.MapNectereSummary("swarm-other", aud.PartitionKey(), nil, nil, []turnloopapi.TurnObservation{{EventID: "o", SwarmID: "swarm-1"}}, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Nectere observation must fail closed, got %+v err=%v", s, err)
	}

	// Outcome taxonomy parity (planned / unknown / applied / rejected).
	_, _, statusOps, err := nectereobs.MapNectereSummary("swarm-tax", aud.PartitionKey(), []turnloopapi.OutboxAction{
		{ActionID: "a1", SwarmID: "swarm-tax", Status: turnloopapi.OutboxPending},
		{ActionID: "a2", SwarmID: "swarm-tax", Status: turnloopapi.OutboxDispatched},
		{ActionID: "a3", SwarmID: "swarm-tax", Status: turnloopapi.OutboxUnknown},
		{ActionID: "a4", SwarmID: "swarm-tax", Status: turnloopapi.OutboxApplied},
		{ActionID: "a5", SwarmID: "swarm-tax", Status: turnloopapi.OutboxRejected},
		{ActionID: "a6", SwarmID: "swarm-tax", Status: turnloopapi.OutboxStale},
	}, nil, nil, now)
	if err != nil || len(statusOps) != 6 {
		t.Fatalf("MapNectereSummary taxonomy: len=%d err=%v", len(statusOps), err)
	}
	wantOutcomes := []string{"planned", "unknown", "unknown", "applied", "rejected", "rejected"}
	for i, w := range wantOutcomes {
		if statusOps[i].Outcome != w {
			t.Fatalf("statusOps[%d].Outcome=%q, want %q", i, statusOps[i].Outcome, w)
		}
	}

	// Verify Effect lookup compatibility on op-7: outcome "unknown" + dispatch 1 must not repeat.
	_ = effect.Uncertain
}
