package adaptertest

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/memory"
)

// OpenTempReviewWatchStore opens a temporary real reviewwatch.SQLiteStore and
// registers Close cleanup on t.
func OpenTempReviewWatchStore(t *testing.T, opts reviewwatch.SQLiteOptions) (*reviewwatch.SQLiteStore, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "eventum-contract.db")
	st, err := reviewwatch.OpenSQLite(t.Context(), dbPath, opts)
	if err != nil {
		t.Fatalf("reviewwatch.OpenSQLite(%q) failed: %v", dbPath, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dbPath
}

// EventumTarget binds the real adapters/eventum receiver and reviewwatch SQLite
// store to RunContractSuite / RunObligationHostCrashRecovery.
func EventumTarget() Target {
	return Target{
		Name:         "eventum",
		Capabilities: EventumProfileCapabilities(),
		NewNilStoreReceiver: func() error {
			_, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{})
			return err
		},
		OpenReceiver: func(t *testing.T, opts ReceiverOptions) (ReceiverWithExecs, func()) {
			t.Helper()
			st, err := reviewwatch.OpenSQLite(t.Context(), opts.StorePath, reviewwatch.SQLiteOptions{Clock: opts.Clock})
			if err != nil {
				t.Fatalf("reviewwatch.OpenSQLite(%q) failed: %v", opts.StorePath, err)
			}
			var faults *adaeventum.Faults
			if opts.FaultBeforePort != nil || opts.FaultAfterPort != nil {
				faults = &adaeventum.Faults{
					AfterPrepareBeforeResolve: opts.FaultBeforePort,
					AfterSentBeforeResolve:    opts.FaultAfterPort,
				}
			}
			rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store:               st,
				Port:                opts.Port,
				Clock:               opts.Clock,
				DefaultSwarmID:      opts.DefaultSwarmID,
				CallerPrincipal:     opts.CallerPrincipal,
				DefaultCost:         opts.DefaultCost,
				DisableDurableDedup: opts.DisableDurableDedup,
				Faults:              faults,
			})
			if err != nil {
				_ = st.Close()
				t.Fatalf("adaeventum.NewReceiver() failed: %v", err)
			}
			return rx, func() { _ = st.Close() }
		},
		MakePayload: func(t *testing.T, swarmID string, proj *evnectere.ReviewSlotProjection, variant string) string {
			t.Helper()
			var p adaeventum.RepairPayload
			if proj != nil {
				p = adaeventum.RepairPayload{
					SwarmID:            swarmID,
					Subject:            &proj.Subject,
					Slot:               &proj.Slot,
					ExpectedEpoch:      proj.Epoch,
					ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
					ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
					ReasonRef:          "contract:" + variant,
				}
			} else {
				p = adaeventum.RepairPayload{
					SwarmID:            swarmID,
					TaskName:           "task-" + variant,
					SlotID:             "slot-1",
					ExpectedEpoch:      1,
					ExpectedAssignment: "asg-" + variant,
					ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
					ReasonRef:          "contract:" + variant,
				}
			}
			raw, err := json.Marshal(p)
			if err != nil {
				t.Fatalf("json.Marshal(RepairPayload) failed: %v", err)
			}
			return string(raw)
		},
		OpenPagedSource: func(t *testing.T, opts PagedSourceOptions) (memory.PagedSource, error) {
			t.Helper()
			return adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
				StorePath: opts.StorePath,
				SwarmID:   opts.SwarmID,
				Audience:  opts.Audience,
			})
		},
		SeedPagedStore: func(t *testing.T, storePath, swarmID string) (int, string, func(t *testing.T)) {
			t.Helper()
			clk := NewFixedClock(time.Time{})
			st, err := reviewwatch.OpenSQLite(t.Context(), storePath, reviewwatch.SQLiteOptions{Clock: clk})
			if err != nil {
				t.Fatalf("OpenSQLite(%q) failed: %v", storePath, err)
			}
			rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store:          st,
				Clock:          clk,
				DefaultSwarmID: swarmID,
				DefaultCost:    5,
			})
			if err != nil {
				_ = st.Close()
				t.Fatalf("NewReceiver(seed) failed: %v", err)
			}
			for _, op := range []string{"seed-closed-1", "seed-closed-2"} {
				p, _ := json.Marshal(adaeventum.RepairPayload{SwarmID: swarmID, TaskName: "task-" + op, SlotID: "slot-" + op})
				if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: op, Payload: string(p), MaxCost: 10}); err != nil {
					_ = st.Close()
					t.Fatalf("seed Send(%q) failed: %v", op, err)
				}
			}
			rxOpen, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store:          st,
				Clock:          clk,
				DefaultSwarmID: swarmID,
				DefaultCost:    5,
				Faults: &adaeventum.Faults{
					AfterPrepareBeforeResolve: func(context.Context, string) error { return errors.New("keep open") },
				},
			})
			if err != nil {
				_ = st.Close()
				t.Fatalf("NewReceiver(seedOpen) failed: %v", err)
			}
			pOpen, _ := json.Marshal(adaeventum.RepairPayload{SwarmID: swarmID, TaskName: "task-open", SlotID: "slot-open"})
			if _, err := rxOpen.Send(t.Context(), ada.OutboxSlot{OperationID: "seed-open-1", Payload: string(pOpen), MaxCost: 10}); err == nil {
				_ = st.Close()
				t.Fatal("expected hold-open error during seed")
			}
			if err := st.Close(); err != nil {
				t.Fatalf("close seed store failed: %v", err)
			}
			closeOpen := func(t *testing.T) {
				t.Helper()
				s2, err := reviewwatch.OpenSQLite(t.Context(), storePath, reviewwatch.SQLiteOptions{Clock: clk})
				if err != nil {
					t.Fatalf("reopen seed store failed: %v", err)
				}
				defer func() { _ = s2.Close() }()
				in, found, err := s2.GetRepairIntent(t.Context(), "seed-open-1")
				if err != nil || !found {
					t.Fatalf("GetRepairIntent(seed-open-1) = (found=%v, err=%v)", found, err)
				}
				in.Status = reviewwatch.IntentResolved
				in.Outcome = evnectere.RepairApplied
				in.AttemptCount++
				in.UpdatedAt = clk.Now().Add(time.Minute)
				if err := s2.SaveRepairIntent(t.Context(), in); err != nil {
					t.Fatalf("SaveRepairIntent(closeOpen) failed: %v", err)
				}
			}
			return 6, "eventum:intent:seed-open-1", closeOpen
		},
	}
}
