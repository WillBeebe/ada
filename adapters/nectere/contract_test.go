package nectere_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	_ "modernc.org/sqlite"
)

func nectereContractTarget(baseSwarm string) adaptertest.Target {
	return adaptertest.Target{
		Name: "nectere",
		Capabilities: adaptertest.Capabilities{
			SupportsDigestConflict:              false,
			PrePortFaultProvesAbsentWithoutPort: false,
			AllowsTerminalSendReplay:            false,
			ValidatesPayloadBeforeDedup:         false,
			TrimsOperationID:                    true,
			RejectsUnknownRepairOutcome:         true,
			ExpectedLocalReceiptPrefix:          "nectere-ob:",
			ExpectedPortReceiptPrefix:           "nectere-rp:",
		},
		NewNilStoreReceiver: func() error {
			_, err := adanectere.NewReceiver(adanectere.ReceiverConfig{})
			return err
		},
		OpenReceiver: func(t *testing.T, opts adaptertest.ReceiverOptions) (adaptertest.ReceiverWithExecs, func()) {
			t.Helper()
			ob, err := turnloopapi.OpenOutboxStore(t.Context(), opts.StorePath)
			if err != nil {
				t.Fatalf("turnloopapi.OpenOutboxStore(%q) failed: %v", opts.StorePath, err)
			}
			var faults *adanectere.Faults
			if opts.FaultBeforePort != nil || opts.FaultAfterPort != nil {
				faults = &adanectere.Faults{
					AfterOutboxDispatch:    opts.FaultBeforePort,
					AfterPortBeforePersist: opts.FaultAfterPort,
				}
			}
			swarmID := opts.DefaultSwarmID
			if swarmID == "" {
				swarmID = baseSwarm
			}
			rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
				Outbox:              ob,
				ReviewPort:          opts.Port,
				Clock:               opts.Clock,
				DefaultSwarmID:      swarmID,
				CallerPrincipal:     opts.CallerPrincipal,
				DefaultCost:         opts.DefaultCost,
				DisableDurableDedup: opts.DisableDurableDedup,
				Faults:              faults,
			})
			if err != nil {
				_ = ob.Close()
				t.Fatalf("adanectere.NewReceiver() failed: %v", err)
			}
			return rx, func() { _ = ob.Close() }
		},
		MakePayload: func(t *testing.T, swarmID string, proj *evnectere.ReviewSlotProjection, variant string) string {
			t.Helper()
			if variant == "" {
				variant = "primary"
			}
			ap := adanectere.ActionPayload{
				SwarmID:   swarmID,
				ReasonRef: "contract-" + variant,
			}
			if proj != nil {
				ap.Subject = &proj.Subject
				ap.Slot = &proj.Slot
				ap.ExpectedEpoch = proj.Epoch
				ap.ExpectedAssignment = proj.CurrentAssignment.AssignmentID
				ap.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
			} else {
				ap.TaskName = "task-" + variant
				ap.SlotID = "slot-" + variant
				ap.SubjectDigest = "sha256:" + variant
			}
			raw, err := json.Marshal(ap)
			if err != nil {
				t.Fatalf("json.Marshal(ActionPayload) failed: %v", err)
			}
			return string(raw)
		},
		OpenPagedSource: func(_ *testing.T, opts adaptertest.PagedSourceOptions) (memory.PagedSource, error) {
			return adanectere.NewPagedSource(adanectere.PagedSourceConfig{
				OutboxPath: opts.StorePath,
				ReviewPort: opts.Port,
				SwarmID:    opts.SwarmID,
				Audience:   opts.Audience,
			})
		},
		SeedPagedStore: func(t *testing.T, storePath, swarmID string) (int, string, func(t *testing.T)) {
			t.Helper()
			ctx := t.Context()
			ob, err := turnloopapi.OpenOutboxStore(ctx, storePath)
			if err != nil {
				t.Fatalf("SeedPagedStore: OpenOutboxStore failed: %v", err)
			}
			now := time.Date(2026, 12, 24, 12, 30, 0, 0, time.UTC)

			commitAct := func(opID, taskName string, offset time.Duration, apply *turnloopapi.ApplyStatus, ref string) {
				t.Helper()
				decID := adanectere.DecisionIDForOperation(opID)
				ts := now.Add(offset)
				if _, _, err := ob.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
					DecisionID:     decID,
					ActionID:       opID,
					SwarmID:        swarmID,
					TaskName:       taskName,
					ReviewID:       "slot-" + opID,
					PlanHead:       "head-" + opID,
					TriggerEventID: "trig-" + opID,
					SubjectDigest:  "sha256:" + opID,
					TaskGeneration: 1,
					Now:            ts,
				}); err != nil {
					t.Fatalf("CommitVerificationAction(%s): %v", opID, err)
				}
				if _, err := ob.MarkActionDispatched(ctx, decID, opID, ts.Add(time.Second)); err != nil {
					t.Fatalf("MarkActionDispatched(%s): %v", opID, err)
				}
				if apply != nil {
					if err := ob.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
						DecisionID: decID,
						ActionID:   opID,
						Status:     *apply,
						ReceiptRef: ref,
						RecordedAt: ts.Add(2 * time.Second),
					}); err != nil {
						t.Fatalf("RecordActionOutcome(%s): %v", opID, err)
					}
				}
			}

			applied := turnloopapi.ApplyApplied
			rejected := turnloopapi.ApplyRejected
			// Put the still-open action first so its Seq <= HighWaterSeq in BuildGeneration,
			// exercising late closure via PageCursor.OpenKeys when closed before generation 2.
			openOp := "seed-op-open"
			commitAct(openOp, "task-open", 0, nil, "")
			commitAct("seed-op-applied", "task-applied", 10*time.Second, &applied, "sha256:seed-app")
			commitAct("seed-op-rejected", "task-rejected", 20*time.Second, &rejected, "sha256:seed-rej")
			if err := ob.CommitTurnObservation(ctx, turnloopapi.TurnObservation{
				Source:             "driver",
				EventID:            "seed-obs-1",
				SwarmID:            swarmID,
				Runtime:            "leaseworker",
				SessionIncarnation: "inc-seed",
				MemberName:         "w1",
				MemberRole:         "worker",
				LogicalTurnID:      "turn-seed-1",
				Phase:              "post_turn",
				MonotonicSeq:       1,
				ObservedAt:         now.Add(30 * time.Second),
			}); err != nil {
				t.Fatalf("CommitTurnObservation: %v", err)
			}
			_ = ob.Close()

			openKey := "nectere:action:" + adanectere.DecisionIDForOperation(openOp) + ":" + openOp
			closeOpen := func(t *testing.T) {
				t.Helper()
				reopen, err := turnloopapi.OpenOutboxStore(t.Context(), storePath)
				if err != nil {
					t.Fatalf("closeOpen OpenOutboxStore: %v", err)
				}
				defer func() { _ = reopen.Close() }()
				if err := reopen.RecordActionOutcome(t.Context(), turnloopapi.ActionOutcome{
					DecisionID: adanectere.DecisionIDForOperation(openOp),
					ActionID:   openOp,
					Status:     turnloopapi.ApplyApplied,
					ReceiptRef: "sha256:late-close",
					RecordedAt: now.Add(40 * time.Second),
				}); err != nil {
					t.Fatalf("closeOpen RecordActionOutcome: %v", err)
				}
			}
			// 3 actions + 3 decisions + 1 observation = 7 records.
			return 7, openKey, closeOpen
		},
	}
}

func TestNectereSharedContractSuite(t *testing.T) {
	loopbacktest.RunContractSuite(t, nectereContractTarget("swm-nectere-contract"))
}

func openRawOutboxSQLite(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	dsn := "file:" + filepath.ToSlash(dbPath) +
		"?_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open(sqlite, %q): %v", dbPath, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func makeContractPayload(t *testing.T, p adanectere.ActionPayload) string {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("json.Marshal(ActionPayload): %v", err)
	}
	return string(raw)
}

func TestNectereContractCompositeKeysPayloadFallbacksAndStatuses(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 24, 13, 0, 0, 0, time.UTC))
	outboxPath := filepath.Join(t.TempDir(), "outbox.db")
	ob, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
	if err != nil {
		t.Fatalf("OpenOutboxStore: %v", err)
	}
	defer func() { _ = ob.Close() }()

	rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          ob,
		Clock:           clk,
		DefaultSwarmID:  "swm-native",
		CallerPrincipal: "ada-native",
		DefaultCost:     14,
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}

	// 1. Nested Subject/Slot fallback in ActionPayload + composite PK (DecisionIDForOperation(opID), opID).
	nestedPayload := makeContractPayload(t, adanectere.ActionPayload{
		Subject: &evnectere.ReviewSubject{
			SwarmID:         "swm-nested",
			TaskName:        "task-nested",
			SubjectDigest:   "sha256:nested",
			Generation:      2,
			RequiresWitness: true,
		},
		Slot: &evnectere.ReviewSlotRef{
			SlotID:         "slot-nested",
			Role:           "witness",
			RequiredFamily: "fam-a",
			PinnedReviewer: "rev-1",
		},
	})
	rcptA, err := rx.Send(ctx, ada.OutboxSlot{
		OperationID: "op-comp-a",
		DecisionID:  "ada-external-dec",
		SlotName:    "slot-a",
		ActionKind:  "repair",
		Payload:     nestedPayload,
		MaxCost:     20,
	})
	if err != nil || !rcptA.Applied || rcptA.ActualCost != 14 {
		t.Fatalf("Send(nested op-comp-a) = (%+v, %v), want Applied cost=14", rcptA, err)
	}
	actA, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation("op-comp-a"), "op-comp-a")
	if err != nil || !ok || actA.SwarmID != "swm-nested" || actA.TaskName != "task-nested" || actA.ReviewID != "slot-nested" {
		t.Fatalf("LookupAction(op-comp-a) = (%+v, %v, %v), want swm-nested/task-nested/slot-nested", actA, ok, err)
	}
	// Missing decision/action pair under same actionID stays isolated cleanly.
	if _, otherOK, err := ob.LookupAction(ctx, "wrong-decision-id", "op-comp-a"); err != nil || otherOK {
		t.Fatalf("LookupAction(wrong decision) = (%v, %v), want (false, nil)", otherOK, err)
	}

	// 2. Pending outbox row -> Lookup returns ProvenAbsent.
	opPending := "op-status-pending"
	if _, _, err := ob.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID:     adanectere.DecisionIDForOperation(opPending),
		ActionID:       opPending,
		SwarmID:        "swm-native",
		TaskName:       "task-pending",
		ReviewID:       "slot-pending",
		PlanHead:       "head-p",
		TriggerEventID: "trig-pending",
		Now:            clk.Now(),
	}); err != nil {
		t.Fatalf("CommitVerificationAction(pending): %v", err)
	}
	if lk, rcpt, err := rx.Lookup(ctx, opPending); err != nil || lk != effect.ProvenAbsent || rcpt != (ada.DeliveryReceipt{}) {
		t.Fatalf("Lookup(OutboxPending) = (%q, %+v, %v), want ProvenAbsent", lk, rcpt, err)
	}

	// 3. Stale outbox row -> Lookup returns Rejected (cost=0) and Send dedup returns Rejected (cost=0).
	opStale := "op-status-stale"
	if _, _, err := ob.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID:     adanectere.DecisionIDForOperation(opStale),
		ActionID:       opStale,
		SwarmID:        "swm-native",
		TaskName:       "task-stale",
		ReviewID:       "slot-stale",
		PlanHead:       "head-s",
		TriggerEventID: "trig-stale",
		Now:            clk.Now(),
	}); err != nil {
		t.Fatalf("CommitVerificationAction(stale): %v", err)
	}
	if _, err := ob.MarkActionDispatched(ctx, adanectere.DecisionIDForOperation(opStale), opStale, clk.Now()); err != nil {
		t.Fatalf("MarkActionDispatched(stale): %v", err)
	}
	if err := ob.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: adanectere.DecisionIDForOperation(opStale),
		ActionID:   opStale,
		Status:     turnloopapi.ApplyStale,
		ReceiptRef: "sha256:stale-ref",
		RecordedAt: clk.Now(),
	}); err != nil {
		t.Fatalf("RecordActionOutcome(stale): %v", err)
	}
	if lk, rcpt, err := rx.Lookup(ctx, opStale); err != nil || lk != effect.Rejected || !rcpt.Rejected || rcpt.ActualCost != 0 {
		t.Fatalf("Lookup(OutboxStale) = (%q, %+v, %v), want Rejected cost=0", lk, rcpt, err)
	}
	if rcpt, err := rx.Send(ctx, ada.OutboxSlot{OperationID: opStale, MaxCost: 50}); err != nil || !rcpt.Rejected || rcpt.ActualCost != 0 {
		t.Fatalf("Send(OutboxStale dedup) = (%+v, %v), want Rejected cost=0", rcpt, err)
	}
	if rx.Executions(opStale) != 0 {
		t.Fatalf("Executions(opStale) = %d, want 0", rx.Executions(opStale))
	}

	// 4. OutboxDispatched without port -> Uncertain; OutboxUnknown without port -> Uncertain; with port -> reconciles.
	opDisp := "op-status-dispatched"
	if _, _, err := ob.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID:     adanectere.DecisionIDForOperation(opDisp),
		ActionID:       opDisp,
		SwarmID:        "swm-native",
		TaskName:       "task-disp",
		ReviewID:       "slot-disp",
		PlanHead:       "head-d",
		TriggerEventID: "trig-disp",
		Now:            clk.Now(),
	}); err != nil {
		t.Fatalf("CommitVerificationAction(disp): %v", err)
	}
	if _, err := ob.MarkActionDispatched(ctx, adanectere.DecisionIDForOperation(opDisp), opDisp, clk.Now()); err != nil {
		t.Fatalf("MarkActionDispatched(disp): %v", err)
	}
	if lk, _, err := rx.Lookup(ctx, opDisp); err != nil || lk != effect.Uncertain {
		t.Fatalf("Lookup(OutboxDispatched, port=nil) = (%q, %v), want Uncertain", lk, err)
	}

	opUnk := "op-status-unknown"
	if _, _, err := ob.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID:     adanectere.DecisionIDForOperation(opUnk),
		ActionID:       opUnk,
		SwarmID:        "swm-native",
		TaskName:       "task-unk",
		ReviewID:       "slot-unk",
		PlanHead:       "head-u",
		TriggerEventID: "trig-unk",
		Now:            clk.Now(),
	}); err != nil {
		t.Fatalf("CommitVerificationAction(unk): %v", err)
	}
	if err := ob.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: adanectere.DecisionIDForOperation(opUnk),
		ActionID:   opUnk,
		Status:     turnloopapi.ApplyUnknown,
		RecordedAt: clk.Now(),
	}); err != nil {
		t.Fatalf("RecordActionOutcome(unk): %v", err)
	}
	if lk, _, err := rx.Lookup(ctx, opUnk); err != nil || lk != effect.Uncertain {
		t.Fatalf("Lookup(OutboxUnknown, port=nil) = (%q, %v), want Uncertain", lk, err)
	}

	stub := adaptertest.NewStubReviewPort(evnectere.RepairApplied, "sha256:healed-unknown")
	req, err := evnectere.NewRepairPendingSlotRequest(opUnk, evnectere.ReviewSubject{
		SwarmID: "swm-native", TaskName: "task-unk", SubjectDigest: "sha256:unk", Generation: 1, RequiresWitness: true,
	}, evnectere.ReviewSlotRef{SlotID: "slot-unk", Role: "witness"}, 1, "asg-unk", "loss-unk")
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest: %v", err)
	}
	if _, err := stub.RepairPendingSlot(ctx, req); err != nil {
		t.Fatalf("stub.RepairPendingSlot: %v", err)
	}
	rxWithPort, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: ob, ReviewPort: stub, Clock: clk, DefaultSwarmID: "swm-native", DefaultCost: 14,
	})
	if err != nil {
		t.Fatalf("NewReceiver(with port): %v", err)
	}
	if lk, rcpt, err := rxWithPort.Lookup(ctx, opUnk); err != nil || lk != effect.Applied || rcpt.ReceiptRef != "sha256:healed-unknown" {
		t.Fatalf("Lookup(OutboxUnknown, port!=nil) = (%q, %+v, %v), want Applied/healed", lk, rcpt, err)
	}
	healedUnk, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opUnk), opUnk)
	if err != nil || !ok || healedUnk.Status != turnloopapi.OutboxApplied {
		t.Fatalf("healed OutboxUnknown row = (%+v, %v, %v), want OutboxApplied", healedUnk, ok, err)
	}

	// 5. DisableDurableDedup=true fails closed on terminal OutboxApplied conflict (ErrIllegalTransition).
	rxNoDedup, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:              ob,
		Clock:               clk,
		DefaultSwarmID:      "swm-native",
		DefaultCost:         14,
		DisableDurableDedup: true,
	})
	if err != nil {
		t.Fatalf("NewReceiver(noDedup): %v", err)
	}
	if _, rerr := rxNoDedup.Send(ctx, ada.OutboxSlot{OperationID: "op-comp-a", MaxCost: 20}); rerr == nil || !strings.Contains(rerr.Error(), "already terminal") {
		t.Fatalf("non-dedup terminal replay err = %v, want already terminal conflict", rerr)
	}
}

type recordedHTTPExchange struct {
	Method string
	Path   string
	Status int
}

type recordingRoundTripper struct {
	base      http.RoundTripper
	mu        sync.Mutex
	exchanges []recordedHTTPExchange
}

func (r *recordingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := r.base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(req)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	r.mu.Lock()
	r.exchanges = append(r.exchanges, recordedHTTPExchange{
		Method: req.Method,
		Path:   req.URL.Path,
		Status: status,
	})
	r.mu.Unlock()
	return resp, err
}

func (r *recordingRoundTripper) Exchanges() []recordedHTTPExchange {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.exchanges)
}

func TestNectereContractLoopbackConflicts(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 24, 13, 15, 0, 0, time.UTC))

	t.Run("stale_epoch_and_assignment_after_prior_repair", func(t *testing.T) {
		lp := loopbacktest.StartLoopbackPort(t, "ada-conflict-1", "conflict-token-1")
		proj := lp.CreateRepairableSlot(t, "task-conflict-slot", "deliv-conflict", "loss_conflict")

		ob, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "conflict-epoch.db"))
		if err != nil {
			t.Fatalf("OpenOutboxStore: %v", err)
		}
		defer func() { _ = ob.Close() }()

		cp := adaptertest.NewCountingReviewPort(lp.Client)
		rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox:          ob,
			ReviewPort:      cp,
			Clock:           clk,
			DefaultSwarmID:  lp.SwarmID,
			CallerPrincipal: lp.Principal,
			DefaultCost:     15,
		})
		if err != nil {
			t.Fatalf("NewReceiver: %v", err)
		}

		stalePayload := makeContractPayload(t, adanectere.ActionPayload{
			SwarmID:            lp.SwarmID,
			Subject:            &proj.Subject,
			Slot:               &proj.Slot,
			ExpectedEpoch:      proj.Epoch,
			ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
			ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
			ReasonRef:          "first-repair",
		})
		// op-1 succeeds and advances epoch/assignment on the real Nectere ReviewHost.
		r1, err := rx.Send(ctx, ada.OutboxSlot{OperationID: "op-conf-1", Payload: stalePayload, MaxCost: 25})
		if err != nil || !r1.Applied || r1.ActualCost != 15 {
			t.Fatalf("first Send = (%+v, %v), want Applied cost=15", r1, err)
		}

		// op-2 targets the same slot using the now-stale (Epoch, AssignmentID) -> live port returns RepairBlocked.
		r2, err := rx.Send(ctx, ada.OutboxSlot{OperationID: "op-conf-2", Payload: stalePayload, MaxCost: 25})
		if err != nil || !r2.Rejected || r2.Applied || r2.ActualCost != 0 {
			t.Fatalf("conflicting Send = (%+v, %v), want Rejected ActualCost=0", r2, err)
		}
		act2, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation("op-conf-2"), "op-conf-2")
		if err != nil || !ok || act2.Status != turnloopapi.OutboxRejected {
			t.Fatalf("outbox(op-conf-2) = (%+v, %v, %v), want OutboxRejected", act2, ok, err)
		}
		if lk, lrcpt, lerr := rx.Lookup(ctx, "op-conf-2"); lerr != nil || lk != effect.Rejected || lrcpt.ActualCost != 0 {
			t.Fatalf("Lookup(op-conf-2) = (%q, %+v, %v), want Rejected cost=0", lk, lrcpt, lerr)
		}
	})

	t.Run("shared_opid_canonical_digest_conflict_409", func(t *testing.T) {
		lp := loopbacktest.StartLoopbackPort(t, "ada-conflict-2", "conflict-token-2")
		proj1 := lp.CreateRepairableSlot(t, "task-digest-1", "deliv-d1", "loss_d1")
		proj2 := lp.CreateRepairableSlot(t, "task-digest-2", "deliv-d2", "loss_d2")

		ob1, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "ob1.db"))
		if err != nil {
			t.Fatalf("OpenOutboxStore(1): %v", err)
		}
		defer func() { _ = ob1.Close() }()
		ob2, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "ob2.db"))
		if err != nil {
			t.Fatalf("OpenOutboxStore(2): %v", err)
		}
		defer func() { _ = ob2.Close() }()

		baseHTTP := lp.Server.Client()
		recorder := &recordingRoundTripper{base: baseHTTP.Transport}
		recClient := &http.Client{
			Transport: recorder,
			Timeout:   baseHTTP.Timeout,
		}
		port2, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
			BaseURL:         lp.Server.URL,
			BearerToken:     lp.Bearer,
			CallerPrincipal: lp.Principal,
			HTTPClient:      recClient,
		})
		if err != nil {
			t.Fatalf("NewHTTPReviewClient(recorder): %v", err)
		}

		rx1, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob1, ReviewPort: lp.Client, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 10,
		})
		rx2, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob2, ReviewPort: port2, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 10,
		})

		sharedOp := "op-shared-effect-key"
		p1 := makeContractPayload(t, adanectere.ActionPayload{
			SwarmID: lp.SwarmID, Subject: &proj1.Subject, Slot: &proj1.Slot,
			ExpectedEpoch: proj1.Epoch, ExpectedAssignment: proj1.CurrentAssignment.AssignmentID,
			ReasonCode: evnectere.RepairReasonConfirmedTerminalLoss, ReasonRef: "payload-1",
		})
		p2 := makeContractPayload(t, adanectere.ActionPayload{
			SwarmID: lp.SwarmID, Subject: &proj2.Subject, Slot: &proj2.Slot,
			ExpectedEpoch: proj2.Epoch, ExpectedAssignment: proj2.CurrentAssignment.AssignmentID,
			ReasonCode: evnectere.RepairReasonConfirmedTerminalLoss, ReasonRef: "payload-2",
		})

		if rcpt, err := rx1.Send(ctx, ada.OutboxSlot{OperationID: sharedOp, Payload: p1, MaxCost: 20}); err != nil || !rcpt.Applied {
			t.Fatalf("rx1.Send = (%+v, %v), want Applied", rcpt, err)
		}
		// Distinct outbox using identical opID with different canonical payload MUST hit HTTP 409 effect_key conflict.
		_, sendErr := rx2.Send(ctx, ada.OutboxSlot{OperationID: sharedOp, Payload: p2, MaxCost: 20})
		if sendErr == nil {
			t.Fatal("rx2.Send(conflicting digest on shared EffectKey) succeeded, want HTTP 409 conflict error")
		}
		exchanges := recorder.Exchanges()
		if len(exchanges) != 1 || exchanges[0].Method != http.MethodPost || exchanges[0].Path != "/api/review-port/repairs" || exchanges[0].Status != http.StatusConflict {
			t.Fatalf("loopback HTTP exchanges for conflicting repair = %+v, want single POST /api/review-port/repairs status %d", exchanges, http.StatusConflict)
		}
		var ce *evcontract.Error
		if !errors.As(sendErr, &ce) || ce.Kind != evcontract.ErrKindConflict || ce.Reason != evcontract.ReasonReceiptMismatch || !strings.Contains(sendErr.Error(), "effect_key conflict") {
			t.Fatalf("rx2.Send err = %v (ce=%+v), want ErrKindConflict/ReasonReceiptMismatch effect_key conflict", sendErr, ce)
		}
		row2, ok, err := ob2.LookupAction(ctx, adanectere.DecisionIDForOperation(sharedOp), sharedOp)
		if err != nil || !ok || row2.Status != turnloopapi.OutboxDispatched {
			t.Fatalf("ob2 row after 409 conflict = (%+v, %v, %v), want OutboxDispatched", row2, ok, err)
		}
	})
}

func TestNectereContractHealFailureOracles(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 24, 13, 30, 0, 0, time.UTC))

	// (a) First heal write to action_outbox fails during ObligationHost.ReconcileSending:
	// ObligationHost settles SlotApplied (stopping retries), local action_outbox remains OutboxDispatched,
	// and a later direct rx.Lookup completes local healing with 0 duplicate RepairPendingSlot calls.
	t.Run("action_outbox_heal_failure_recovered_by_direct_lookup", func(t *testing.T) {
		lp := loopbacktest.StartLoopbackPort(t, "ada-heal-a", "heal-token-a")
		proj := lp.CreateRepairableSlot(t, "task-heal-a", "deliv-heal-a", "loss_heal_a")
		cp := adaptertest.NewCountingReviewPort(lp.Client)

		dir := t.TempDir()
		outboxPath := filepath.Join(dir, "heal-a.db")
		obDir := filepath.Join(dir, "ada-ob")
		rawDB := openRawOutboxSQLite(t, outboxPath)

		ob1, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
		if err != nil {
			t.Fatalf("OpenOutboxStore: %v", err)
		}
		crashAP := errors.New("crash after loopback RepairPendingSlot before persist")
		rx1, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob1, ReviewPort: cp, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 11,
			Faults: &adanectere.Faults{AfterPortBeforePersist: func(context.Context, string) error { return crashAP }},
		})

		scope := mater.Scope{Tenant: "catena", Application: "nectere-heal-a", Subject: lp.SwarmID, Kind: mater.Obligation}
		obStore1, err := ada.OpenDurableStore(obDir, scope, 100)
		if err != nil {
			t.Fatalf("OpenDurableStore: %v", err)
		}
		oh1, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore1, Manifest: adaptertest.TestManifest(scope), Receiver: rx1})
		payload := makeContractPayload(t, adanectere.ActionPayload{
			SwarmID: lp.SwarmID, Subject: &proj.Subject, Slot: &proj.Slot,
			ExpectedEpoch: proj.Epoch, ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
			ReasonCode: evnectere.RepairReasonConfirmedTerminalLoss, ReasonRef: "heal-a",
		})
		key := mater.RequestKey{Scope: scope, AuthSource: "coord", RequestID: "heal-req-a"}
		bind := mater.RequestBinding{Destination: "nectere", Conversation: "c-ha", Purpose: "repair", BodyDigest: "sha256:ha"}
		spec := ada.IntakeSpec{SlotName: "s-ha", ActionKind: "repair", Payload: payload, MaxCost: 20, InputDigest: "sha256:iha"}
		if _, _, err := oh1.Submit(key, bind, spec); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh1.Run(ctx) }()
		adaptertest.WaitSlots(t, obStore1, 1)
		opID := obStore1.Slots()[0].OperationID
		if _, err := oh1.DispatchPlanned(ctx, adaptertest.FinalizedGate(t), mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashAP) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashAP)
		}
		_ = oh1.Drain(ctx)
		_ = <-runErr
		_ = ob1.Close()

		// Fault inject UPDATE action_outbox BEFORE ReconcileSending runs rx2.Lookup.
		if _, err := rawDB.ExecContext(ctx, `
CREATE TRIGGER fail_action_outbox_update BEFORE UPDATE ON action_outbox
BEGIN
	SELECT RAISE(ABORT, 'injected action_outbox heal failure');
END;`); err != nil {
			t.Fatalf("CREATE TRIGGER fail_action_outbox_update: %v", err)
		}

		ob2, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
		if err != nil {
			t.Fatalf("reopen OutboxStore: %v", err)
		}
		defer func() { _ = ob2.Close() }()
		rx2, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob2, ReviewPort: cp, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 11,
		})
		obStore2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore2, Manifest: adaptertest.TestManifest(scope), Receiver: rx2})

		outcomes, err := oh2.ReconcileSending(ctx, true)
		if err != nil {
			t.Fatalf("ReconcileSending: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("outcomes = %+v, want Applied/SlotApplied despite local heal failure", outcomes)
		}
		if !strings.Contains(outcomes[0].HealError, "injected action_outbox heal failure") {
			t.Fatalf("outcomes[0].HealError = %q, want injected action_outbox heal failure", outcomes[0].HealError)
		}
		// Subsequent ReconcileSending does not revisit settled SlotApplied.
		again, err := oh2.ReconcileSending(ctx, true)
		if err != nil || len(again) != 0 {
			t.Fatalf("second ReconcileSending = (%+v, %v), want empty", again, err)
		}
		rowBeforeDrop, ok, err := ob2.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || rowBeforeDrop.Status != turnloopapi.OutboxDispatched {
			t.Fatalf("action_outbox during failed heal = (%+v, %v, %v), want OutboxDispatched", rowBeforeDrop, ok, err)
		}

		// Drop fault trigger and invoke direct rx2.Lookup -> completes healing cleanly.
		if _, err := rawDB.ExecContext(ctx, `DROP TRIGGER fail_action_outbox_update;`); err != nil {
			t.Fatalf("DROP TRIGGER: %v", err)
		}
		lk, rcpt, err := rx2.Lookup(ctx, opID)
		if err != nil || lk != effect.Applied || !rcpt.Applied {
			t.Fatalf("direct rx2.Lookup = (%q, %+v, %v), want Applied", lk, rcpt, err)
		}
		rowHealed, ok, err := ob2.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || rowHealed.Status != turnloopapi.OutboxApplied {
			t.Fatalf("healed action_outbox = (%+v, %v, %v), want OutboxApplied", rowHealed, ok, err)
		}
		decs, err := ob2.LoadDecisions(ctx, lp.SwarmID)
		if err != nil || len(decs) != 1 || decs[0].Status != turnloopapi.DecisionSettled {
			t.Fatalf("healed decisions = (%+v, %v), want 1 DecisionSettled", decs, err)
		}
		if cp.RepairCalls() != 1 || rx2.Executions(opID) != 0 {
			t.Fatalf("duplicate repairs: portRepairs=%d rx2Execs=%d, want 1/0", cp.RepairCalls(), rx2.Executions(opID))
		}
	})

	// (b) Terminal partial commit during Lookup heal: UPDATE action_outbox succeeds (OutboxApplied)
	// while UpdateDecisionStatus(DecisionSettled) fails; Lookup preserves Applied and surfaces
	// ada.ErrLocalHeal wrapping the settle error, and a later direct rx.Lookup short-circuits on
	// OutboxApplied without backfilling DecisionSettled.
	t.Run("partial_commit_decision_settle_failure_not_backfilled", func(t *testing.T) {
		lp := loopbacktest.StartLoopbackPort(t, "ada-heal-b", "heal-token-b")
		proj := lp.CreateRepairableSlot(t, "task-heal-b", "deliv-heal-b", "loss_heal_b")
		cp := adaptertest.NewCountingReviewPort(lp.Client)

		outboxPath := filepath.Join(t.TempDir(), "heal-b.db")
		rawDB := openRawOutboxSQLite(t, outboxPath)
		ob, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
		if err != nil {
			t.Fatalf("OpenOutboxStore: %v", err)
		}
		defer func() { _ = ob.Close() }()

		crashAP := errors.New("crash after loopback RepairPendingSlot before persist")
		var injectCrash bool
		rx, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob, ReviewPort: cp, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
			Faults: &adanectere.Faults{AfterPortBeforePersist: func(context.Context, string) error {
				if injectCrash {
					return crashAP
				}
				return nil
			}},
		})

		opID := "op-heal-partial"
		payload := makeContractPayload(t, adanectere.ActionPayload{
			SwarmID: lp.SwarmID, Subject: &proj.Subject, Slot: &proj.Slot,
			ExpectedEpoch: proj.Epoch, ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
			ReasonCode: evnectere.RepairReasonConfirmedTerminalLoss, ReasonRef: "heal-b",
		})
		injectCrash = true
		if _, err := rx.Send(ctx, ada.OutboxSlot{OperationID: opID, Payload: payload, MaxCost: 20}); !errors.Is(err, crashAP) {
			t.Fatalf("Send err = %v, want %v", err, crashAP)
		}
		injectCrash = false

		// Fail UpdateDecisionStatus while allowing action_outbox UPDATE to commit.
		if _, err := rawDB.ExecContext(ctx, `
CREATE TRIGGER fail_decision_settle BEFORE UPDATE ON decisions
BEGIN
	SELECT RAISE(ABORT, 'injected decisions settle failure');
END;`); err != nil {
			t.Fatalf("CREATE TRIGGER fail_decision_settle: %v", err)
		}

		lk1, rcpt1, err := rx.Lookup(ctx, opID)
		if !errors.Is(err, ada.ErrLocalHeal) || !strings.Contains(err.Error(), "injected decisions settle failure") || lk1 != effect.Applied || !rcpt1.Applied {
			t.Fatalf("Lookup during decision settle failure = (%q, %+v, %v), want Applied with ErrLocalHeal", lk1, rcpt1, err)
		}
		if _, err := rawDB.ExecContext(ctx, `DROP TRIGGER fail_decision_settle;`); err != nil {
			t.Fatalf("DROP TRIGGER: %v", err)
		}

		act, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || act.Status != turnloopapi.OutboxApplied {
			t.Fatalf("action_outbox = (%+v, %v, %v), want OutboxApplied", act, ok, err)
		}
		decsBefore, err := ob.LoadDecisions(ctx, lp.SwarmID)
		if err != nil || len(decsBefore) != 1 || decsBefore[0].Status != turnloopapi.DecisionCommitted {
			t.Fatalf("decisions after partial commit = (%+v, %v), want DecisionCommitted (not settled)", decsBefore, err)
		}

		// Subsequent direct Lookup hits case OutboxApplied (short-circuits cleanly without port calls or DecisionSettled backfill).
		lookupsBefore := cp.LookupCalls()
		lk2, rcpt2, err := rx.Lookup(ctx, opID)
		if err != nil || lk2 != effect.Applied || !rcpt2.Applied {
			t.Fatalf("second direct Lookup = (%q, %+v, %v), want Applied", lk2, rcpt2, err)
		}
		if cp.LookupCalls() != lookupsBefore || cp.RepairCalls() != 1 {
			t.Fatalf("second Lookup called port unnecessarily: lookups %d->%d repairs=%d", lookupsBefore, cp.LookupCalls(), cp.RepairCalls())
		}
		decsAfter, err := ob.LoadDecisions(ctx, lp.SwarmID)
		if err != nil || len(decsAfter) != 1 || decsAfter[0].Status != turnloopapi.DecisionCommitted {
			t.Fatalf("decisions after direct Lookup = (%+v, %v), want unchanged DecisionCommitted", decsAfter, err)
		}
	})
}

func TestNectereContractPagedSourceReviewSnapshotAndUnauthorized(t *testing.T) {
	ctx := t.Context()
	lp := loopbacktest.StartLoopbackPort(t, "ada-paged-port", "paged-token")
	_ = lp.CreateRepairableSlot(t, "task-snap-a", "deliv-sa", "loss_sa")
	_ = lp.CreateRepairableSlot(t, "task-snap-b", "deliv-sb", "loss_sb")

	outboxPath := filepath.Join(t.TempDir(), "paged-snap.db")
	target := nectereContractTarget(lp.SwarmID)
	target.SeedPagedStore(t, outboxPath, lp.SwarmID)

	aud := ada.Audience{Tenant: "catena", Subject: "paged-snap", Principal: lp.Principal, Conversation: "c-snap", Purpose: "audit", Task: "t-snap"}
	entry := memory.SourceEntry{SourceID: "nectere-snap", Placement: "local", Lineage: "lin-snap", Role: memory.RolePrimary, Writer: "nectere", Required: true}
	cp := adaptertest.NewCountingReviewPort(lp.Client)

	src, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: outboxPath,
		ReviewPort: cp,
		SwarmID:    lp.SwarmID,
		Principal:  lp.Principal,
		Audience:   aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource: %v", err)
	}

	collect := func(ps int) ([]string, []string) {
		var keys, kinds []string
		off := 0
		for range 100 {
			pg, rerr := src.ReadPage(ctx, entry, memory.PageCursor{}, off, ps)
			if rerr != nil {
				t.Fatalf("ReadPage(ps=%d, off=%d): %v", ps, off, rerr)
			}
			for _, rec := range pg.Records {
				keys = append(keys, rec.RecordKey)
				kinds = append(kinds, rec.Metadata["kind"])
			}
			if !pg.HasMore {
				break
			}
			off = pg.NextOffset
		}
		return keys, kinds
	}

	keys1, kinds1 := collect(2)
	keysAll, _ := collect(100)
	if !slices.Equal(keys1, keysAll) {
		t.Fatalf("paging across sizes mismatched: ps2=%v vs ps100=%v", keys1, keysAll)
	}
	for _, wantKind := range []string{"turnloop_action", "turnloop_decision", "turn_observation", "review_port_slot"} {
		if !slices.Contains(kinds1, wantKind) {
			t.Fatalf("missing kind %q in paged snapshot kinds=%v", wantKind, kinds1)
		}
	}

	unauthSrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: outboxPath,
		ReviewPort: lp.NewUnauthorizedClient(t, "wrong-paged-token"),
		SwarmID:    lp.SwarmID,
		Principal:  lp.Principal,
		Audience:   aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(unauth): %v", err)
	}
	if pg, rerr := unauthSrc.ReadPage(ctx, entry, memory.PageCursor{}, 0, 16); rerr == nil || !pg.Inaccessible {
		t.Fatalf("unauthorized ReadPage = (%+v, %v), want Inaccessible=true and error", pg, rerr)
	}
	_ = fmt.Sprintf("verified %d keys", len(keys1))
}
