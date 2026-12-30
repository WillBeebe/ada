package nectere_test

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	"github.com/WillBeebe/ada/adapters/internal/delivery"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

// TestA06_ExportedSurfaceSignaturesPreserved locks the exported constructors,
// helpers, methods, type aliases, sentinels, and interfaces of adapters/nectere
// so extraction into the AN nested module preserves the public contract.
func TestA06_ExportedSurfaceSignaturesPreserved(t *testing.T) {
	var (
		_ func(adanectere.ReceiverConfig) (*adanectere.Receiver, error)                                                                              = adanectere.NewReceiver
		_ func(adanectere.PagedSourceConfig) (*adanectere.PagedSource, error)                                                                        = adanectere.NewPagedSource
		_ func(adanectere.PortAuthorityConfig) adanectere.RuntimeAuthority                                                                           = adanectere.NewPortAuthority
		_ func(string) string                                                                                                                        = adanectere.DecisionIDForOperation
		_ func(ada.OutboxSlot) (ada.FollowupRequest, error)                                                                                          = adanectere.DecodeFollowupRequest
		_ func(*ada.CommitmentHost, *ada.CommitmentIntake, time.Time, time.Time) adanectere.SideAssessment                                           = adanectere.AssessAdaAdmission
		_ func(*ada.CommitmentHost, mater.RequestKey, string, *mater.WindowGate, mater.PurposeProof, time.Time, time.Time) adanectere.SideAssessment = adanectere.AssessAdaSlot
		_ func(context.Context, int, func(context.Context) (adanectere.OutboxSnapshot, error)) (adanectere.OutboxSnapshot, error)                    = adanectere.StabilizeOutboxSnapshot
		_ func([]turnloopapi.OutboxAction, []turnloopapi.DecisionRecord) error                                                                       = adanectere.ValidateOutboxSnapshotConsistency
		_ func(string, string) string                                                                                                                = adanectere.ActionCompositeKey

		_ func(*adanectere.Receiver) string                                                                                = (*adanectere.Receiver).Issuer
		_ func(*adanectere.Receiver) bool                                                                                  = (*adanectere.Receiver).DurableDeduplication
		_ func(*adanectere.Receiver, string) int                                                                           = (*adanectere.Receiver).Executions
		_ func(*adanectere.Receiver, string) string                                                                        = (*adanectere.Receiver).BlockedReason
		_ func(*adanectere.Receiver, string) (adanectere.SideAssessment, bool)                                             = (*adanectere.Receiver).LastAuthority
		_ func(*adanectere.Receiver, context.Context, ada.OutboxSlot) (ada.DeliveryReceipt, error)                         = (*adanectere.Receiver).Send
		_ func(*adanectere.Receiver, context.Context, string) (effect.Lookup, ada.DeliveryReceipt, error)                  = (*adanectere.Receiver).Lookup
		_ func(*adanectere.Receiver, context.Context, adanectere.DispatchVetoRequest) (adanectere.DualVetoDecision, error) = (*adanectere.Receiver).DispatchWithVeto

		_ func(*adanectere.PagedSource) int64                                                                                        = (*adanectere.PagedSource).Materializations
		_ func(*adanectere.PagedSource, context.Context, memory.SourceEntry, memory.PageCursor) (memory.SnapshotSession, error)      = (*adanectere.PagedSource).OpenSnapshot
		_ func(*adanectere.PagedSource, context.Context, memory.SourceEntry, memory.PageCursor, int, int) (memory.SourcePage, error) = (*adanectere.PagedSource).ReadPage

		_ ada.Receiver          = (*adanectere.Receiver)(nil)
		_ memory.PagedSource    = (*adanectere.PagedSource)(nil)
		_ memory.SnapshotSource = (*adanectere.PagedSource)(nil)

		// Verify type aliases remain identical to adapters/internal/delivery.
		_ func(delivery.AuthorityVerdict) adanectere.AuthorityVerdict         = func(v delivery.AuthorityVerdict) adanectere.AuthorityVerdict { return v }
		_ func(delivery.DutyType) adanectere.DutyType                         = func(v delivery.DutyType) adanectere.DutyType { return v }
		_ func(delivery.VetoOutcome) adanectere.VetoOutcome                   = func(v delivery.VetoOutcome) adanectere.VetoOutcome { return v }
		_ func(delivery.SideAssessment) adanectere.SideAssessment             = func(v delivery.SideAssessment) adanectere.SideAssessment { return v }
		_ func(delivery.AuthorityEnvelope) adanectere.AuthorityEnvelope       = func(v delivery.AuthorityEnvelope) adanectere.AuthorityEnvelope { return v }
		_ func(delivery.AuthorityRequest) adanectere.AuthorityRequest         = func(v delivery.AuthorityRequest) adanectere.AuthorityRequest { return v }
		_ func(delivery.RuntimeAuthority) adanectere.RuntimeAuthority         = func(v delivery.RuntimeAuthority) adanectere.RuntimeAuthority { return v }
		_ func(delivery.DualVetoDecision) adanectere.DualVetoDecision         = func(v delivery.DualVetoDecision) adanectere.DualVetoDecision { return v }
		_ func(*delivery.AuthorityError) *adanectere.AuthorityError           = func(v *delivery.AuthorityError) *adanectere.AuthorityError { return v }
		_ func(delivery.PortAuthorityOptions) adanectere.PortAuthorityOptions = func(v delivery.PortAuthorityOptions) adanectere.PortAuthorityOptions { return v }
	)

	if adanectere.AuthorityEnvelopeSchemaV1 != delivery.AuthorityEnvelopeSchemaV1 {
		t.Fatalf("AuthorityEnvelopeSchemaV1 drifted: %q vs %q", adanectere.AuthorityEnvelopeSchemaV1, delivery.AuthorityEnvelopeSchemaV1)
	}
	for _, pair := range []struct {
		name string
		got  error
		want error
	}{
		{"ErrRuntimeAuthorityDenied", adanectere.ErrRuntimeAuthorityDenied, delivery.ErrRuntimeAuthorityDenied},
		{"ErrRuntimeAuthorityUnavailable", adanectere.ErrRuntimeAuthorityUnavailable, delivery.ErrRuntimeAuthorityUnavailable},
		{"ErrInvalidAuthorityEnvelope", adanectere.ErrInvalidAuthorityEnvelope, delivery.ErrInvalidAuthorityEnvelope},
		{"ErrInvalidDutyType", adanectere.ErrInvalidDutyType, delivery.ErrInvalidDutyType},
		{"ErrTargetMismatch", adanectere.ErrTargetMismatch, delivery.ErrTargetMismatch},
		{"ErrAuthorityOwnershipFenced", adanectere.ErrAuthorityOwnershipFenced, delivery.ErrAuthorityOwnershipFenced},
	} {
		if !errors.Is(pair.got, pair.want) {
			t.Fatalf("%s sentinel mismatch: %v vs %v", pair.name, pair.got, pair.want)
		}
	}
}

func matchesImportPrefix(imp, prefix string) bool {
	return imp == prefix || strings.HasPrefix(imp, prefix+"/")
}

// TestA06_ANImportBoundaries enforces exact segment-boundary import rules across
// the entire adapters/nectere (AN) subtree: no direct imports of ada/self,
// adapters/self (including AO and sharedstore), ada-conversation, AV, AF, NV,
// Tatrix (in production files), or private nectere/v2/internal packages.
func TestA06_ANImportBoundaries(t *testing.T) {
	forbiddenAll := []string{
		"github.com/WillBeebe/ada/self",
		"github.com/WillBeebe/ada/adapters/self",
		"github.com/WillBeebe/ada-conversation",
		"github.com/WillBeebe/ada/conversation",
		"github.com/WillBeebe/ada/bundle",
		"github.com/WillBeebe/nectere/voice",
		"github.com/WillBeebe/nectere/v2/internal",
		"github.com/WillBeebe/nectere/sdk",
		"github.com/WillBeebe/nectere/runtime",
	}
	forbiddenProdOnly := []string{
		"github.com/WillBeebe/ada/tatrix",
		"github.com/WillBeebe/ada/adapters/tatrix",
		"github.com/WillBeebe/ada/adapters/eventum",
		"github.com/WillBeebe/ada/adapters/internal/adaptertest",
	}

	fset := token.NewFileSet()
	var (
		prodFiles      int
		testFiles      int
		sawDelivery    bool
		sawTurnloopAPI bool
	)
	if err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		rel := filepath.ToSlash(path)
		isTestOrHelper := strings.HasSuffix(d.Name(), "_test.go") || strings.HasPrefix(rel, "internal/loopbacktest/")
		isReceiverProd := !isTestOrHelper && !strings.Contains(rel, "/")
		if isReceiverProd {
			prodFiles++
		} else {
			testFiles++
		}
		f, perr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if perr != nil {
			t.Fatalf("parse %s: %v", rel, perr)
		}
		for _, spec := range f.Imports {
			imp, uerr := strconv.Unquote(spec.Path.Value)
			if uerr != nil {
				t.Fatalf("unquote import in %s: %v", rel, uerr)
			}
			if isReceiverProd {
				if imp == "github.com/WillBeebe/ada/adapters/internal/delivery" {
					sawDelivery = true
				}
				if imp == "github.com/WillBeebe/nectere/v2/turnloopapi" {
					sawTurnloopAPI = true
				}
				for _, bad := range forbiddenProdOnly {
					if matchesImportPrefix(imp, bad) {
						t.Errorf("receiver prod file %s imports forbidden package %q", rel, imp)
					}
				}
			}
			for _, bad := range forbiddenAll {
				if matchesImportPrefix(imp, bad) {
					t.Errorf("%s imports forbidden package %q", rel, imp)
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("walk adapters/nectere: %v", err)
	}

	if prodFiles < 2 || testFiles < 5 {
		t.Fatalf("unexpected file counts scanned: prod=%d test=%d", prodFiles, testFiles)
	}
	if !sawDelivery || !sawTurnloopAPI {
		t.Fatalf("positive control failed: sawDelivery=%v sawTurnloopAPI=%v", sawDelivery, sawTurnloopAPI)
	}
}

// TestA06_ErrLocalHealRejectedAndUncertainPreserved verifies that a local SQLite
// heal failure preserves an authoritative Rejected outcome with ada.ErrLocalHeal
// (0 duplicate RepairPendingSlot calls), whereas an Uncertain outcome or port
// lookup error neither triggers a local heal write nor upgrades the status.
func TestA06_ErrLocalHealRejectedAndUncertainPreserved(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 29, 22, 0, 0, 0, time.UTC)
	clk := adaptertest.NewFixedClock(now)

	seedDispatched := func(t *testing.T, outboxPath, swarmID, opID, taskName, slotID string) (*turnloopapi.OutboxStore, evnectere.RepairPendingSlotRequest) {
		t.Helper()
		ob, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
		if err != nil {
			t.Fatalf("OpenOutboxStore: %v", err)
		}
		t.Cleanup(func() { _ = ob.Close() })
		decID := adanectere.DecisionIDForOperation(opID)
		if _, _, err := ob.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID: decID, ActionID: opID, SwarmID: swarmID, TaskName: taskName,
			ReviewID: slotID, PlanHead: "head-a06", TriggerEventID: "evt-" + opID,
			SubjectDigest: "sha256:a06", TaskGeneration: 1, Now: now,
		}); err != nil {
			t.Fatalf("CommitVerificationAction: %v", err)
		}
		if _, err := ob.MarkActionDispatched(ctx, decID, opID, now); err != nil {
			t.Fatalf("MarkActionDispatched: %v", err)
		}
		req, err := evnectere.NewRepairPendingSlotRequest(opID, evnectere.ReviewSubject{
			SwarmID: swarmID, TaskName: taskName, SubjectDigest: "sha256:a06", Generation: 1, RequiresWitness: true,
		}, evnectere.ReviewSlotRef{SlotID: slotID, Role: "witness"}, 1, "asg-a06", "loss-a06")
		if err != nil {
			t.Fatalf("NewRepairPendingSlotRequest: %v", err)
		}
		return ob, req
	}

	t.Run("rejected_heal_failure_preserves_rejected_and_err_local_heal", func(t *testing.T) {
		outboxPath := filepath.Join(t.TempDir(), "rej-heal.db")
		const opID = "op-a06-rej-heal"
		ob, req := seedDispatched(t, outboxPath, "swm-a06", opID, "task-rej", "slot-rej")

		stub := adaptertest.NewStubReviewPort(evnectere.RepairSuperseded, "sha256:a06-superseded")
		if _, err := stub.RepairPendingSlot(ctx, req); err != nil {
			t.Fatalf("seed stub: %v", err)
		}
		cp := adaptertest.NewCountingReviewPort(stub)

		rawDB := openRawOutboxSQLite(t, outboxPath)
		if _, err := rawDB.ExecContext(ctx, `
CREATE TRIGGER fail_a06_rej_heal BEFORE UPDATE ON action_outbox
BEGIN
	SELECT RAISE(ABORT, 'injected rejected heal failure');
END;`); err != nil {
			t.Fatalf("CREATE TRIGGER: %v", err)
		}

		rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob, ReviewPort: cp, Clock: clk, DefaultSwarmID: "swm-a06", DefaultCost: 15,
		})
		if err != nil {
			t.Fatalf("NewReceiver: %v", err)
		}
		lk, rcpt, lerr := rx.Lookup(ctx, opID)
		if lk != effect.Rejected || !rcpt.Rejected || rcpt.Applied || !errors.Is(lerr, ada.ErrLocalHeal) || !strings.Contains(lerr.Error(), "injected rejected heal failure") {
			t.Fatalf("Lookup(rejected heal fail) = (%q, %+v, %v), want Rejected + ErrLocalHeal", lk, rcpt, lerr)
		}
		if cp.RepairCalls() != 0 {
			t.Fatalf("RepairCalls during Lookup = %d, want 0", cp.RepairCalls())
		}
		row, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || row.Status != turnloopapi.OutboxDispatched {
			t.Fatalf("row during failed heal = (%+v, %v, %v), want OutboxDispatched", row, ok, err)
		}

		// Once the local write failure clears, a subsequent Lookup heals cleanly with 0 duplicate repairs.
		if _, err := rawDB.ExecContext(ctx, `DROP TRIGGER fail_a06_rej_heal;`); err != nil {
			t.Fatalf("DROP TRIGGER: %v", err)
		}
		lk2, rcpt2, lerr2 := rx.Lookup(ctx, opID)
		if lerr2 != nil || lk2 != effect.Rejected || !rcpt2.Rejected || rcpt2.Applied {
			t.Fatalf("Lookup(healed rejected) = (%q, %+v, %v), want Rejected/nil", lk2, rcpt2, lerr2)
		}
		if cp.RepairCalls() != 0 {
			t.Fatalf("RepairCalls after heal = %d, want 0", cp.RepairCalls())
		}
		row2, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || row2.Status != turnloopapi.OutboxRejected {
			t.Fatalf("healed row = (%+v, %v, %v), want OutboxRejected", row2, ok, err)
		}
	})

	t.Run("uncertain_not_upgraded_and_never_heals", func(t *testing.T) {
		outboxPath := filepath.Join(t.TempDir(), "unk-noheal.db")
		const opID = "op-a06-unk"
		ob, _ := seedDispatched(t, outboxPath, "swm-a06", opID, "task-unk", "slot-unk")

		stub := adaptertest.NewStubReviewPort(evnectere.RepairUnknown, "sha256:a06-unknown")
		unkPort := &foundOutcomePort{
			ReviewPort: stub,
			result: evnectere.RepairPendingSlotResult{
				EffectKey:     opID,
				Outcome:       evnectere.RepairUnknown,
				SlotStatus:    evnectere.SlotPending,
				ReceiptDigest: "sha256:a06-unknown",
			},
		}
		cp := adaptertest.NewCountingReviewPort(unkPort)

		rawDB := openRawOutboxSQLite(t, outboxPath)
		if _, err := rawDB.ExecContext(ctx, `
CREATE TRIGGER forbid_a06_unk_heal BEFORE UPDATE ON action_outbox
BEGIN
	SELECT RAISE(ABORT, 'must not heal uncertain outcome');
END;`); err != nil {
			t.Fatalf("CREATE TRIGGER: %v", err)
		}

		rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob, ReviewPort: cp, Clock: clk, DefaultSwarmID: "swm-a06", DefaultCost: 15,
		})
		if err != nil {
			t.Fatalf("NewReceiver: %v", err)
		}
		lk, rcpt, lerr := rx.Lookup(ctx, opID)
		if lerr != nil || lk != effect.Uncertain || rcpt.Applied || rcpt.Rejected {
			t.Fatalf("Lookup(RepairUnknown) = (%q, %+v, %v), want Uncertain/nil (no heal write)", lk, rcpt, lerr)
		}
		if cp.RepairCalls() != 0 {
			t.Fatalf("RepairCalls = %d, want 0", cp.RepairCalls())
		}
		row, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || row.Status != turnloopapi.OutboxDispatched {
			t.Fatalf("row after Uncertain = (%+v, %v, %v), want OutboxDispatched", row, ok, err)
		}

		// Port lookup error (unauthorized loopback client) also returns Uncertain without ErrLocalHeal or write.
		lp := loopbacktest.StartLoopbackPort(t, "ada-a06-unauth", "a06-secret")
		rxUnauth, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob, ReviewPort: lp.NewUnauthorizedClient(t, "wrong"), Clock: clk, DefaultSwarmID: lp.SwarmID,
		})
		if err != nil {
			t.Fatalf("NewReceiver(unauth): %v", err)
		}
		lkU, _, errU := rxUnauth.Lookup(ctx, opID)
		if errU == nil || errors.Is(errU, ada.ErrLocalHeal) || lkU != effect.Uncertain {
			t.Fatalf("Lookup(unauth) = (%q, %v), want Uncertain with non-ErrLocalHeal error", lkU, errU)
		}
		rowU, ok, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
		if err != nil || !ok || rowU.Status != turnloopapi.OutboxDispatched {
			t.Fatalf("row after unauth lookup = (%+v, %v, %v), want OutboxDispatched", rowU, ok, err)
		}
	})
}

type foundOutcomePort struct {
	evnectere.ReviewPort
	result evnectere.RepairPendingSlotResult
}

func (p *foundOutcomePort) LookupRepair(_ context.Context, _ evnectere.ReviewScope, effectKey, _ string) (evnectere.RepairLookupResult, error) {
	cp := p.result
	cp.EffectKey = effectKey
	return evnectere.RepairLookupResult{Found: true, EffectKey: effectKey, Result: &cp}, nil
}
