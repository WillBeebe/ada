package eventumtest_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	_ "modernc.org/sqlite"
)

func TestEventumDifferentialContractSuiteLoopback(t *testing.T) {
	loopbacktest.RunObligationHostCrashRecovery(t, adaptertest.EventumTarget())
}

func TestEventumContractAuthBoundaryLoopback(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 20, 0, 0, time.UTC)}
	env := newLoopbackReviewEnv(t, "ada-eventum-contract")

	// 1. Live authenticated loopback ReviewPort: missing lookup -> ProvenAbsent; valid Send -> Applied; bad bearer -> fail-closed.
	stLoop, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
	rxValid, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:           stLoop,
		Port:            env.validPort,
		Clock:           clk,
		DefaultSwarmID:  env.swarmID,
		CallerPrincipal: env.principal,
		DefaultCost:     12,
	})
	if err != nil {
		t.Fatalf("NewReceiver(validPort) failed: %v", err)
	}
	if lk, _, err := rxValid.Lookup(t.Context(), "op-absent-loopback"); err != nil || lk != effect.ProvenAbsent {
		t.Fatalf("Lookup(absent loopback) = (%q, %v), want (ProvenAbsent, nil)", lk, err)
	}

	_, payloadAuth := env.createRepairablePayload(t, "task-auth-bad", "deliv-bad")
	rxBadAuth, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:           stLoop,
		Port:            env.badAuth,
		Clock:           clk,
		DefaultSwarmID:  env.swarmID,
		CallerPrincipal: env.principal,
		DefaultCost:     12,
	})
	if err != nil {
		t.Fatalf("NewReceiver(badAuth) failed: %v", err)
	}
	if _, err := rxBadAuth.Send(t.Context(), ada.OutboxSlot{OperationID: "op-bad-auth", Payload: payloadAuth, MaxCost: 20}); err == nil {
		t.Fatal("Send(unauthorized bearer) succeeded, want auth error")
	}
	badIntent, found, err := stLoop.GetRepairIntent(t.Context(), "op-bad-auth")
	if err != nil || !found || badIntent.Status != reviewwatch.IntentSentUnknown {
		t.Fatalf("badAuth intent = (%+v, found=%v, err=%v), want IntentSentUnknown", badIntent, found, err)
	}
	if lk, _, err := rxBadAuth.Lookup(t.Context(), "op-bad-auth"); err == nil || lk != effect.Uncertain {
		t.Fatalf("Lookup(unauthorized bearer) = (%q, %v), want (Uncertain, err)", lk, err)
	}

	_, payloadGood := env.createRepairablePayload(t, "task-auth-good", "deliv-good")
	rcptGood, err := rxValid.Send(t.Context(), ada.OutboxSlot{OperationID: "op-good-auth", Payload: payloadGood, MaxCost: 20})
	if err != nil || !rcptGood.Applied || rcptGood.ActualCost != 12 {
		t.Fatalf("Send(valid loopback) = (%+v, %v), want Applied cost=12", rcptGood, err)
	}
	lkGood, lkGoodRcpt, err := rxValid.Lookup(t.Context(), "op-good-auth")
	if err != nil || lkGood != effect.Applied || !lkGoodRcpt.Applied {
		t.Fatalf("Lookup(valid loopback) = (%q, %+v, %v), want Applied", lkGood, lkGoodRcpt, err)
	}
}

func TestEventumContractCrashRecoveryMatrixLoopback(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 25, 0, 0, time.UTC)}

	// (a) AfterMarkSending: Ada SlotSending, zero Eventum rows -> loopback 404 ProvenAbsent -> RetrySame -> single SlotApplied.
	t.Run("after_mark_sending", func(t *testing.T) {
		env := newLoopbackReviewEnv(t, "ada-eventum-crash-mark")
		scope := mater.Scope{Tenant: "catena", Application: "ada-ev-contract", Subject: env.swarmID, Kind: mater.Obligation}
		st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		port := &countingReviewPort{inner: env.validPort}
		_, payload := env.createRepairablePayload(t, "task-crash-mark", "deliv-mark")
		rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 11})

		crashMark := errors.New("crash after MarkSlotSending")
		obDir := filepath.Join(t.TempDir(), "ob-mark")
		_, oh1, proof := submitAndPlanOne(t, obDir, scope, 100, rx, &ada.ObligationFaults{
			AfterMarkSending: func(string) error { return crashMark },
		}, "req-mark", payload, 20)

		if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), proof); !errors.Is(err, crashMark) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashMark)
		}
		if port.repairCalls.Load() != 0 {
			t.Fatalf("repairCalls before crash = %d, want 0", port.repairCalls.Load())
		}

		obStore2, err := ada.OpenDurableStore(obDir, scope, 100)
		if err != nil {
			t.Fatalf("reopen DurableStore failed: %v", err)
		}
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore2, Manifest: testManifest(scope), Receiver: rx})
		outcomes, err := oh2.ReconcileSending(t.Context(), true)
		if err != nil {
			t.Fatalf("ReconcileSending() failed: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.ProvenAbsent || outcomes[0].Disposition != effect.RetrySame || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("outcomes = %+v, want ProvenAbsent/RetrySame/SlotApplied", outcomes)
		}
		if port.repairCalls.Load() != 1 || port.lookupCalls.Load() != 1 {
			t.Fatalf("port calls = (repair=%d, lookup=%d), want (1, 1)", port.repairCalls.Load(), port.lookupCalls.Load())
		}
		if obStore2.Budget().Spent() != 11 || obStore2.Budget().Held() != 0 {
			t.Fatalf("budget = (spent=%d, held=%d), want (11, 0)", obStore2.Budget().Spent(), obStore2.Budget().Held())
		}
	})

	// (b) Pre-port AfterPrepareBeforeResolve: IntentPrepared -> ProvenAbsent directly from SQLite (0 port lookup calls) -> RetrySame -> single SlotApplied.
	t.Run("after_prepare_before_port", func(t *testing.T) {
		env := newLoopbackReviewEnv(t, "ada-eventum-crash-prep")
		scope := mater.Scope{Tenant: "catena", Application: "ada-ev-contract", Subject: env.swarmID, Kind: mater.Obligation}
		st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		port := &countingReviewPort{inner: env.validPort}
		_, payload := env.createRepairablePayload(t, "task-crash-prep", "deliv-prep")

		crashPrep := errors.New("crash after IntentPrepared before port")
		rx1, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
			Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 13,
			Faults: &adaeventum.Faults{AfterPrepareBeforeResolve: func(context.Context, string) error { return crashPrep }},
		})
		obDir := filepath.Join(t.TempDir(), "ob-prep")
		_, oh1, proof := submitAndPlanOne(t, obDir, scope, 100, rx1, nil, "req-prep", payload, 20)
		if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), proof); !errors.Is(err, crashPrep) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashPrep)
		}
		if port.repairCalls.Load() != 0 {
			t.Fatalf("repairCalls after prepare fault = %d, want 0", port.repairCalls.Load())
		}

		rx2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 13})
		obStore2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore2, Manifest: testManifest(scope), Receiver: rx2})
		outcomes, err := oh2.ReconcileSending(t.Context(), true)
		if err != nil {
			t.Fatalf("ReconcileSending() failed: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.ProvenAbsent || outcomes[0].Disposition != effect.RetrySame || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("outcomes = %+v, want ProvenAbsent/RetrySame/SlotApplied", outcomes)
		}
		if port.lookupCalls.Load() != 0 || port.repairCalls.Load() != 1 {
			t.Fatalf("port calls = (lookup=%d, repair=%d), want (0, 1)", port.lookupCalls.Load(), port.repairCalls.Load())
		}
	})

	// (c) Post-port AfterSentBeforeResolve: IntentSentUnknown with live loopback repair committed ->
	// LookupRepair -> Applied -> RecordApplied (0 duplicate repairCalls) + local SQLite healed.
	t.Run("after_sent_before_resolve_loopback", func(t *testing.T) {
		env := newLoopbackReviewEnv(t, "ada-eventum-crash-sent")
		scope := mater.Scope{Tenant: "catena", Application: "ada-ev-contract", Subject: env.swarmID, Kind: mater.Obligation}
		st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		port := &countingReviewPort{inner: env.validPort}
		_, payload := env.createRepairablePayload(t, "task-crash-sent", "deliv-sent")

		crashSent := errors.New("crash after loopback RepairPendingSlot before SQLite resolve")
		rx1, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
			Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 14,
			Faults: &adaeventum.Faults{AfterSentBeforeResolve: func(context.Context, string) error { return crashSent }},
		})
		obDir := filepath.Join(t.TempDir(), "ob-sent")
		obStore1, oh1, proof := submitAndPlanOne(t, obDir, scope, 100, rx1, nil, "req-sent", payload, 20)
		if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), proof); !errors.Is(err, crashSent) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashSent)
		}
		opID := obStore1.Slots()[0].OperationID
		if port.repairCalls.Load() != 1 {
			t.Fatalf("repairCalls after crash = %d, want 1", port.repairCalls.Load())
		}

		rx2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 14})
		obStore2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore2, Manifest: testManifest(scope), Receiver: rx2})
		outcomes, err := oh2.ReconcileSending(t.Context(), true)
		if err != nil {
			t.Fatalf("ReconcileSending() failed: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Disposition != effect.RecordApplied || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("outcomes = %+v, want Applied/RecordApplied/SlotApplied", outcomes)
		}
		if port.repairCalls.Load() != 1 || port.lookupCalls.Load() != 1 || rx2.Executions(opID) != 0 {
			t.Fatalf("calls = (repair=%d, lookup=%d, rx2.execs=%d), want (1, 1, 0)", port.repairCalls.Load(), port.lookupCalls.Load(), rx2.Executions(opID))
		}
		healed, found, err := st.GetRepairIntent(t.Context(), opID)
		if err != nil || !found || healed.Status != reviewwatch.IntentResolved {
			t.Fatalf("healed intent = (%+v, found=%v, err=%v), want IntentResolved", healed, found, err)
		}
	})

	// (d) AfterSendBeforeSettle: local IntentResolved, Ada SlotSending -> reopen reconciles from local SQLite (0 port calls).
	t.Run("after_send_before_ada_settle", func(t *testing.T) {
		env := newLoopbackReviewEnv(t, "ada-eventum-crash-settle")
		scope := mater.Scope{Tenant: "catena", Application: "ada-ev-contract", Subject: env.swarmID, Kind: mater.Obligation}
		st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		port := &countingReviewPort{inner: env.validPort}
		_, payload := env.createRepairablePayload(t, "task-crash-settle", "deliv-settle")

		crashSettle := errors.New("crash after Send before Ada settle")
		rx1, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 15})
		obDir := filepath.Join(t.TempDir(), "ob-settle")
		_, oh1, proof := submitAndPlanOne(t, obDir, scope, 100, rx1, &ada.ObligationFaults{
			AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle },
		}, "req-settle", payload, 20)
		if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), proof); !errors.Is(err, crashSettle) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashSettle)
		}
		if port.repairCalls.Load() != 1 {
			t.Fatalf("repairCalls = %d, want 1", port.repairCalls.Load())
		}

		rx2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 15})
		obStore2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore2, Manifest: testManifest(scope), Receiver: rx2})
		outcomes, err := oh2.ReconcileSending(t.Context(), true)
		if err != nil {
			t.Fatalf("ReconcileSending() failed: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Disposition != effect.RecordApplied || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("outcomes = %+v, want Applied/RecordApplied/SlotApplied", outcomes)
		}
		if port.repairCalls.Load() != 1 || port.lookupCalls.Load() != 0 {
			t.Fatalf("restart port calls = (repair=%d, lookup=%d), want (1, 0)", port.repairCalls.Load(), port.lookupCalls.Load())
		}
	})
}

func TestEventumContractLocalHealFailureOracles(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 30, 0, 0, time.UTC)}
	env := newLoopbackReviewEnv(t, "ada-eventum-heal")
	scope := mater.Scope{Tenant: "catena", Application: "ada-ev-heal", Subject: env.swarmID, Kind: mater.Obligation}

	// Oracle (a): SaveRepairIntentAndObligation fails during Lookup heal -> Ada settles SlotApplied
	// and stops revisiting it in ReconcileSending, while direct rx.Lookup still re-enters eventum.go:303-315
	// and completes healing once the fault clears.
	t.Run("heal_save_failure_retriable_via_direct_lookup", func(t *testing.T) {
		st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		port := &countingReviewPort{inner: env.validPort}
		_, payload := env.createRepairablePayload(t, "task-heal-a", "deliv-heal-a")

		crashSent := errors.New("crash after loopback commit before SQLite resolve")
		rx1, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
			Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 10,
			Faults: &adaeventum.Faults{AfterSentBeforeResolve: func(context.Context, string) error { return crashSent }},
		})
		obDir := filepath.Join(t.TempDir(), "ob-heal-a")
		obStore1, oh1, proof := submitAndPlanOne(t, obDir, scope, 100, rx1, nil, "req-heal-a", payload, 20)
		if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), proof); !errors.Is(err, crashSent) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashSent)
		}
		opID := obStore1.Slots()[0].OperationID

		// Inject failure on SaveRepairIntentAndObligation for IntentResolved during Lookup heal.
		st.SetCrashHook(func(_ context.Context, pt reviewwatch.CrashPoint, _ string) error {
			if pt == reviewwatch.CrashBeforeIntentResolve {
				return errors.New("injected SaveRepairIntentAndObligation heal failure")
			}
			return nil
		})

		rx2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 10})
		obStore2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: obStore2, Manifest: testManifest(scope), Receiver: rx2})

		outcomes, err := oh2.ReconcileSending(t.Context(), true)
		if err != nil {
			t.Fatalf("ReconcileSending #1 failed: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("ReconcileSending #1 = %+v, want Applied/SlotApplied", outcomes)
		}
		if !strings.Contains(outcomes[0].HealError, "injected SaveRepairIntentAndObligation heal failure") {
			t.Fatalf("outcomes[0].HealError = %q, want injected SaveRepairIntentAndObligation heal failure", outcomes[0].HealError)
		}
		if port.repairCalls.Load() != 1 {
			t.Fatalf("repairCalls = %d, want 1 (zero duplicate sends)", port.repairCalls.Load())
		}
		// Local SQLite row is still IntentSentUnknown because heal failed (surfaced in HealError).
		unhealed, found, err := st.GetRepairIntent(t.Context(), opID)
		if err != nil || !found || unhealed.Status != reviewwatch.IntentSentUnknown {
			t.Fatalf("SQLite intent after failed heal = (%+v, found=%v, err=%v), want IntentSentUnknown", unhealed, found, err)
		}

		// Clear fault: automatic ReconcileSending stops revisiting SlotApplied (ada/obligation.go:363-371).
		st.SetCrashHook(nil)
		outcomes2, err := oh2.ReconcileSending(t.Context(), true)
		if err != nil || len(outcomes2) != 0 {
			t.Fatalf("ReconcileSending #2 = (%+v, %v), want empty (SlotApplied skipped)", outcomes2, err)
		}
		stillUnhealed, _, _ := st.GetRepairIntent(t.Context(), opID)
		if stillUnhealed.Status != reviewwatch.IntentSentUnknown {
			t.Fatalf("SQLite intent after ReconcileSending #2 = %q, want IntentSentUnknown", stillUnhealed.Status)
		}

		// Subsequent direct rx2.Lookup re-enters eventum.go:303-315 and completes local healing.
		lk, rcpt, err := rx2.Lookup(t.Context(), opID)
		if err != nil || lk != effect.Applied || !rcpt.Applied {
			t.Fatalf("direct Lookup() = (%q, %+v, %v), want Applied", lk, rcpt, err)
		}
		healed, _, err := st.GetRepairIntent(t.Context(), opID)
		if err != nil || healed.Status != reviewwatch.IntentResolved {
			t.Fatalf("SQLite intent after direct Lookup = (%+v, %v), want IntentResolved", healed, err)
		}
		ob, hasOb, err := st.GetObligation(t.Context(), healed.SlotKey)
		if err != nil || !hasOb || ob.State != reviewwatch.StateNoOpTerminal {
			t.Fatalf("obligation after direct Lookup = (%+v, hasOb=%v, err=%v), want StateNoOpTerminal", ob, hasOb, err)
		}
		logs, err := st.ListDecisionLogs(t.Context(), env.swarmID)
		if err != nil || len(logs) != 1 || logs[0].EffectKey != opID {
			t.Fatalf("decision_logs after direct Lookup = (%+v, %v), want 1 record for %q", logs, err, opID)
		}
	})

	// Oracle (b): Terminal partial commit where SaveRepairIntentAndObligation succeeds and AppendDecisionLog fails ->
	// Lookup preserves Applied and surfaces ada.ErrLocalHeal wrapping the decision_logs error (0 duplicate port calls),
	// leaves IntentResolved with 0 DecisionRecords, and subsequent direct Lookup short-circuits on IntentResolved
	// without backfilling decision_logs.
	t.Run("terminal_partial_commit_decision_log_not_backfilled", func(t *testing.T) {
		st, dbPath := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		port := &countingReviewPort{inner: env.validPort}
		_, payload := env.createRepairablePayload(t, "task-heal-b", "deliv-heal-b")

		crashSent := errors.New("crash after loopback commit before SQLite resolve")
		rx1, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
			Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 10,
			Faults: &adaeventum.Faults{AfterSentBeforeResolve: func(context.Context, string) error { return crashSent }},
		})
		obDir := filepath.Join(t.TempDir(), "ob-heal-b")
		obStore1, oh1, proof := submitAndPlanOne(t, obDir, scope, 100, rx1, nil, "req-heal-b", payload, 20)
		if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), proof); !errors.Is(err, crashSent) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashSent)
		}
		opID := obStore1.Slots()[0].OperationID

		// Inject deterministic AppendDecisionLog failure via SQLite trigger on decision_logs.
		rawDB, err := sql.Open("sqlite", "file:"+dbPath+"?_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatalf("sql.Open(%q) failed: %v", dbPath, err)
		}
		defer rawDB.Close()
		if _, err := rawDB.ExecContext(t.Context(), `CREATE TRIGGER block_decision_logs BEFORE INSERT ON decision_logs BEGIN SELECT RAISE(ABORT, 'injected decision_logs failure'); END;`); err != nil {
			t.Fatalf("CREATE TRIGGER failed: %v", err)
		}

		rx2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: port, Clock: clk, DefaultSwarmID: env.swarmID, CallerPrincipal: env.principal, DefaultCost: 10})
		lk1, rcpt1, err := rx2.Lookup(t.Context(), opID)
		if !errors.Is(err, ada.ErrLocalHeal) || !strings.Contains(err.Error(), "injected decision_logs failure") || lk1 != effect.Applied || !rcpt1.Applied {
			t.Fatalf("Lookup #1 (decision_logs blocked) = (%q, %+v, %v), want Applied with ErrLocalHeal", lk1, rcpt1, err)
		}
		if port.repairCalls.Load() != 1 || port.lookupCalls.Load() != 1 {
			t.Fatalf("port calls after Lookup #1 = (repair=%d, lookup=%d), want (1, 1)", port.repairCalls.Load(), port.lookupCalls.Load())
		}
		intent, _, err := st.GetRepairIntent(t.Context(), opID)
		if err != nil || intent.Status != reviewwatch.IntentResolved {
			t.Fatalf("intent after partial commit = (%+v, %v), want IntentResolved", intent, err)
		}
		logs, err := st.ListDecisionLogs(t.Context(), env.swarmID)
		if err != nil || len(logs) != 0 {
			t.Fatalf("decision_logs after blocked insert = (%+v, %v), want 0", logs, err)
		}

		// Drop trigger: subsequent direct Lookup short-circuits on IntentResolved without hitting port or backfilling decision_logs.
		if _, err := rawDB.ExecContext(t.Context(), `DROP TRIGGER block_decision_logs;`); err != nil {
			t.Fatalf("DROP TRIGGER failed: %v", err)
		}
		lk2, rcpt2, err := rx2.Lookup(t.Context(), opID)
		if err != nil || lk2 != effect.Applied || !rcpt2.Applied {
			t.Fatalf("Lookup #2 (after trigger drop) = (%q, %+v, %v), want Applied", lk2, rcpt2, err)
		}
		if port.lookupCalls.Load() != 1 {
			t.Fatalf("port.lookupCalls after IntentResolved short-circuit = %d, want 1", port.lookupCalls.Load())
		}
		logsAfter, err := st.ListDecisionLogs(t.Context(), env.swarmID)
		if err != nil || len(logsAfter) != 0 {
			t.Fatalf("decision_logs after Lookup #2 = (%+v, %v), want 0 (no backfill)", logsAfter, err)
		}
	})
}
