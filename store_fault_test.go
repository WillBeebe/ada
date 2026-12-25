package ada

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
)

var errInjectedFault = errors.New("injected filesystem fault")

// faultFS wraps durable.OSFS with deterministic, phase-addressed fault
// injection for testing pre-rename rollback and post-rename dir-sync quarantine.
type faultFS struct {
	base durable.OSFS

	mu                 sync.Mutex
	failPhase          durable.Phase
	failErr            error
	shortWrite         bool
	zeroProgressWrite  bool
	oneShot            bool
	persistDirSyncFail error
}

func newFaultFS() *faultFS {
	return &faultFS{}
}

func (f *faultFS) armOnce(phase durable.Phase, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFault
	}
	f.failPhase = phase
	f.failErr = err
	f.shortWrite = false
	f.zeroProgressWrite = false
	f.oneShot = true
}

func (f *faultFS) armShortWriteOnce(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFault
	}
	f.failPhase = durable.PhaseWrite
	f.failErr = err
	f.shortWrite = true
	f.zeroProgressWrite = false
	f.oneShot = true
}

func (f *faultFS) armZeroProgressWriteOnce() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failPhase = durable.PhaseWrite
	f.failErr = nil
	f.shortWrite = false
	f.zeroProgressWrite = true
	f.oneShot = true
}

func (f *faultFS) setPersistentDirSyncFail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.persistDirSyncFail = err
}

func (f *faultFS) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failPhase = ""
	f.failErr = nil
	f.shortWrite = false
	f.zeroProgressWrite = false
	f.oneShot = false
	f.persistDirSyncFail = nil
}

func (f *faultFS) consumePhase(phase durable.Phase) (bool, error, bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failPhase == phase {
		err := f.failErr
		shortW := f.shortWrite
		zeroW := f.zeroProgressWrite
		if f.oneShot {
			f.failPhase = ""
			f.failErr = nil
			f.shortWrite = false
			f.zeroProgressWrite = false
			f.oneShot = false
		}
		return true, err, shortW, zeroW
	}
	if phase == durable.PhaseSyncDir && f.persistDirSyncFail != nil {
		return true, f.persistDirSyncFail, false, false
	}
	return false, nil, false, false
}

func (f *faultFS) CreateTemp(dir, pattern string) (durable.TempFile, error) {
	if hit, err, _, _ := f.consumePhase(durable.PhaseCreateTemp); hit {
		return nil, err
	}
	tf, err := f.base.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return &faultTempFile{base: tf, fs: f}, nil
}

func (f *faultFS) Rename(oldpath, newpath string) error {
	if hit, err, _, _ := f.consumePhase(durable.PhaseRename); hit {
		return err
	}
	return f.base.Rename(oldpath, newpath)
}

func (f *faultFS) Remove(name string) error {
	return f.base.Remove(name)
}

func (f *faultFS) OpenDir(dir string) (durable.SyncCloser, error) {
	if hit, err, _, _ := f.consumePhase(durable.PhaseOpenDir); hit {
		return nil, err
	}
	d, err := f.base.OpenDir(dir)
	if err != nil {
		return nil, err
	}
	return &faultDir{base: d, fs: f}, nil
}

type faultTempFile struct {
	base durable.TempFile
	fs   *faultFS
}

func (t *faultTempFile) Name() string { return t.base.Name() }

func (t *faultTempFile) Chmod(mode os.FileMode) error {
	if hit, err, _, _ := t.fs.consumePhase(durable.PhaseChmod); hit {
		return err
	}
	return t.base.Chmod(mode)
}

func (t *faultTempFile) Write(p []byte) (int, error) {
	if hit, err, shortW, zeroW := t.fs.consumePhase(durable.PhaseWrite); hit {
		if zeroW {
			return 0, nil
		}
		if shortW && len(p) > 1 {
			n, _ := t.base.Write(p[:len(p)/2])
			return n, err
		}
		return 0, err
	}
	return t.base.Write(p)
}

func (t *faultTempFile) Sync() error {
	if hit, err, _, _ := t.fs.consumePhase(durable.PhaseSyncTemp); hit {
		return err
	}
	return t.base.Sync()
}

func (t *faultTempFile) Close() error {
	if hit, err, _, _ := t.fs.consumePhase(durable.PhaseCloseTemp); hit {
		_ = t.base.Close()
		return err
	}
	return t.base.Close()
}

type faultDir struct {
	base durable.SyncCloser
	fs   *faultFS
}

func (d *faultDir) Sync() error {
	if hit, err, _, _ := d.fs.consumePhase(durable.PhaseSyncDir); hit {
		return err
	}
	return d.base.Sync()
}

func (d *faultDir) Close() error {
	if hit, err, _, _ := d.fs.consumePhase(durable.PhaseCloseDir); hit {
		_ = d.base.Close()
		return err
	}
	return d.base.Close()
}

func testFaultScope() mater.Scope {
	return mater.Scope{
		Tenant:      "tenant-fault",
		Application: "ada-store",
		Subject:     "obligations",
		Kind:        mater.Obligation,
	}
}

func readDiskStateBytes(t *testing.T, dir string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, obligationStateFile))
	if err != nil {
		t.Fatalf("read %s: %v", obligationStateFile, err)
	}
	return raw
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".tmp-") {
			t.Fatalf("leaked temp file in %s: %s", dir, entry.Name())
		}
	}
}

func assertBudgetConserved(t *testing.T, store *DurableStore, wantTotal, wantSpent, wantHeld, wantAvail int64) {
	t.Helper()
	ledger := store.Budget()
	snap := ledger.Snapshot()
	avail := ledger.Available()
	if snap.Total != wantTotal || snap.Spent != wantSpent || snap.Held != wantHeld || avail != wantAvail {
		t.Fatalf("budget snapshot = {total:%d spent:%d held:%d avail:%d}, want {total:%d spent:%d held:%d avail:%d}",
			snap.Total, snap.Spent, snap.Held, avail,
			wantTotal, wantSpent, wantHeld, wantAvail)
	}
	if snap.Spent+snap.Held+avail != snap.Total {
		t.Fatalf("budget conservation violated: %d + %d + %d != %d",
			snap.Spent, snap.Held, avail, snap.Total)
	}
	if ledger.Total() != snap.Total || ledger.Spent() != snap.Spent || ledger.Held() != snap.Held {
		t.Fatalf("live ledger methods out of sync with snapshot: ledger=(%d,%d,%d) snap=%+v",
			ledger.Total(), ledger.Spent(), ledger.Held(), snap)
	}
	var sumHolds int64
	for _, amt := range snap.Holds {
		sumHolds += amt
	}
	if sumHolds != snap.Held {
		t.Fatalf("holds sum %d != Held %d (holds=%v)", sumHolds, snap.Held, snap.Holds)
	}
	store.mu.Lock()
	stateSnap := store.state.Budget
	store.mu.Unlock()
	if stateSnap.Total != snap.Total || stateSnap.Spent != snap.Spent || stateSnap.Held != snap.Held || len(stateSnap.Holds) != len(snap.Holds) {
		t.Fatalf("store.state.Budget=%+v out of sync with live ledger=%+v", stateSnap, snap)
	}
}

func openFaultStoreWithPlannedSlot(t *testing.T, totalBudget, slotCost int64) (*DurableStore, string, *faultFS, mater.Owner, string) {
	t.Helper()
	dir := t.TempDir()
	scope := testFaultScope()
	store, err := OpenDurableStore(dir, scope, totalBudget)
	if err != nil {
		t.Fatalf("OpenDurableStore: %v", err)
	}
	ffs := newFaultFS()
	store.setReplacer(&durable.Replacer{FS: ffs})

	owner, err := store.BeginOwnership(scope)
	if err != nil {
		t.Fatalf("BeginOwnership: %v", err)
	}
	fence := store.Fence()
	guard := mater.Guard{
		Owner:    owner,
		Revision: fence.Revision,
		Trigger:  "trig-1",
		Version:  "v1",
		Step:     1,
	}
	if _, err := store.CommitDecisionAndSlots(guard, fence.TaskGeneration, DecisionProposal{
		ModelVersion:   "m1",
		TaskGeneration: fence.TaskGeneration,
		CursorAfter:    1,
		Slots: []OutboxSlot{{
			SlotName:    "slot-a#0",
			ActionKind:  "dispatch",
			Payload:     "payload-a",
			Destination: "dest-a",
			Purpose:     "audit",
			InputDigest: "sha256:in-a",
			MaxCost:     slotCost,
		}},
	}); err != nil {
		t.Fatalf("CommitDecisionAndSlots: %v", err)
	}
	slots := store.Slots()
	if len(slots) != 1 {
		t.Fatalf("expected 1 slot, got %d", len(slots))
	}
	return store, dir, ffs, owner, slots[0].OperationID
}

func TestDurableStorePreRenamePhasesRollback(t *testing.T) {
	cases := []struct {
		name      string
		arm       func(*faultFS)
		wantPhase durable.Phase
		wantErr   error
	}{
		{
			name:      "create_temp",
			arm:       func(f *faultFS) { f.armOnce(durable.PhaseCreateTemp, errInjectedFault) },
			wantPhase: durable.PhaseCreateTemp,
			wantErr:   errInjectedFault,
		},
		{
			name:      "chmod",
			arm:       func(f *faultFS) { f.armOnce(durable.PhaseChmod, errInjectedFault) },
			wantPhase: durable.PhaseChmod,
			wantErr:   errInjectedFault,
		},
		{
			name:      "write_short_err",
			arm:       func(f *faultFS) { f.armShortWriteOnce(errInjectedFault) },
			wantPhase: durable.PhaseWrite,
			wantErr:   errInjectedFault,
		},
		{
			name:      "write_zero_progress",
			arm:       func(f *faultFS) { f.armZeroProgressWriteOnce() },
			wantPhase: durable.PhaseWrite,
			wantErr:   io.ErrShortWrite,
		},
		{
			name:      "sync_temp",
			arm:       func(f *faultFS) { f.armOnce(durable.PhaseSyncTemp, errInjectedFault) },
			wantPhase: durable.PhaseSyncTemp,
			wantErr:   errInjectedFault,
		},
		{
			name:      "close_temp",
			arm:       func(f *faultFS) { f.armOnce(durable.PhaseCloseTemp, errInjectedFault) },
			wantPhase: durable.PhaseCloseTemp,
			wantErr:   errInjectedFault,
		},
		{
			name:      "rename",
			arm:       func(f *faultFS) { f.armOnce(durable.PhaseRename, errInjectedFault) },
			wantPhase: durable.PhaseRename,
			wantErr:   errInjectedFault,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, dir, ffs, owner, opID := openFaultStoreWithPlannedSlot(t, 100, 35)
			beforeDisk := readDiskStateBytes(t, dir)

			tc.arm(ffs)
			_, err := store.MarkSlotSending(opID, store.Fence())
			if err == nil {
				t.Fatalf("expected error at phase %s", tc.wantPhase)
			}
			if !durable.IsNotReplaced(err) || durable.IsDurabilityUnknown(err) {
				t.Fatalf("err=%v want OutcomeNotReplaced only", err)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err=%v want underlying %v", err, tc.wantErr)
			}
			var de *durable.Error
			if !errors.As(err, &de) || de.Phase != tc.wantPhase || de.Outcome != durable.OutcomeNotReplaced {
				t.Fatalf("durable.Error=%+v want phase=%s outcome=%s", de, tc.wantPhase, durable.OutcomeNotReplaced)
			}
			if q, active := store.Quarantine(); active {
				t.Fatalf("pre-rename fault must not quarantine store: %+v", q)
			}

			// In-memory state, budget ledger, and on-disk state must all match pre-mutation state.
			slots := store.Slots()
			if len(slots) != 1 || slots[0].Status != SlotPlanned || slots[0].Attempts != 0 {
				t.Fatalf("slot not rolled back cleanly: %+v", slots)
			}
			assertBudgetConserved(t, store, 100, 0, 0, 100)
			if gotDisk := readDiskStateBytes(t, dir); !bytes.Equal(beforeDisk, gotDisk) {
				t.Fatalf("disk file mutated on pre-rename failure %s", tc.wantPhase)
			}
			assertNoTempFiles(t, dir)

			// Clean retry after transient pre-rename error must succeed with stable OperationID.
			sending, err := store.MarkSlotSending(opID, store.Fence())
			if err != nil {
				t.Fatalf("retry MarkSlotSending failed: %v", err)
			}
			if sending.OperationID != opID || sending.Status != SlotSending || sending.Attempts != 1 {
				t.Fatalf("unexpected retry sending slot: %+v", sending)
			}
			assertBudgetConserved(t, store, 100, 0, 35, 65)
			assertNoTempFiles(t, dir)

			if err := store.EndOwnership(owner); err != nil {
				t.Fatalf("EndOwnership: %v", err)
			}
			reopened, err := OpenDurableStore(dir, testFaultScope(), 100)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			assertBudgetConserved(t, reopened, 100, 0, 35, 65)
			if reopened.Slots()[0].Status != SlotSending || reopened.Slots()[0].Attempts != 1 {
				t.Fatalf("reopened slot mismatch: %+v", reopened.Slots())
			}
		})
	}
}

func TestDurableStorePreRenameRollbackAllMutators(t *testing.T) {
	dir := t.TempDir()
	scope := testFaultScope()
	store, err := OpenDurableStore(dir, scope, 100)
	if err != nil {
		t.Fatalf("OpenDurableStore: %v", err)
	}
	ffs := newFaultFS()
	store.setReplacer(&durable.Replacer{FS: ffs})

	// Seed an initial file so every check can also assert exact disk immutability.
	if err := store.SetTaskGeneration(2); err != nil {
		t.Fatalf("seed SetTaskGeneration: %v", err)
	}

	assertNotReplacedNoQuarantine := func(label string, err error, beforeDisk []byte) {
		t.Helper()
		if err == nil || !durable.IsNotReplaced(err) {
			t.Fatalf("%s: err=%v, want durable.ErrNotReplaced", label, err)
		}
		if q, active := store.Quarantine(); active {
			t.Fatalf("%s: unexpected quarantine %+v", label, q)
		}
		if !bytes.Equal(beforeDisk, readDiskStateBytes(t, dir)) {
			t.Fatalf("%s: disk bytes changed on pre-rename fault", label)
		}
		assertNoTempFiles(t, dir)
	}

	// 1. SetTaskGeneration
	before := readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	assertNotReplacedNoQuarantine("SetTaskGeneration", store.SetTaskGeneration(9), before)
	if store.Fence().TaskGeneration != 2 {
		t.Fatalf("TaskGeneration=%d want 2 after rollback", store.Fence().TaskGeneration)
	}
	if err := store.SetTaskGeneration(3); err != nil {
		t.Fatalf("retry SetTaskGeneration: %v", err)
	}

	// 2. Intake
	key := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "req-1"}
	binding := mater.RequestBinding{Destination: "dest-a", Conversation: "conv-1", Purpose: "audit", BodyDigest: "sha256:body-1"}
	spec := IntakeSpec{SlotName: "act", ActionKind: "send", Payload: "p1", MaxCost: 30, InputDigest: "sha256:in-1"}
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, _, err = store.Intake(key, binding, spec)
	assertNotReplacedNoQuarantine("Intake", err, before)
	if len(store.Requests()) != 0 {
		t.Fatalf("Requests not rolled back: %+v", store.Requests())
	}
	verdict, rec, err := store.Intake(key, binding, spec)
	if err != nil || verdict != mater.ReplayNew || rec.Seq != 0 {
		t.Fatalf("retry Intake = (%v, %+v, %v), want ReplayNew seq=0", verdict, rec, err)
	}

	// 3. BeginOwnership
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.BeginOwnership(scope)
	assertNotReplacedNoQuarantine("BeginOwnership", err, before)
	if store.Fence().OwnerEpoch != 0 {
		t.Fatalf("OwnerEpoch=%d want 0 after rollback", store.Fence().OwnerEpoch)
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil || owner.Epoch != 1 {
		t.Fatalf("retry BeginOwnership = (%+v, %v), want epoch 1", owner, err)
	}

	// 4. CommitDecisionAndSlots (2 slots: one for Settle, one for Hold)
	fence := store.Fence()
	guard := mater.Guard{Owner: owner, Revision: fence.Revision, Trigger: rec.KeyDigest, Version: "v1", Step: 1}
	prop := DecisionProposal{
		ModelVersion:   "m1",
		TaskGeneration: fence.TaskGeneration,
		CursorAfter:    1,
		Slots: []OutboxSlot{
			{SlotName: "s-settle#0", ActionKind: "send", MaxCost: 30},
			{SlotName: "s-hold-rel#1", ActionKind: "send", MaxCost: 25},
			{SlotName: "s-hold-keep#2", ActionKind: "send", MaxCost: 20},
		},
	}
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.CommitDecisionAndSlots(guard, fence.TaskGeneration, prop)
	assertNotReplacedNoQuarantine("CommitDecisionAndSlots", err, before)
	if store.Fence().Revision != 0 || len(store.Decisions()) != 0 || len(store.Slots()) != 0 {
		t.Fatalf("CommitDecisionAndSlots not rolled back: fence=%+v dec=%d slots=%d",
			store.Fence(), len(store.Decisions()), len(store.Slots()))
	}
	res, err := store.CommitDecisionAndSlots(guard, fence.TaskGeneration, prop)
	if err != nil || res.Status != mater.Applied || len(store.Slots()) != 3 {
		t.Fatalf("retry CommitDecisionAndSlots = (%+v, %v), slots=%d", res, err, len(store.Slots()))
	}
	slots := store.Slots()
	opSettle, opHoldRel, opHoldKeep := slots[0].OperationID, slots[1].OperationID, slots[2].OperationID

	// 5. MarkSlotSending
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.MarkSlotSending(opSettle, store.Fence())
	assertNotReplacedNoQuarantine("MarkSlotSending", err, before)
	assertBudgetConserved(t, store, 100, 0, 0, 100)
	if _, err := store.MarkSlotSending(opSettle, store.Fence()); err != nil {
		t.Fatalf("retry MarkSlotSending: %v", err)
	}
	assertBudgetConserved(t, store, 100, 0, 30, 70)

	// 6. IncrementSendingAttempt
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.IncrementSendingAttempt(opSettle, store.Fence())
	assertNotReplacedNoQuarantine("IncrementSendingAttempt", err, before)
	if s0 := store.Slots()[0]; s0.Attempts != 1 || s0.LastDisposition != "" {
		t.Fatalf("IncrementSendingAttempt not rolled back: %+v", s0)
	}
	if _, err := store.IncrementSendingAttempt(opSettle, store.Fence()); err != nil {
		t.Fatalf("retry IncrementSendingAttempt: %v", err)
	}
	if s0 := store.Slots()[0]; s0.Attempts != 2 || s0.LastDisposition != effect.RetrySame {
		t.Fatalf("retry IncrementSendingAttempt mismatch: %+v", s0)
	}

	// 7. ObserveSlot
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.ObserveSlot(opSettle)
	assertNotReplacedNoQuarantine("ObserveSlot", err, before)
	if s0 := store.Slots()[0]; s0.LastDisposition != effect.RetrySame {
		t.Fatalf("ObserveSlot not rolled back: %+v", s0)
	}
	if _, err := store.ObserveSlot(opSettle); err != nil {
		t.Fatalf("retry ObserveSlot: %v", err)
	}
	if s0 := store.Slots()[0]; s0.LastDisposition != effect.Observe {
		t.Fatalf("retry ObserveSlot mismatch: %+v", s0)
	}

	// 8. SettleSlot
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.SettleSlot(opSettle, SlotApplied, 18, "rcpt-1", effect.RecordApplied)
	assertNotReplacedNoQuarantine("SettleSlot", err, before)
	assertBudgetConserved(t, store, 100, 0, 30, 70)
	if s0 := store.Slots()[0]; s0.Status != SlotSending || s0.ActualCost != 0 || s0.ReceiptRef != "" {
		t.Fatalf("SettleSlot not rolled back: %+v", s0)
	}
	if _, err := store.SettleSlot(opSettle, SlotApplied, 18, "rcpt-1", effect.RecordApplied); err != nil {
		t.Fatalf("retry SettleSlot: %v", err)
	}
	assertBudgetConserved(t, store, 100, 18, 0, 82)

	// 9. HoldSlot (releaseUnused = true)
	if _, err := store.MarkSlotSending(opHoldRel, store.Fence()); err != nil {
		t.Fatalf("MarkSlotSending(opHoldRel): %v", err)
	}
	assertBudgetConserved(t, store, 100, 18, 25, 57)
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.HoldSlot(opHoldRel, true, effect.Hold)
	assertNotReplacedNoQuarantine("HoldSlot(releaseUnused=true)", err, before)
	assertBudgetConserved(t, store, 100, 18, 25, 57)
	if s1 := store.Slots()[1]; s1.Status != SlotSending {
		t.Fatalf("HoldSlot(releaseUnused=true) not rolled back: %+v", s1)
	}
	if _, err := store.HoldSlot(opHoldRel, true, effect.Hold); err != nil {
		t.Fatalf("retry HoldSlot(releaseUnused=true): %v", err)
	}
	assertBudgetConserved(t, store, 100, 18, 0, 82)

	// 10. HoldSlot (releaseUnused = false)
	if _, err := store.MarkSlotSending(opHoldKeep, store.Fence()); err != nil {
		t.Fatalf("MarkSlotSending(opHoldKeep): %v", err)
	}
	assertBudgetConserved(t, store, 100, 18, 20, 62)
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	_, err = store.HoldSlot(opHoldKeep, false, effect.Hold)
	assertNotReplacedNoQuarantine("HoldSlot(releaseUnused=false)", err, before)
	assertBudgetConserved(t, store, 100, 18, 20, 62)
	if s2 := store.Slots()[2]; s2.Status != SlotSending {
		t.Fatalf("HoldSlot(releaseUnused=false) not rolled back: %+v", s2)
	}
	if _, err := store.HoldSlot(opHoldKeep, false, effect.Hold); err != nil {
		t.Fatalf("retry HoldSlot(releaseUnused=false): %v", err)
	}
	assertBudgetConserved(t, store, 100, 18, 20, 62)

	// 11. StageCheckpointBridge (was previously missing rollback!)
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	err = store.StageCheckpointBridge("intent-1", "head-1")
	assertNotReplacedNoQuarantine("StageCheckpointBridge", err, before)
	if err := store.RepairCheckpoint("head-1", "intent-1"); !errors.Is(err, ErrNoPendingBridge) {
		t.Fatalf("PendingBridge leaked after pre-rename failure: RepairCheckpoint err=%v, want ErrNoPendingBridge", err)
	}
	if err := store.StageCheckpointBridge("intent-1", "head-1"); err != nil {
		t.Fatalf("retry StageCheckpointBridge: %v", err)
	}

	// 12. RepairCheckpoint (was previously missing rollback!)
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	err = store.RepairCheckpoint("head-1", "intent-1")
	assertNotReplacedNoQuarantine("RepairCheckpoint", err, before)
	if store.CheckpointHead() != "head-0" {
		t.Fatalf("CheckpointHead=%q want head-0 after rollback", store.CheckpointHead())
	}
	if err := store.RepairCheckpoint("head-1", "intent-1"); err != nil {
		t.Fatalf("retry RepairCheckpoint failed (PendingBridge should have rolled back): %v", err)
	}
	if store.CheckpointHead() != "head-1" {
		t.Fatalf("CheckpointHead=%q want head-1 after retry", store.CheckpointHead())
	}

	// 13. EndOwnership
	before = readDiskStateBytes(t, dir)
	ffs.armOnce(durable.PhaseRename, errInjectedFault)
	err = store.EndOwnership(owner)
	assertNotReplacedNoQuarantine("EndOwnership", err, before)
	if err := store.EndOwnership(owner); err != nil {
		t.Fatalf("retry EndOwnership: %v", err)
	}
	assertBudgetConserved(t, store, 100, 18, 20, 62)
}

func TestDurableStorePostRenameDirSyncQuarantineNoRollback(t *testing.T) {
	phases := []durable.Phase{
		durable.PhaseOpenDir,
		durable.PhaseSyncDir,
		durable.PhaseCloseDir,
	}

	for _, phase := range phases {
		t.Run(string(phase), func(t *testing.T) {
			store, dir, ffs, owner, opID := openFaultStoreWithPlannedSlot(t, 100, 40)
			beforeDisk := readDiskStateBytes(t, dir)

			ffs.armOnce(phase, errInjectedFault)
			_, err := store.MarkSlotSending(opID, store.Fence())
			if err == nil {
				t.Fatalf("expected error at post-rename phase %s", phase)
			}
			if !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
				t.Fatalf("err=%v want OutcomeDurabilityUnknown only", err)
			}
			var de *durable.Error
			if !errors.As(err, &de) || de.Phase != phase || de.Outcome != durable.OutcomeDurabilityUnknown {
				t.Fatalf("durable.Error=%+v want phase=%s outcome=%s", de, phase, durable.OutcomeDurabilityUnknown)
			}

			// CRITICAL INVARIANT: post-rename durability-unknown MUST NOT roll back slot or refund budget.
			slots := store.Slots()
			if len(slots) != 1 || slots[0].Status != SlotSending || slots[0].Attempts != 1 {
				t.Fatalf("post-rename fault wrongly rolled back slot: %+v", slots)
			}
			assertBudgetConserved(t, store, 100, 0, 40, 60)
			if bytes.Equal(beforeDisk, readDiskStateBytes(t, dir)) {
				t.Fatalf("disk file should have been replaced before %s", phase)
			}
			assertNoTempFiles(t, dir)

			// Store must be quarantined with exact metadata and quarantined opID.
			q, active := store.Quarantine()
			if !active || q.Operation != "MarkSlotSending" || q.Phase != phase || q.Outcome != durable.OutcomeDurabilityUnknown {
				t.Fatalf("unexpected quarantine metadata: active=%v %+v", active, q)
			}
			if !slices.Equal(q.OpIDs, []string{opID}) {
				t.Fatalf("quarantine OpIDs=%v want [%s]", q.OpIDs, opID)
			}

			// Every mutating method and ReadPendingBatch must fail closed while quarantined.
			scope := testFaultScope()
			if err := store.SetTaskGeneration(5); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("SetTaskGeneration while quarantined = %v", err)
			}
			if _, _, err := store.Intake(
				mater.RequestKey{Scope: scope, AuthSource: "p", RequestID: "q-1"},
				mater.RequestBinding{Destination: "d", Conversation: "c", Purpose: "p", BodyDigest: "sha256:b"},
				IntakeSpec{SlotName: "s", ActionKind: "k", MaxCost: 5},
			); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("Intake while quarantined = %v", err)
			}
			if _, err := store.BeginOwnership(scope); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("BeginOwnership while quarantined = %v", err)
			}
			// Wrong owner must fail with ErrOwnerMismatch even while quarantined.
			wrongOwner := mater.Owner{Scope: testFaultScope(), Epoch: owner.Epoch + 1}
			if err := store.EndOwnership(wrongOwner); !errors.Is(err, ErrOwnerMismatch) {
				t.Fatalf("EndOwnership(wrongOwner) while quarantined = %v, want ErrOwnerMismatch", err)
			}
			// Matching owner relinquishes in-memory custody while still returning ErrDurabilityQuarantined,
			// so subsequent calls see ErrOwnerMismatch rather than wedging BeginOwnership after reconcile.
			if err := store.EndOwnership(owner); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("EndOwnership while quarantined = %v", err)
			}
			if err := store.EndOwnership(owner); !errors.Is(err, ErrOwnerMismatch) {
				t.Fatalf("second EndOwnership after custody release = %v, want ErrOwnerMismatch", err)
			}
			if _, _, _, _, err := store.ReadPendingBatch(owner, 4); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("ReadPendingBatch while quarantined = %v", err)
			}
			fence := store.Fence()
			if _, err := store.CommitDecisionAndSlots(mater.Guard{Owner: owner, Revision: fence.Revision, Trigger: "t", Version: "v", Step: 2}, fence.TaskGeneration, DecisionProposal{}); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("CommitDecisionAndSlots while quarantined = %v", err)
			}
			if _, err := store.MarkSlotSending(opID, fence); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("MarkSlotSending while quarantined = %v", err)
			}
			if _, err := store.IncrementSendingAttempt(opID, fence); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("IncrementSendingAttempt while quarantined = %v", err)
			}
			if _, err := store.SettleSlot(opID, SlotApplied, 10, "r", effect.RecordApplied); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("SettleSlot while quarantined = %v", err)
			}
			if _, err := store.HoldSlot(opID, true, effect.Hold); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("HoldSlot while quarantined = %v", err)
			}
			if _, err := store.ObserveSlot(opID); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("ObserveSlot while quarantined = %v", err)
			}
			if err := store.StageCheckpointBridge("i", "h1"); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("StageCheckpointBridge while quarantined = %v", err)
			}
			if err := store.RepairCheckpoint("h1", "i"); !errors.Is(err, ErrDurabilityQuarantined) {
				t.Fatalf("RepairCheckpoint while quarantined = %v", err)
			}

			// ReconcileDurability must stay quarantined while SyncDir continues failing.
			ffs.setPersistentDirSyncFail(errInjectedFault)
			if err := store.ReconcileDurability(); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("ReconcileDurability while dir sync broken = %v, want DurabilityUnknown", err)
			}
			if _, active := store.Quarantine(); !active {
				t.Fatal("quarantine cleared despite failing SyncDir")
			}

			// Once SyncDir succeeds, ReconcileDurability validates disk state and lifts quarantine.
			ffs.clear()
			if err := store.ReconcileDurability(); err != nil {
				t.Fatalf("ReconcileDurability after dir recovery: %v", err)
			}
			if q, active := store.Quarantine(); active {
				t.Fatalf("quarantine still active after successful reconcile: %+v", q)
			}
			assertBudgetConserved(t, store, 100, 0, 40, 60)
			if store.Slots()[0].Status != SlotSending || store.Slots()[0].Attempts != 1 {
				t.Fatalf("reconciled slot mismatch: %+v", store.Slots())
			}

			// Because EndOwnership released custody during quarantine, BeginOwnership succeeds after reconcile.
			reowned, err := store.BeginOwnership(testFaultScope())
			if err != nil || reowned.Epoch != owner.Epoch+1 {
				t.Fatalf("BeginOwnership after quarantined EndOwnership + reconcile = (%+v, %v), want epoch %d",
					reowned, err, owner.Epoch+1)
			}
			if err := store.EndOwnership(reowned); err != nil {
				t.Fatalf("EndOwnership(reowned): %v", err)
			}

			// Normal settlement resumes and conserves budget.
			if _, err := store.SettleSlot(opID, SlotApplied, 22, "rcpt-ok", effect.RecordApplied); err != nil {
				t.Fatalf("SettleSlot after reconcile: %v", err)
			}
			assertBudgetConserved(t, store, 100, 22, 0, 78)
		})
	}
}

func TestDurableStorePostRenameNoRollbackAcrossOperations(t *testing.T) {
	t.Run("SettleSlot_keeps_applied_and_blocks_next_spend_until_reconcile", func(t *testing.T) {
		dir := t.TempDir()
		scope := testFaultScope()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})
		owner, err := store.BeginOwnership(scope)
		if err != nil {
			t.Fatal(err)
		}
		fence := store.Fence()
		if _, err := store.CommitDecisionAndSlots(mater.Guard{Owner: owner, Revision: fence.Revision, Trigger: "t1", Version: "v1", Step: 1}, fence.TaskGeneration, DecisionProposal{
			ModelVersion:   "m1",
			TaskGeneration: fence.TaskGeneration,
			CursorAfter:    1,
			Slots: []OutboxSlot{
				{SlotName: "s1#0", ActionKind: "send", MaxCost: 40},
				{SlotName: "s2#1", ActionKind: "send", MaxCost: 20},
			},
		}); err != nil {
			t.Fatal(err)
		}
		op1, op2 := store.Slots()[0].OperationID, store.Slots()[1].OperationID
		if _, err := store.MarkSlotSending(op1, store.Fence()); err != nil {
			t.Fatal(err)
		}

		// SettleSlot hits PhaseSyncDir: must keep SlotApplied & Spent=15, quarantine op1, and block op2 spend.
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		if _, err := store.SettleSlot(op1, SlotApplied, 15, "rcpt-15", effect.RecordApplied); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("SettleSlot err=%v want DurabilityUnknown", err)
		}
		if s0 := store.Slots()[0]; s0.Status != SlotApplied || s0.ActualCost != 15 || s0.ReceiptRef != "rcpt-15" {
			t.Fatalf("SettleSlot rolled back on DurabilityUnknown: %+v", s0)
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)
		q, active := store.Quarantine()
		if !active || q.Operation != "SettleSlot" || !slices.Equal(q.OpIDs, []string{op1}) {
			t.Fatalf("quarantine=%+v active=%v", q, active)
		}
		// Freed 25 units cannot be spent until durability is reconciled.
		if _, err := store.MarkSlotSending(op2, store.Fence()); !errors.Is(err, ErrDurabilityQuarantined) {
			t.Fatalf("MarkSlotSending(op2) while quarantined = %v, want ErrDurabilityQuarantined", err)
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}
		if _, err := store.MarkSlotSending(op2, store.Fence()); err != nil {
			t.Fatalf("MarkSlotSending(op2) after reconcile: %v", err)
		}
		assertBudgetConserved(t, store, 100, 15, 20, 65)

		// SettleSlot(SlotRejected, actualCost=0) hitting PhaseSyncDir keeps SlotRejected & quarantines op2.
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		if _, err := store.SettleSlot(op2, SlotRejected, 0, "rcpt-rej", effect.RecordRejected); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("SettleSlot(SlotRejected) err=%v want DurabilityUnknown", err)
		}
		if s1 := store.Slots()[1]; s1.Status != SlotRejected || s1.ReceiptRef != "rcpt-rej" {
			t.Fatalf("SettleSlot(SlotRejected) rolled back: %+v", s1)
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability(SlotRejected): %v", err)
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)
	})

	t.Run("HoldSlot_conservative_and_release_quarantine", func(t *testing.T) {
		for _, releaseUnused := range []bool{false, true} {
			name := fmt.Sprintf("releaseUnused=%v", releaseUnused)
			t.Run(name, func(t *testing.T) {
				store, _, ffs, _, opID := openFaultStoreWithPlannedSlot(t, 100, 30)
				if _, err := store.MarkSlotSending(opID, store.Fence()); err != nil {
					t.Fatal(err)
				}
				ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
				if _, err := store.HoldSlot(opID, releaseUnused, effect.Hold); !durable.IsDurabilityUnknown(err) {
					t.Fatalf("HoldSlot err=%v want DurabilityUnknown", err)
				}
				if store.Slots()[0].Status != SlotHeld {
					t.Fatalf("HoldSlot wrongly rolled back status=%s", store.Slots()[0].Status)
				}
				if releaseUnused {
					assertBudgetConserved(t, store, 100, 0, 0, 100)
				} else {
					assertBudgetConserved(t, store, 100, 0, 30, 70)
				}
				q, active := store.Quarantine()
				if !active || q.Operation != "HoldSlot" || !slices.Equal(q.OpIDs, []string{opID}) {
					t.Fatalf("quarantine=%+v active=%v", q, active)
				}
				if err := store.ReconcileDurability(); err != nil {
					t.Fatalf("ReconcileDurability: %v", err)
				}
				if store.Slots()[0].Status != SlotHeld {
					t.Fatalf("reconciled slot=%+v want SlotHeld", store.Slots()[0])
				}
			})
		}
	})

	t.Run("CommitDecisionAndSlots_and_BeginOwnership_and_Checkpoint", func(t *testing.T) {
		dir := t.TempDir()
		scope := testFaultScope()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})

		// BeginOwnership hits PhaseSyncDir: epoch stays 1 (not decremented), active stays false.
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		if _, err := store.BeginOwnership(scope); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("BeginOwnership err=%v want DurabilityUnknown", err)
		}
		if store.Fence().OwnerEpoch != 1 {
			t.Fatalf("BeginOwnership rolled back epoch to %d", store.Fence().OwnerEpoch)
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability(BeginOwnership): %v", err)
		}
		// Next BeginOwnership must advance strictly monotonically to epoch 2.
		owner, err := store.BeginOwnership(scope)
		if err != nil || owner.Epoch != 2 {
			t.Fatalf("BeginOwnership after reconcile = (%+v, %v), want epoch 2", owner, err)
		}

		// CommitDecisionAndSlots with 2 slots hits PhaseSyncDir: both opIDs quarantined in sorted order, decision stays committed.
		fence := store.Fence()
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		if _, err := store.CommitDecisionAndSlots(mater.Guard{Owner: owner, Revision: fence.Revision, Trigger: "t2", Version: "v1", Step: 1}, fence.TaskGeneration, DecisionProposal{
			ModelVersion:   "m1",
			TaskGeneration: fence.TaskGeneration,
			CursorAfter:    2,
			Slots: []OutboxSlot{
				{SlotName: "z-slot#1", ActionKind: "send", MaxCost: 10},
				{SlotName: "a-slot#0", ActionKind: "send", MaxCost: 10},
			},
		}); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("CommitDecisionAndSlots err=%v want DurabilityUnknown", err)
		}
		if store.Fence().Revision != 1 || len(store.Slots()) != 2 || len(store.Decisions()) != 1 {
			t.Fatalf("CommitDecisionAndSlots rolled back on DurabilityUnknown: fence=%+v slots=%d dec=%d",
				store.Fence(), len(store.Slots()), len(store.Decisions()))
		}
		q, active := store.Quarantine()
		wantOps := []string{store.Slots()[0].OperationID, store.Slots()[1].OperationID}
		slices.Sort(wantOps)
		if !active || q.Operation != "CommitDecisionAndSlots" || !slices.Equal(q.OpIDs, wantOps) {
			t.Fatalf("quarantine=%+v want sorted OpIDs=%v", q, wantOps)
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability(Commit): %v", err)
		}

		// StageCheckpointBridge + RepairCheckpoint post-rename quarantine.
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		if err := store.StageCheckpointBridge("intent-cp", "head-cp"); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("StageCheckpointBridge err=%v want DurabilityUnknown", err)
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability(StageCheckpointBridge): %v", err)
		}
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		if err := store.RepairCheckpoint("head-cp", "intent-cp"); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("RepairCheckpoint err=%v want DurabilityUnknown", err)
		}
		if store.CheckpointHead() != "head-cp" {
			t.Fatalf("CheckpointHead=%q want head-cp (no rollback)", store.CheckpointHead())
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability(RepairCheckpoint): %v", err)
		}
		if store.CheckpointHead() != "head-cp" {
			t.Fatalf("CheckpointHead after reconcile=%q want head-cp", store.CheckpointHead())
		}
	})
}

func TestDurableStorePostRenamePowerLossAndFailClosedReconcile(t *testing.T) {
	store, dir, ffs, _, opID := openFaultStoreWithPlannedSlot(t, 100, 35)
	preRenameDisk := readDiskStateBytes(t, dir)

	// MarkSlotSending replaces file then fails SyncDir -> DurabilityUnknown, in-memory keeps hold & SlotSending.
	ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
	if _, err := store.MarkSlotSending(opID, store.Fence()); !durable.IsDurabilityUnknown(err) {
		t.Fatalf("MarkSlotSending err=%v want DurabilityUnknown", err)
	}
	assertBudgetConserved(t, store, 100, 0, 35, 65)

	// Fail-closed check 1: corrupt budget on disk must NOT corrupt in-memory BudgetLedger or lift quarantine.
	statePath := filepath.Join(dir, obligationStateFile)
	currentDisk := readDiskStateBytes(t, dir)
	var doc persistedObligationState
	if err := json.Unmarshal(currentDisk, &doc); err != nil {
		t.Fatal(err)
	}
	doc.Budget.Held = 999
	corruptBytes, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, corruptBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileDurability(); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("ReconcileDurability(corrupt disk) = %v, want ErrInvalidBudget", err)
	}
	if _, active := store.Quarantine(); !active {
		t.Fatal("quarantine lifted despite corrupt disk budget")
	}
	assertBudgetConserved(t, store, 100, 0, 35, 65)

	// Fail-closed check 2: missing state file on disk fails closed and preserves quarantine.
	if err := os.Remove(statePath); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileDurability(); !errors.Is(err, os.ErrNotExist) || !durable.IsDurabilityUnknown(err) {
		t.Fatalf("ReconcileDurability(missing file) = %v, want ErrNotExist + DurabilityUnknown", err)
	}
	if _, active := store.Quarantine(); !active {
		t.Fatal("quarantine lifted despite missing state file")
	}

	// Power-loss branch: restore pre-rename obligation_state.json (simulating un-fsynced rename dropped on crash).
	if err := os.WriteFile(statePath, preRenameDisk, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileDurability(); err != nil {
		t.Fatalf("ReconcileDurability(power-loss pre-rename disk): %v", err)
	}
	if _, active := store.Quarantine(); active {
		t.Fatal("quarantine still active after clean reconcile")
	}
	// Memory and budget must now exactly match authoritative disk state (SlotPlanned, Held=0).
	assertBudgetConserved(t, store, 100, 0, 0, 100)
	if s0 := store.Slots()[0]; s0.Status != SlotPlanned || s0.Attempts != 0 {
		t.Fatalf("slot after power-loss reconcile = %+v, want SlotPlanned attempts=0", s0)
	}
}

func TestDurableStoreObligationHostPostRenameRecoveryAtMostOnce(t *testing.T) {
	ctx := context.Background()
	scope := testFaultScope()
	manifest := testObligationManifest(scope)

	t.Run("PhaseSyncDir_on_MarkSlotSending_stops_before_Send_and_recovers_once", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})
		rx := NewMemoryReceiver(true, 15)
		oh, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}
		gate, err := mater.NewWindowGate("evidence")
		if err != nil {
			t.Fatal(err)
		}
		_ = gate.RecordFinal("evidence")

		k1 := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "host-sync-1"}
		b1 := mater.RequestBinding{Destination: "reviewer", Conversation: "rel", Purpose: "audit", BodyDigest: "sha256:hs1"}
		sp1 := IntakeSpec{SlotName: "hs-slot", ActionKind: "commission", Payload: "p1", MaxCost: 25, InputDigest: "sha256:in-hs1"}
		if _, _, err := oh.Submit(k1, b1, sp1); err != nil {
			t.Fatal(err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "slot planned", func() bool { return len(store.Slots()) == 1 })
		opID := store.Slots()[0].OperationID

		// Inject PhaseSyncDir on MarkSlotSending inside DispatchPlanned.
		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		proof := mater.NewPurposeProof(scope, b1.Purpose, sp1.InputDigest)
		if _, err := oh.DispatchPlanned(ctx, gate, proof); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("DispatchPlanned err=%v want DurabilityUnknown", err)
		}
		// Receiver must NOT have been called; budget hold must remain reserved; store quarantined.
		if rx.SendCount(opID) != 0 {
			t.Fatalf("receiver called despite MarkSlotSending DurabilityUnknown: SendCount=%d", rx.SendCount(opID))
		}
		assertBudgetConserved(t, store, 100, 0, 25, 75)
		if _, active := store.Quarantine(); !active {
			t.Fatal("expected store quarantine after MarkSlotSending PhaseSyncDir")
		}
		// ReconcileSending cannot mutate while store is quarantined.
		if _, err := oh.ReconcileSending(ctx, true); !errors.Is(err, ErrDurabilityQuarantined) {
			t.Fatalf("ReconcileSending while quarantined = %v, want ErrDurabilityQuarantined", err)
		}
		if rx.SendCount(opID) != 0 {
			t.Fatalf("receiver called while quarantined: SendCount=%d", rx.SendCount(opID))
		}

		// Reconcile durability first, then ReconcileSending recovers cleanly via RetrySame -> SendCount == 1.
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}
		outcomes, err := oh.ReconcileSending(ctx, true)
		if err != nil {
			t.Fatalf("ReconcileSending after reconcile: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Disposition != effect.RetrySame || outcomes[0].Status != SlotApplied {
			t.Fatalf("ReconcileSending outcomes=%+v want RetrySame->SlotApplied", outcomes)
		}
		if rx.SendCount(opID) != 1 {
			t.Fatalf("SendCount=%d want 1 (at-most-once)", rx.SendCount(opID))
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)

		if err := oh.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("PhaseSyncDir_on_SettleSlot_after_Send_never_resends_on_restart", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})
		rx := NewMemoryReceiver(true, 15)
		oh, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
			Faults: &ObligationFaults{
				// Arm PhaseSyncDir right before applyReceipt -> SettleSlot runs.
				AfterSendBeforeSettle: func(string, DeliveryReceipt) error {
					ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
					return nil
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		gate, err := mater.NewWindowGate("evidence")
		if err != nil {
			t.Fatal(err)
		}
		_ = gate.RecordFinal("evidence")

		k1 := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "host-settle-1"}
		b1 := mater.RequestBinding{Destination: "reviewer", Conversation: "rel", Purpose: "audit", BodyDigest: "sha256:hs2"}
		sp1 := IntakeSpec{SlotName: "hs-settle", ActionKind: "commission", Payload: "p2", MaxCost: 25, InputDigest: "sha256:in-hs2"}
		if _, _, err := oh.Submit(k1, b1, sp1); err != nil {
			t.Fatal(err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "slot planned", func() bool { return len(store.Slots()) == 1 })
		opID := store.Slots()[0].OperationID

		proof := mater.NewPurposeProof(scope, b1.Purpose, sp1.InputDigest)
		if _, err := oh.DispatchPlanned(ctx, gate, proof); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("DispatchPlanned err=%v want DurabilityUnknown on SettleSlot", err)
		}
		if rx.SendCount(opID) != 1 {
			t.Fatalf("SendCount=%d want 1", rx.SendCount(opID))
		}
		if store.Slots()[0].Status != SlotApplied {
			t.Fatalf("SettleSlot rolled back to %s on DurabilityUnknown", store.Slots()[0].Status)
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)
		// Reconcile so oh.Drain can cleanly finish EndOwnership on the first host.
		if err := store.ReconcileDurability(); err != nil {
			t.Fatal(err)
		}
		if err := oh.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr; err != nil {
			t.Fatal(err)
		}

		// Simulate fresh process reopen from disk + Recover: must NOT re-send and must conserve budget.
		reopened, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		oh2, err := NewObligationHost(ObligationConfig{
			Store:         reopened,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}
		runErr2 := make(chan error, 1)
		go func() { runErr2 <- oh2.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "reopened owner active", func() bool { return reopened.Fence().OwnerEpoch == 2 })
		if err := oh2.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr2; err != nil {
			t.Fatal(err)
		}
		if rx.SendCount(opID) != 1 {
			t.Fatalf("duplicate send on restart: SendCount=%d want 1", rx.SendCount(opID))
		}
		assertBudgetConserved(t, reopened, 100, 15, 0, 85)
	})
}

type lookupHookReceiver struct {
	*MemoryReceiver
	onLookup func()
}

func (r *lookupHookReceiver) Lookup(ctx context.Context, opID string) (effect.Lookup, DeliveryReceipt, error) {
	if r.onLookup != nil {
		r.onLookup()
	}
	return r.MemoryReceiver.Lookup(ctx, opID)
}

func TestDurableStoreObligationHostPostRenameLifecycleAndReown(t *testing.T) {
	ctx := context.Background()
	scope := testFaultScope()
	manifest := testObligationManifest(scope)

	t.Run("Run_commit_PhaseSyncDir_reconcile_reown_same_store", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})
		rx := NewMemoryReceiver(true, 15)

		oh1, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
			Faults: &ObligationFaults{
				BeforeCommit: func(mater.Guard) error {
					ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
					return nil
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		gate, err := mater.NewWindowGate("evidence")
		if err != nil {
			t.Fatal(err)
		}
		_ = gate.RecordFinal("evidence")

		k1 := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "reown-commit-1"}
		b1 := mater.RequestBinding{Destination: "reviewer", Conversation: "rel", Purpose: "audit", BodyDigest: "sha256:rc1"}
		sp1 := IntakeSpec{SlotName: "rc-slot", ActionKind: "commission", Payload: "p1", MaxCost: 25, InputDigest: "sha256:in-rc1"}
		if _, _, err := oh1.Submit(k1, b1, sp1); err != nil {
			t.Fatal(err)
		}

		run1ErrCh := make(chan error, 1)
		go func() { run1ErrCh <- oh1.Run(ctx) }()
		run1Err := <-run1ErrCh
		if !durable.IsDurabilityUnknown(run1Err) || !errors.Is(run1Err, ErrDurabilityQuarantined) {
			t.Fatalf("oh1.Run err=%v, want both DurabilityUnknown and ErrDurabilityQuarantined", run1Err)
		}
		if q, active := store.Quarantine(); !active || q.Operation != "CommitDecisionAndSlots" {
			t.Fatalf("quarantine=%+v active=%v, want CommitDecisionAndSlots", q, active)
		}
		if store.Fence().OwnerEpoch != 1 {
			t.Fatalf("OwnerEpoch=%d want 1", store.Fence().OwnerEpoch)
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}

		// Start a new host directly on the SAME store instance (no reopen from disk).
		oh2, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}
		run2ErrCh := make(chan error, 1)
		go func() { run2ErrCh <- oh2.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "oh2 acquired epoch 2", func() bool {
			return store.Fence().OwnerEpoch == 2
		})

		slots := store.Slots()
		if len(slots) != 1 || slots[0].Status != SlotPlanned {
			t.Fatalf("slots=%+v want 1 SlotPlanned", slots)
		}
		opID := slots[0].OperationID
		proof := mater.NewPurposeProof(scope, b1.Purpose, sp1.InputDigest)
		dispatched, err := oh2.DispatchPlanned(ctx, gate, proof)
		if err != nil {
			t.Fatalf("oh2.DispatchPlanned: %v", err)
		}
		if len(dispatched) != 1 || dispatched[0].Status != SlotApplied || rx.SendCount(opID) != 1 {
			t.Fatalf("dispatched=%+v SendCount=%d, want 1 SlotApplied & SendCount=1", dispatched, rx.SendCount(opID))
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)

		if err := oh2.Drain(ctx); err != nil {
			t.Fatalf("oh2.Drain: %v", err)
		}
		if err := <-run2ErrCh; err != nil {
			t.Fatalf("oh2.Run: %v", err)
		}
		if store.Fence().OwnerEpoch != 2 || rx.SendCount(opID) != 1 {
			t.Fatalf("final epoch=%d SendCount=%d", store.Fence().OwnerEpoch, rx.SendCount(opID))
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)
	})

	t.Run("Drain_EndOwnership_PhaseSyncDir_reconcile_BeginOwnership_succeeds", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})
		rx := NewMemoryReceiver(true, 15)

		oh, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}
		k1 := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "drain-eo-1"}
		b1 := mater.RequestBinding{Destination: "reviewer", Conversation: "rel", Purpose: "audit", BodyDigest: "sha256:de1"}
		sp1 := IntakeSpec{SlotName: "de-slot", ActionKind: "commission", Payload: "p1", MaxCost: 20, InputDigest: "sha256:in-de1"}
		if _, _, err := oh.Submit(k1, b1, sp1); err != nil {
			t.Fatal(err)
		}

		runErrCh := make(chan error, 1)
		go func() { runErrCh <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "epoch 1 committed slot", func() bool {
			return store.Fence().OwnerEpoch == 1 && len(store.Slots()) == 1
		})

		ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
		drainErr := oh.Drain(ctx)
		if !durable.IsDurabilityUnknown(drainErr) {
			t.Fatalf("oh.Drain err=%v, want DurabilityUnknown", drainErr)
		}
		if runErr := <-runErrCh; !durable.IsDurabilityUnknown(runErr) {
			t.Fatalf("oh.Run err=%v, want DurabilityUnknown", runErr)
		}
		if q, active := store.Quarantine(); !active || q.Operation != "EndOwnership" || q.Phase != durable.PhaseSyncDir {
			t.Fatalf("quarantine=%+v active=%v, want EndOwnership/PhaseSyncDir", q, active)
		}
		if _, err := store.BeginOwnership(scope); !errors.Is(err, ErrDurabilityQuarantined) {
			t.Fatalf("BeginOwnership before reconcile = %v, want ErrDurabilityQuarantined", err)
		}

		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}
		owner2, err := store.BeginOwnership(scope)
		if err != nil || owner2.Epoch != 2 {
			t.Fatalf("BeginOwnership after reconcile = (%+v, %v), want epoch 2", owner2, err)
		}
		if err := store.EndOwnership(owner2); err != nil {
			t.Fatalf("EndOwnership(owner2): %v", err)
		}
	})

	t.Run("Recover_ReconcileSending_PhaseSyncDir_releases_custody_for_reown", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDurableStore(dir, scope, 100)
		if err != nil {
			t.Fatal(err)
		}
		ffs := newFaultFS()
		store.setReplacer(&durable.Replacer{FS: ffs})
		owner1, err := store.BeginOwnership(scope)
		if err != nil {
			t.Fatal(err)
		}
		fence := store.Fence()
		if _, err := store.CommitDecisionAndSlots(mater.Guard{
			Owner: owner1, Revision: fence.Revision, Trigger: "rec-1", Version: "v1", Step: 1,
		}, fence.TaskGeneration, DecisionProposal{
			ModelVersion:   "m1",
			TaskGeneration: fence.TaskGeneration,
			CursorAfter:    1,
			Slots:          []OutboxSlot{{SlotName: "rec-slot#0", ActionKind: "send", MaxCost: 25}},
		}); err != nil {
			t.Fatal(err)
		}
		opID := store.Slots()[0].OperationID
		if _, err := store.MarkSlotSending(opID, store.Fence()); err != nil {
			t.Fatal(err)
		}
		if err := store.EndOwnership(owner1); err != nil {
			t.Fatal(err)
		}

		baseRx := NewMemoryReceiver(true, 15)
		baseRx.SetApplied(opID, DeliveryReceipt{ReceiptRef: "rcpt-pre", ActualCost: 15})
		var armed sync.Once
		rx := &lookupHookReceiver{
			MemoryReceiver: baseRx,
			onLookup: func() {
				armed.Do(func() {
					ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
				})
			},
		}

		oh1, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}
		run1Err := oh1.Run(ctx)
		if !durable.IsDurabilityUnknown(run1Err) {
			t.Fatalf("oh1.Run recover err=%v, want DurabilityUnknown", run1Err)
		}
		if err := store.ReconcileDurability(); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}

		// New host on the SAME store acquires epoch 3 cleanly even though obligation.go:450 ignored EndOwnership's error.
		oh2, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      baseRx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}
		run2ErrCh := make(chan error, 1)
		go func() { run2ErrCh <- oh2.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "oh2 acquired epoch 3", func() bool {
			return store.Fence().OwnerEpoch == 3
		})
		if err := oh2.Drain(ctx); err != nil {
			t.Fatalf("oh2.Drain: %v", err)
		}
		if err := <-run2ErrCh; err != nil {
			t.Fatalf("oh2.Run: %v", err)
		}
		if baseRx.SendCount(opID) != 0 {
			t.Fatalf("SendCount=%d want 0 (already applied before recover)", baseRx.SendCount(opID))
		}
		assertBudgetConserved(t, store, 100, 15, 0, 85)
	})
}

func TestDurableStoreOldFormatReopenAndBudgetConservation(t *testing.T) {
	scope := mater.Scope{
		Tenant:      "legacy-tenant",
		Application: "ada-v02",
		Subject:     "obligations",
		Kind:        mater.Obligation,
	}
	dir := t.TempDir()

	// Exact pre-mater/durable v0.2.0 obligation_state.json schema (no quarantine fields,
	// pendingBridge omitted, mixed applied/sending/planned outbox slots + active hold).
	const oldFormatJSON = `{
  "scope": {"Tenant": "legacy-tenant", "Application": "ada-v02", "Subject": "obligations", "Kind": 2},
  "ownerEpoch": 4,
  "revision": 2,
  "taskGeneration": 7,
  "cursor": 3,
  "budget": {
    "total": 100,
    "spent": 25,
    "held": 30,
    "holds": {"op-legacy-sending": 30},
    "settled": {"op-legacy-applied": 25},
    "settled_order": ["op-legacy-applied"]
  },
  "requests": {
    "kd-1": {
      "seq": 0,
      "keyDigest": "kd-1",
      "key": {
        "Scope": {"Tenant": "legacy-tenant", "Application": "ada-v02", "Subject": "obligations", "Kind": 2},
        "AuthSource": "legacy-peer",
        "RequestID": "req-legacy-1"
      },
      "binding": {"Destination": "dest-1", "Conversation": "conv-1", "Purpose": "audit", "BodyDigest": "sha256:legacy-body-1"},
      "spec": {"slotName": "legacy-slot", "actionKind": "send", "payload": "hello-legacy", "maxCost": 30, "inputDigest": "sha256:legacy-in-1"},
      "receiptId": "rcpt-intake-legacy-1"
    }
  },
  "intakeOrder": ["kd-1"],
  "decisions": {
    "dec-legacy-1": {
      "decisionId": "dec-legacy-1",
      "key": {
        "Scope": {"Tenant": "legacy-tenant", "Application": "ada-v02", "Subject": "obligations", "Kind": 2},
        "Trigger": "kd-1",
        "Step": 1,
        "Version": "ada.obligation/v1"
      },
      "modelVersion": "model-v0",
      "cursorAfter": 3,
      "revision": 2,
      "operationIds": ["op-legacy-applied", "op-legacy-sending", "op-legacy-planned"]
    }
  },
  "outbox": {
    "op-legacy-applied": {
      "operationId": "op-legacy-applied",
      "decisionId": "dec-legacy-1",
      "slotName": "s-applied#0",
      "actionKind": "send",
      "payload": "p0",
      "destination": "dest-1",
      "purpose": "audit",
      "inputDigest": "sha256:in0",
      "purposeProof": {
        "Scope": {"Tenant": "legacy-tenant", "Application": "ada-v02", "Subject": "obligations", "Kind": 2},
        "Purpose": "audit",
        "InputDigest": "sha256:in0",
        "ProofDigest": "sha256:proof0"
      },
      "modelVersion": "model-v0",
      "status": "applied",
      "attempts": 1,
      "maxCost": 25,
      "actualCost": 25,
      "receiptRef": "rcpt-legacy-0",
      "lastDisposition": "record_applied"
    },
    "op-legacy-sending": {
      "operationId": "op-legacy-sending",
      "decisionId": "dec-legacy-1",
      "slotName": "s-sending#1",
      "actionKind": "send",
      "payload": "p1",
      "destination": "dest-1",
      "purpose": "audit",
      "inputDigest": "sha256:in1",
      "purposeProof": {
        "Scope": {"Tenant": "legacy-tenant", "Application": "ada-v02", "Subject": "obligations", "Kind": 2},
        "Purpose": "audit",
        "InputDigest": "sha256:in1",
        "ProofDigest": "sha256:proof1"
      },
      "modelVersion": "model-v0",
      "status": "sending",
      "attempts": 2,
      "maxCost": 30,
      "actualCost": 0
    },
    "op-legacy-planned": {
      "operationId": "op-legacy-planned",
      "decisionId": "dec-legacy-1",
      "slotName": "s-planned#2",
      "actionKind": "send",
      "payload": "p2",
      "destination": "dest-1",
      "purpose": "audit",
      "inputDigest": "sha256:in2",
      "purposeProof": {
        "Scope": {"Tenant": "legacy-tenant", "Application": "ada-v02", "Subject": "obligations", "Kind": 2},
        "Purpose": "audit",
        "InputDigest": "sha256:in2",
        "ProofDigest": "sha256:proof2"
      },
      "modelVersion": "model-v0",
      "status": "planned",
      "attempts": 0,
      "maxCost": 15,
      "actualCost": 0
    }
  },
  "outboxOrder": ["op-legacy-applied", "op-legacy-sending", "op-legacy-planned"],
  "checkpointHead": "head-legacy-4"
}
`
	statePath := filepath.Join(dir, obligationStateFile)
	if err := os.WriteFile(statePath, []byte(oldFormatJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	// Negative reopen checks: wrong scope, wrong total budget.
	wrongScope := scope
	wrongScope.Subject = "other"
	if _, err := OpenDurableStore(dir, wrongScope, 100); !errors.Is(err, ErrScopeMismatch) {
		t.Fatalf("OpenDurableStore(wrong scope) = %v, want ErrScopeMismatch", err)
	}
	if _, err := OpenDurableStore(dir, scope, 90); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("OpenDurableStore(wrong total) = %v, want ErrInvalidBudget", err)
	}

	// Valid old-format reopen.
	store, err := OpenDurableStore(dir, scope, 100)
	if err != nil {
		t.Fatalf("OpenDurableStore(old format): %v", err)
	}
	if q, active := store.Quarantine(); active {
		t.Fatalf("fresh reopen must not be quarantined: %+v", q)
	}
	if got := store.Fence(); got != (mater.Fence{OwnerEpoch: 4, Revision: 2, TaskGeneration: 7}) {
		t.Fatalf("restored Fence=%+v, want {4,2,7}", got)
	}
	if store.CheckpointHead() != "head-legacy-4" {
		t.Fatalf("CheckpointHead=%q, want head-legacy-4", store.CheckpointHead())
	}
	if len(store.Requests()) != 1 || len(store.Decisions()) != 1 || len(store.Slots()) != 3 {
		t.Fatalf("restored counts req=%d dec=%d slots=%d", len(store.Requests()), len(store.Decisions()), len(store.Slots()))
	}
	if req0 := store.Requests()[0]; req0.Key.RequestID != "req-legacy-1" || req0.Binding.BodyDigest != "sha256:legacy-body-1" {
		t.Fatalf("restored request mismatch: %+v", req0)
	}
	if dec0 := store.Decisions()["dec-legacy-1"]; dec0.Key.Version != "ada.obligation/v1" || dec0.Key.Step != 1 {
		t.Fatalf("restored decision mismatch: %+v", dec0)
	}
	if s0 := store.Slots()[0]; s0.PurposeProof.ProofDigest != "sha256:proof0" || s0.ReceiptRef != "rcpt-legacy-0" {
		t.Fatalf("restored applied slot mismatch: %+v", s0)
	}
	assertBudgetConserved(t, store, 100, 25, 30, 45)

	// Interleave pre-rename fault, post-rename dir-sync fault + reconcile, settlement, and hold
	// while asserting strict budget conservation at every single boundary.
	ffs := newFaultFS()
	store.setReplacer(&durable.Replacer{FS: ffs})

	owner, err := store.BeginOwnership(scope)
	if err != nil || owner.Epoch != 5 {
		t.Fatalf("BeginOwnership = (%+v, %v), want epoch 5", owner, err)
	}

	// Pre-rename fault during SettleSlot on legacy sending op rolls back hold cleanly.
	ffs.armOnce(durable.PhaseSyncTemp, errInjectedFault)
	if _, err := store.SettleSlot("op-legacy-sending", SlotApplied, 20, "rcpt-legacy-1", effect.RecordApplied); !durable.IsNotReplaced(err) {
		t.Fatalf("SettleSlot pre-rename err=%v", err)
	}
	assertBudgetConserved(t, store, 100, 25, 30, 45)

	// Post-rename PhaseSyncDir fault during SettleSlot keeps Spent=45 (25+20), Held=0, Avail=55, quarantines.
	ffs.armOnce(durable.PhaseSyncDir, errInjectedFault)
	if _, err := store.SettleSlot("op-legacy-sending", SlotApplied, 20, "rcpt-legacy-1", effect.RecordApplied); !durable.IsDurabilityUnknown(err) {
		t.Fatalf("SettleSlot post-rename err=%v", err)
	}
	assertBudgetConserved(t, store, 100, 45, 0, 55)
	if err := store.ReconcileDurability(); err != nil {
		t.Fatalf("ReconcileDurability: %v", err)
	}
	assertBudgetConserved(t, store, 100, 45, 0, 55)

	// Reserve and conservatively hold op-legacy-planned (cost=15).
	if _, err := store.MarkSlotSending("op-legacy-planned", store.Fence()); err != nil {
		t.Fatalf("MarkSlotSending(op-legacy-planned): %v", err)
	}
	assertBudgetConserved(t, store, 100, 45, 15, 40)
	if _, err := store.HoldSlot("op-legacy-planned", false, effect.Hold); err != nil {
		t.Fatalf("HoldSlot(op-legacy-planned): %v", err)
	}
	assertBudgetConserved(t, store, 100, 45, 15, 40)

	if err := store.StageCheckpointBridge("intent-legacy", "head-legacy-5"); err != nil {
		t.Fatalf("StageCheckpointBridge: %v", err)
	}
	if err := store.RepairCheckpoint("head-legacy-5", "intent-legacy"); err != nil {
		t.Fatalf("RepairCheckpoint: %v", err)
	}
	if err := store.EndOwnership(owner); err != nil {
		t.Fatalf("EndOwnership: %v", err)
	}
	assertNoTempFiles(t, dir)

	// Reopen freshly from disk and verify exact state + budget conservation.
	reopened, err := OpenDurableStore(dir, scope, 100)
	if err != nil {
		t.Fatalf("reopen after migrations: %v", err)
	}
	assertBudgetConserved(t, reopened, 100, 45, 15, 40)
	if got := reopened.Fence(); got != (mater.Fence{OwnerEpoch: 5, Revision: 2, TaskGeneration: 7}) {
		t.Fatalf("reopened Fence=%+v, want {5,2,7}", got)
	}
	if reopened.CheckpointHead() != "head-legacy-5" {
		t.Fatalf("reopened CheckpointHead=%q, want head-legacy-5", reopened.CheckpointHead())
	}
	gotSlots := reopened.Slots()
	if len(gotSlots) != 3 || gotSlots[0].Status != SlotApplied || gotSlots[1].Status != SlotApplied || gotSlots[2].Status != SlotHeld {
		t.Fatalf("reopened slots mismatch: %+v", gotSlots)
	}
	// Verify file permissions preserved at 0o600.
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("obligation_state.json perm=%o, want 0600", perm)
	}

	// Invalid JSON on disk must fail closed on reopen.
	badDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(badDir, obligationStateFile), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDurableStore(badDir, scope, 100); err == nil {
		t.Fatal("expected OpenDurableStore to fail closed on invalid JSON")
	}
}
