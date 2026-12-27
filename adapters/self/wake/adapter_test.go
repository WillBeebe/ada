package wake_test

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/wake"
	"github.com/WillBeebe/ada/self"
	evcontract "github.com/WillBeebe/eventum/contract"
)

type failingEmitter struct {
	fail  atomic.Bool
	inner *wake.MemoryEmitter
}

func (f *failingEmitter) EmitEvent(ctx context.Context, ev evcontract.Event, raw []byte) error {
	if f.fail.Load() {
		return errors.New("transient ingress failure")
	}
	return f.inner.EmitEvent(ctx, ev, raw)
}

func TestWakeAdapterContractAndSafety(t *testing.T) {
	ctx := t.Context()
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	mem := wake.NewMemoryEmitter(16)
	fe := &failingEmitter{inner: mem}

	// Dark by default when Flags.Reflection is false.
	dark, err := wake.New(wake.Config{Subject: subj, Emitter: mem, Clock: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if err := dark.RequestWake(ctx, subj, "qdk-1", "question:q-1"); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable when dark, got %v", err)
	}
	if len(mem.Events()) != 0 {
		t.Fatal("dark adapter emitted event")
	}

	// Forbidden event types rejected at construction.
	for _, badType := range []string{"self.wake", "sui.grant.issue", "sui.dispatch.run", "sui.launch.trial", "sui.enroll.study"} {
		if _, err := wake.New(wake.Config{Flags: self.FeatureFlags{Reflection: true}, Subject: subj, EventType: badType, Emitter: mem}); err == nil {
			t.Fatalf("expected forbidden event type %q rejected", badType)
		}
	}

	a, err := wake.New(wake.Config{
		Flags: self.FeatureFlags{Reflection: true}, Subject: subj, Emitter: fe,
		Clock: func() time.Time { return now }, MaxTrackedKeys: 2, MaxEmits: 2,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Cross-subject request fails with uniform ErrUnavailable.
	if err := a.RequestWake(ctx, self.Subject{Tenant: "other", ID: "ada-01"}, "qdk-1", "question:q-1"); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-subject got %v, want ErrUnavailable", err)
	}
	// Self-trigger reasons and blank/control-char inputs rejected.
	for _, bad := range []string{"proposal:p1", "wake:w1", "reflection_result:r1", "reading:rd1", "", "  padded  ", "line\nbreak"} {
		if err := a.RequestWake(ctx, subj, "qdk-bad", bad); err == nil {
			t.Fatalf("expected bad reason %q rejected", bad)
		}
	}

	// Failed emission is NOT recorded as seen; subsequent retry succeeds.
	fe.fail.Store(true)
	if err := a.RequestWake(ctx, subj, "qdk-1", "question:q-1"); err == nil {
		t.Fatal("expected transient emit failure")
	}
	fe.fail.Store(false)
	if err := a.RequestWake(ctx, subj, "qdk-1", "question:q-1"); err != nil {
		t.Fatalf("retry RequestWake failed: %v", err)
	}
	// Duplicate dedupKey coalesces to 0 extra emissions.
	if err := a.RequestWake(ctx, subj, "qdk-1", "question:q-1"); err != nil {
		t.Fatalf("duplicate RequestWake failed: %v", err)
	}
	if a.EmittedCount() != 1 || len(mem.Events()) != 1 {
		t.Fatalf("expected 1 emitted event, got count=%d len=%d", a.EmittedCount(), len(mem.Events()))
	}
	rec := mem.Events()[0]
	if rec.Event.Schema != evcontract.SchemaEventV1 || rec.Event.Namespace != "demo" || rec.Event.Source != wake.DefaultSource || rec.Event.Type != wake.DefaultEventType || rec.Event.Subject != "ada-01" {
		t.Fatalf("unexpected envelope: %+v", rec.Event)
	}
	decoded, err := evcontract.DecodeEvent(rec.CanonicalJSON)
	if err != nil {
		t.Fatalf("DecodeEvent: %v", err)
	}
	reCanon, err := evcontract.CanonicalizeValue(decoded)
	if err != nil || !bytes.Equal(reCanon, rec.CanonicalJSON) {
		t.Fatalf("canonical JSON mismatch: err=%v", err)
	}

	// Mutating returned event copy does not affect emitter.
	rec.Event.Data["tampered"] = true
	if _, ok := mem.Events()[0].Event.Data["tampered"]; ok {
		t.Fatal("MemoryEmitter leaked mutable map")
	}

	// Quota enforced.
	if err := a.RequestWake(ctx, subj, "qdk-2", "question:q-2"); err != nil {
		t.Fatalf("second wake failed: %v", err)
	}
	if err := a.RequestWake(ctx, subj, "qdk-3", "question:q-3"); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("third wake got %v, want ErrBudgetExceeded", err)
	}

	// Close fails closed.
	_ = a.Close()
	if err := a.RequestWake(ctx, subj, "qdk-4", "question:q-4"); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("closed wake got %v, want ErrUnavailable", err)
	}
}
