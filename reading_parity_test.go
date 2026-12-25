package ada

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/mater/memory"
)

type overrideWakeEngine struct {
	memory.Engine
	override func(memory.Audience, string, memory.FirstWakeOptions) (memory.FirstWakeReading, error)
}

func (e *overrideWakeEngine) FirstWake(aud memory.Audience, pin string, opts memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
	if e.override != nil {
		return e.override(aud, pin, opts)
	}
	return e.Engine.FirstWake(aud, pin, opts)
}

func parityAudience() Audience {
	return Audience{
		Tenant:       "demo",
		Subject:      "ada",
		Principal:    "operator",
		Conversation: "releases",
		Purpose:      "inspect",
		Task:         "duty-1",
	}
}

func seedMemoryFromRecords(t *testing.T, aud Audience, ledger memory.Ledger, records ...memory.SourceRecord) (*memory.Store, string) {
	t.Helper()
	st, err := memory.NewStore(aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	pin := buildAndActivateDemoGen(t, st, aud, "parity-manifest", time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC), records...)
	if err := st.UpdateLedger(ledger); err != nil {
		t.Fatalf("UpdateLedger: %v", err)
	}
	return st, pin
}

func buildAndActivateDemoGen(t *testing.T, st *memory.Store, aud Audience, manifestID string, now time.Time, records ...memory.SourceRecord) string {
	t.Helper()
	entry := memory.SourceEntry{
		SourceID:  "release-src",
		Placement: "seat-a",
		Lineage:   "lin-release",
		Role:      memory.RolePrimary,
		Writer:    "editor",
		Required:  true,
	}
	recs := make([]memory.SourceRecord, len(records))
	copy(recs, records)
	for i := range recs {
		recs[i].SourceID = entry.SourceID
		recs[i].Placement = entry.Placement
		recs[i].Lineage = entry.Lineage
		recs[i].Role = entry.Role
		recs[i].Tenant = aud.Tenant
		recs[i].Subject = aud.Subject
		recs[i].Principal = aud.Principal
		recs[i].Conversation = aud.Conversation
		recs[i].Purpose = aud.Purpose
		recs[i].Task = aud.Task
		if recs[i].Status == "" {
			recs[i].Status = memory.RecordClosed
		}
		if recs[i].Attribution == "" {
			recs[i].Attribution = memory.AttributionSelf
		}
		if recs[i].Seq == 0 {
			recs[i].Seq = uint64(i + 1)
		}
		if recs[i].Version == 0 {
			recs[i].Version = 1
		}
		if recs[i].EventTime.IsZero() {
			recs[i].EventTime = now.Add(time.Duration(i) * time.Minute)
		}
		if recs[i].RecordedTime.IsZero() {
			recs[i].RecordedTime = recs[i].EventTime
		}
		if recs[i].Body == "" {
			recs[i].Body = "claim-" + recs[i].ClaimRef
		}
	}
	manifest := memory.SourceManifest{
		ManifestID:     manifestID,
		Tenant:         aud.Tenant,
		Subject:        aud.Subject,
		PolicyRevision: "policy-v1",
		CreatedAt:      now,
		Sources:        []memory.SourceEntry{entry},
	}
	gen, err := st.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): memory.NewStaticSource(recs...),
	}, memory.BuildOptions{AutoActivate: true, Now: now})
	if err != nil {
		t.Fatalf("BuildGeneration(%s): %v", manifestID, err)
	}
	return gen.Pin
}

func assertRefused(t *testing.T, v *View[Reading], pin string, wantErrSubstr string) {
	t.Helper()
	v.Approve(pin)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := v.Run(ctx)
	if err == nil || ctx.Err() != nil {
		t.Fatalf("expected refusal before context expiry, got err=%v ctxErr=%v", err, ctx.Err())
	}
	if wantErrSubstr != "" && !strings.Contains(err.Error(), wantErrSubstr) {
		t.Fatalf("expected error containing %q, got %v", wantErrSubstr, err)
	}
	if _, ok := v.Current(); ok {
		t.Fatal("published reading after refusal")
	}
}

func TestReadingGoldenParity(t *testing.T) {
	aud := parityAudience()
	cases := []struct {
		name    string
		claims  []Claim
		live    Ledger
		memLive memory.Ledger
		wantAcc string
		wantRev string
	}{
		{
			name:    "single_claim_unknown_receipts",
			claims:  []Claim{{Ref: "draft", Author: "alice", Build: 17}},
			live:    Ledger{Checkpoint: "cp-1", OpenDuty: "duty-1"},
			memLive: memory.Ledger{Checkpoint: "cp-1", OpenDuty: "duty-1"},
			wantAcc: "unknown",
			wantRev: "unknown",
		},
		{
			name: "correction_chain_acceptance_only",
			claims: []Claim{
				{Ref: "draft", Author: "alice", Build: 17},
				{Ref: "update", Author: "bob", Build: 18, Supersedes: "draft"},
			},
			live: Ledger{Checkpoint: "cp-2", OpenDuty: "duty-1", Acceptance: Receipt{Ref: "acc-1", For: "update"}},
			memLive: memory.Ledger{
				Checkpoint: "cp-2",
				OpenDuty:   "duty-1",
				Acceptance: memory.Receipt{Ref: "acc-1", For: "update", Task: aud.Task, Purpose: aud.Purpose},
			},
			wantAcc: "confirmed",
			wantRev: "unknown",
		},
		{
			name: "correction_chain_review_only",
			claims: []Claim{
				{Ref: "draft", Author: "alice", Build: 17},
				{Ref: "update", Author: "bob", Build: 18, Supersedes: "draft"},
			},
			live: Ledger{Checkpoint: "cp-3", Review: Receipt{Ref: "rev-1", For: "update"}},
			memLive: memory.Ledger{
				Checkpoint: "cp-3",
				Review:     memory.Receipt{Ref: "rev-1", For: "update", Task: aud.Task, Purpose: aud.Purpose},
			},
			wantAcc: "unknown",
			wantRev: "verified",
		},
		{
			name: "correction_chain_both_receipts",
			claims: []Claim{
				{Ref: "draft", Author: "alice", Build: 17},
				{Ref: "update", Author: "bob", Build: 18, Supersedes: "draft"},
			},
			live: Ledger{
				Checkpoint: "cp-4",
				OpenDuty:   "duty-1",
				Acceptance: Receipt{Ref: "acc-2", For: "update"},
				Review:     Receipt{Ref: "rev-2", For: "update"},
			},
			memLive: memory.Ledger{
				Checkpoint: "cp-4",
				OpenDuty:   "duty-1",
				Acceptance: memory.Receipt{Ref: "acc-2", For: "update", Task: aud.Task, Purpose: aud.Purpose},
				Review:     memory.Receipt{Ref: "rev-2", For: "update", Task: aud.Task, Purpose: aud.Purpose},
			},
			wantAcc: "confirmed",
			wantRev: "verified",
		},
		{
			name: "receipt_for_superseded_claim_ignored",
			claims: []Claim{
				{Ref: "draft", Author: "alice", Build: 17},
				{Ref: "update", Author: "bob", Build: 18, Supersedes: "draft"},
			},
			live: Ledger{
				Checkpoint: "cp-5",
				Acceptance: Receipt{Ref: "old-acc", For: "draft"},
				Review:     Receipt{Ref: "old-rev", For: "draft"},
			},
			memLive: memory.Ledger{
				Checkpoint: "cp-5",
				Acceptance: memory.Receipt{Ref: "old-acc", For: "draft", Task: aud.Task, Purpose: aud.Purpose},
				Review:     memory.Receipt{Ref: "old-rev", For: "draft", Task: aud.Task, Purpose: aud.Purpose},
			},
			wantAcc: "unknown",
			wantRev: "unknown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				recs := make([]memory.SourceRecord, len(tc.claims))
				for i, c := range tc.claims {
					recs[i] = memory.SourceRecord{
						RecordKey:  "rk-" + c.Ref,
						LogicalID:  "log-" + c.Ref,
						ClaimRef:   c.Ref,
						Author:     c.Author,
						Supersedes: c.Supersedes,
						Build:      c.Build,
					}
				}
				st, pin := seedMemoryFromRecords(t, aud, tc.memLive, recs...)
				ev := Evidence{
					Audience: aud,
					Pin:      pin,
					Complete: true,
					History:  tc.claims,
					Live:     tc.live,
				}
				vLegacy, err := NewReading(aud, source(ev), limits)
				if err != nil {
					t.Fatalf("NewReading: %v", err)
				}
				vLegacy.Approve(pin)
				start(t, vLegacy)
				gotLegacy, ok := vLegacy.Current()
				if !ok {
					t.Fatal("legacy reading not published")
				}

				vMem, err := NewReadingFromMemory(st, aud, limits)
				if err != nil {
					t.Fatalf("NewReadingFromMemory: %v", err)
				}
				vMem.Approve(pin)
				start(t, vMem)
				gotMem, ok := vMem.Current()
				if !ok {
					t.Fatal("memory reading not published")
				}

				if gotLegacy != gotMem {
					t.Fatalf("reading parity mismatch:\nlegacy=%+v\nmemory=%+v", gotLegacy, gotMem)
				}
				if gotLegacy.Acceptance != tc.wantAcc || gotLegacy.Review != tc.wantRev {
					t.Fatalf("unexpected statuses: got (%s,%s), want (%s,%s)", gotLegacy.Acceptance, gotLegacy.Review, tc.wantAcc, tc.wantRev)
				}
				b1, err1 := json.Marshal(gotLegacy)
				b2, err2 := json.Marshal(gotMem)
				if err1 != nil || err2 != nil || !bytes.Equal(b1, b2) {
					t.Fatalf("JSON wire parity mismatch: err=(%v,%v)\nlegacy=%s\nmemory=%s", err1, err2, b1, b2)
				}
			})
		})
	}
}

func TestReadingConstructorBadAudience(t *testing.T) {
	st, err := memory.NewStore("demo", "ada")
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if _, err := NewReading(parityAudience(), nil, limits); err == nil {
		t.Fatal("NewReading accepted nil source")
	}
	if _, err := NewReadingFromMemory(nil, parityAudience(), limits); err == nil {
		t.Fatal("NewReadingFromMemory accepted nil engine")
	}

	fields := map[string]func(*Audience){
		"empty_tenant":       func(a *Audience) { a.Tenant = "" },
		"empty_subject":      func(a *Audience) { a.Subject = "" },
		"empty_principal":    func(a *Audience) { a.Principal = "" },
		"empty_conversation": func(a *Audience) { a.Conversation = "" },
		"empty_purpose":      func(a *Audience) { a.Purpose = "" },
		"empty_task":         func(a *Audience) { a.Task = "" },
	}
	for name, mutate := range fields {
		t.Run(name, func(t *testing.T) {
			a := parityAudience()
			mutate(&a)
			if _, err := NewReading(a, source(Evidence{}), limits); err == nil {
				t.Fatalf("NewReading accepted %s", name)
			}
			if _, err := NewReadingFromMemory(st, a, limits); err == nil {
				t.Fatalf("NewReadingFromMemory accepted %s", name)
			}
		})
	}
}

func TestReadingCorrectionsAndHistoryEdges(t *testing.T) {
	aud := parityAudience()

	t.Run("empty_history", func(t *testing.T) {
		ev := Evidence{Audience: aud, Pin: "pin-empty", Complete: true, Live: Ledger{Checkpoint: "cp-1"}}
		vLegacy, err := NewReading(aud, source(ev), limits)
		if err != nil {
			t.Fatalf("NewReading: %v", err)
		}
		assertRefused(t, vLegacy, ev.Pin, "")

		// Direct FirstWake succeeds on 0 matching claims, but NewReadingFromMemory must refuse.
		st, pin := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-1"}, memory.SourceRecord{
			RecordKey: "rk-note", LogicalID: "log-note", Body: "non-claim excerpt",
		})
		if _, err := st.FirstWake(aud.ToMemoryAudience(), pin, memory.FirstWakeOptions{MaxBytes: limits.MaxBytes, MaxItems: limits.MaxItems}); err != nil {
			t.Fatalf("direct FirstWake expected success on 0 claims: %v", err)
		}
		vMem, err := NewReadingFromMemory(st, aud, limits)
		if err != nil {
			t.Fatalf("NewReadingFromMemory: %v", err)
		}
		assertRefused(t, vMem, pin, "")
	})

	badChains := []struct {
		name   string
		claims []Claim
	}{
		{
			name: "cycle_two_node",
			claims: []Claim{
				{Ref: "a", Author: "alice", Build: 17, Supersedes: "b"},
				{Ref: "b", Author: "bob", Build: 18, Supersedes: "a"},
			},
		},
		{
			name: "duplicate_ref",
			claims: []Claim{
				{Ref: "a", Author: "alice", Build: 17},
				{Ref: "b", Author: "bob", Build: 18, Supersedes: "a"},
				{Ref: "a", Author: "carol", Build: 19, Supersedes: "b"},
			},
		},
		{
			name: "fork",
			claims: []Claim{
				{Ref: "a", Author: "alice", Build: 17},
				{Ref: "b", Author: "bob", Build: 18, Supersedes: "a"},
				{Ref: "c", Author: "carol", Build: 19, Supersedes: "a"},
			},
		},
		{
			name:   "missing_author",
			claims: []Claim{{Ref: "a", Author: "", Build: 17}},
		},
		{
			name:   "build_below_one",
			claims: []Claim{{Ref: "a", Author: "alice", Build: 0}},
		},
	}

	for _, tc := range badChains {
		t.Run(tc.name, func(t *testing.T) {
			ev := Evidence{Audience: aud, Pin: "pin-bad", Complete: true, History: tc.claims, Live: Ledger{Checkpoint: "cp-bad"}}
			vLegacy, err := NewReading(aud, source(ev), limits)
			if err != nil {
				t.Fatalf("NewReading: %v", err)
			}
			assertRefused(t, vLegacy, ev.Pin, "")

			recs := make([]memory.SourceRecord, len(tc.claims))
			for i, c := range tc.claims {
				recs[i] = memory.SourceRecord{
					RecordKey: "rk-" + c.Ref + "-" + string(rune('0'+i)), LogicalID: "log-" + c.Ref + "-" + string(rune('0'+i)),
					ClaimRef: c.Ref, Author: c.Author, Supersedes: c.Supersedes, Build: c.Build,
				}
			}
			st, pin := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-bad"}, recs...)
			vMem, err := NewReadingFromMemory(st, aud, limits)
			if err != nil {
				t.Fatalf("NewReadingFromMemory: %v", err)
			}
			assertRefused(t, vMem, pin, "")
		})
	}

	t.Run("self_cycle_rejected_across_legacy_and_memory_paths", func(t *testing.T) {
		ev := Evidence{
			Audience: aud, Pin: "pin-self", Complete: true,
			History: []Claim{{Ref: "a", Author: "alice", Build: 17, Supersedes: "a"}},
			Live:    Ledger{Checkpoint: "cp-self"},
		}
		vLegacy, err := NewReading(aud, source(ev), limits)
		if err != nil {
			t.Fatalf("NewReading: %v", err)
		}
		assertRefused(t, vLegacy, ev.Pin, "cyclic")

		st, pin := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-self"},
			memory.SourceRecord{RecordKey: "rk-1", LogicalID: "log-1", ClaimRef: "a", Author: "alice", Build: 17},
		)
		baseFW, err := st.FirstWake(aud.ToMemoryAudience(), pin, memory.FirstWakeOptions{MaxBytes: limits.MaxBytes, MaxItems: limits.MaxItems})
		if err != nil {
			t.Fatalf("FirstWake: %v", err)
		}
		eng := &overrideWakeEngine{
			Engine: st,
			override: func(_ memory.Audience, _ string, _ memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
				cp := baseFW
				cp.Supersedes = cp.Claim
				return cp, nil
			},
		}
		vMem, err := NewReadingFromMemory(eng, aud, limits)
		if err != nil {
			t.Fatalf("NewReadingFromMemory: %v", err)
		}
		assertRefused(t, vMem, pin, "cyclic")
	})

	t.Run("permitted_order_differences", func(t *testing.T) {
		// Decreasing build: NewReading trusts slice order; Memory sorts by Build and rejects gap/fork.
		synctest.Test(t, func(t *testing.T) {
			decClaims := []Claim{
				{Ref: "a", Author: "alice", Build: 18},
				{Ref: "b", Author: "bob", Build: 17, Supersedes: "a"},
			}
			vLegDec, _ := NewReading(aud, source(Evidence{Audience: aud, Pin: "pin-dec", Complete: true, History: decClaims, Live: Ledger{Checkpoint: "cp-dec"}}), limits)
			vLegDec.Approve("pin-dec")
			start(t, vLegDec)
			if r, ok := vLegDec.Current(); !ok || r.Build != 17 || r.Claim != "b" {
				t.Fatalf("legacy decreasing build unexpected: r=%+v ok=%v", r, ok)
			}
		})
		stDec, pinDec := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-dec"},
			memory.SourceRecord{RecordKey: "rk-a", LogicalID: "log-a", ClaimRef: "a", Author: "alice", Build: 18},
			memory.SourceRecord{RecordKey: "rk-b", LogicalID: "log-b", ClaimRef: "b", Author: "bob", Supersedes: "a", Build: 17},
		)
		vMemDec, _ := NewReadingFromMemory(stDec, aud, limits)
		assertRefused(t, vMemDec, pinDec, "")

		// Reversed ascending chain: NewReading rejects slice order; Memory sorts and succeeds.
		revClaims := []Claim{
			{Ref: "b", Author: "bob", Build: 18, Supersedes: "a"},
			{Ref: "a", Author: "alice", Build: 17},
		}
		vLegRev, _ := NewReading(aud, source(Evidence{Audience: aud, Pin: "pin-rev", Complete: true, History: revClaims, Live: Ledger{Checkpoint: "cp-rev"}}), limits)
		assertRefused(t, vLegRev, "pin-rev", "")

		synctest.Test(t, func(t *testing.T) {
			stRev, pinRev := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-rev"},
				memory.SourceRecord{RecordKey: "rk-b", LogicalID: "log-b", ClaimRef: "b", Author: "bob", Supersedes: "a", Build: 18},
				memory.SourceRecord{RecordKey: "rk-a", LogicalID: "log-a", ClaimRef: "a", Author: "alice", Build: 17},
			)
			vMemRev, _ := NewReadingFromMemory(stRev, aud, limits)
			vMemRev.Approve(pinRev)
			start(t, vMemRev)
			if r, ok := vMemRev.Current(); !ok || r.Build != 18 || r.Claim != "b" {
				t.Fatalf("memory reversed ascending unexpected: r=%+v ok=%v", r, ok)
			}
		})
	})
}

func TestReadingBoundaryStalePinsAndRevocation(t *testing.T) {
	aud := parityAudience()
	st, pinA := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-a"},
		memory.SourceRecord{RecordKey: "rk-1", LogicalID: "log-1", ClaimRef: "c1", Author: "alice", Build: 17},
	)
	baseFW, err := st.FirstWake(aud.ToMemoryAudience(), pinA, memory.FirstWakeOptions{MaxBytes: limits.MaxBytes, MaxItems: limits.MaxItems})
	if err != nil {
		t.Fatalf("FirstWake: %v", err)
	}

	corruptCases := map[string]struct {
		damEv func(*Evidence)
		damFW func(*memory.FirstWakeReading)
	}{
		"mismatched_tenant": {
			damEv: func(e *Evidence) { e.Audience.Tenant = "other" },
			damFW: func(f *memory.FirstWakeReading) { f.Audience.Tenant = "other" },
		},
		"mismatched_subject": {
			damEv: func(e *Evidence) { e.Audience.Subject = "other" },
			damFW: func(f *memory.FirstWakeReading) { f.Audience.Subject = "other" },
		},
		"mismatched_principal": {
			damEv: func(e *Evidence) { e.Audience.Principal = "other" },
			damFW: func(f *memory.FirstWakeReading) { f.Audience.Principal = "other" },
		},
		"mismatched_conversation": {
			damEv: func(e *Evidence) { e.Audience.Conversation = "other" },
			damFW: func(f *memory.FirstWakeReading) { f.Audience.Conversation = "other" },
		},
		"mismatched_purpose": {
			damEv: func(e *Evidence) { e.Audience.Purpose = "other" },
			damFW: func(f *memory.FirstWakeReading) { f.Audience.Purpose = "other" },
		},
		"mismatched_task": {
			damEv: func(e *Evidence) { e.Audience.Task = "other" },
			damFW: func(f *memory.FirstWakeReading) { f.Audience.Task = "other" },
		},
		"stale_pin": {
			damEv: func(e *Evidence) { e.Pin = "stale-pin" },
			damFW: func(f *memory.FirstWakeReading) { f.Pin = "stale-pin" },
		},
		"empty_checkpoint": {
			damEv: func(e *Evidence) { e.Live.Checkpoint = "" },
			damFW: func(f *memory.FirstWakeReading) { f.Checkpoint = "" },
		},
	}

	for name, tc := range corruptCases {
		t.Run(name, func(t *testing.T) {
			ev := Evidence{
				Audience: aud,
				Pin:      pinA,
				Complete: true,
				History:  []Claim{{Ref: "c1", Author: "alice", Build: 17}},
				Live:     Ledger{Checkpoint: "cp-a"},
			}
			tc.damEv(&ev)
			vLeg, _ := NewReading(aud, source(ev), limits)
			assertRefused(t, vLeg, pinA, "")

			eng := &overrideWakeEngine{
				Engine: st,
				override: func(_ memory.Audience, _ string, _ memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
					cp := baseFW
					tc.damFW(&cp)
					return cp, nil
				},
			}
			vMem, _ := NewReadingFromMemory(eng, aud, limits)
			assertRefused(t, vMem, pinA, "")
		})
	}

	t.Run("pin_transition_and_revocation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
			stRev, err := memory.NewStore(aud.Tenant, aud.Subject)
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			_ = stRev.UpdateLedger(memory.Ledger{Checkpoint: "cp-rev"})
			rec1 := memory.SourceRecord{
				RecordKey: "rk-1", LogicalID: "log-1", ClaimRef: "c1", Author: "alice", Build: 17,
			}
			rec2 := memory.SourceRecord{
				RecordKey: "rk-2", LogicalID: "log-2", ClaimRef: "c2", Supersedes: "c1", Author: "bob", Build: 18,
			}
			pin1 := buildAndActivateDemoGen(t, stRev, aud, "m1", now, rec1)
			vMem, err := NewReadingFromMemory(stRev, aud, limits)
			if err != nil {
				t.Fatalf("NewReadingFromMemory: %v", err)
			}
			vMem.Approve(pin1)
			start(t, vMem)
			if r, ok := vMem.Current(); !ok || r.Pin != pin1 || r.Build != 17 {
				t.Fatalf("unexpected pin1 reading: %+v ok=%v", r, ok)
			}

			pin2 := buildAndActivateDemoGen(t, stRev, aud, "m2", now.Add(time.Minute), rec1, rec2)
			vMem.Approve(pin2)
			synctest.Wait()
			if r, ok := vMem.Current(); !ok || r.Pin != pin2 || r.Build != 18 {
				t.Fatalf("unexpected pin2 reading: %+v ok=%v", r, ok)
			}
			vMem.Approve("")
			if r, ok := vMem.Current(); ok || r != (Reading{}) {
				t.Fatalf("expected cleared reading after Approve(\"\"), got %+v ok=%v", r, ok)
			}
		})
	})
}

func TestReadingDeliveryIsNotReviewAndReceiptInvariants(t *testing.T) {
	aud := parityAudience()
	st, pin := seedMemoryFromRecords(t, aud, memory.Ledger{Checkpoint: "cp-rec"},
		memory.SourceRecord{RecordKey: "rk-1", LogicalID: "log-1", ClaimRef: "c1", Author: "alice", Build: 17},
		memory.SourceRecord{RecordKey: "rk-2", LogicalID: "log-2", ClaimRef: "c2", Author: "bob", Supersedes: "c1", Build: 18},
	)
	baseFW, err := st.FirstWake(aud.ToMemoryAudience(), pin, memory.FirstWakeOptions{MaxBytes: limits.MaxBytes, MaxItems: limits.MaxItems})
	if err != nil {
		t.Fatalf("FirstWake: %v", err)
	}

	t.Run("shared_delivery_review_ref_rejected", func(t *testing.T) {
		for _, claimFor := range []string{"c2", "c1"} {
			ev := Evidence{
				Audience: aud,
				Pin:      pin,
				Complete: true,
				History:  []Claim{{Ref: "c1", Author: "alice", Build: 17}, {Ref: "c2", Author: "bob", Build: 18, Supersedes: "c1"}},
				Live: Ledger{
					Checkpoint: "cp-rec",
					Acceptance: Receipt{Ref: "same-ref", For: claimFor},
					Review:     Receipt{Ref: "same-ref", For: claimFor},
				},
			}
			vLeg, _ := NewReading(aud, source(ev), limits)
			assertRefused(t, vLeg, pin, "delivery is not a review")
		}

		eng := &overrideWakeEngine{
			Engine: st,
			override: func(_ memory.Audience, _ string, _ memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
				cp := baseFW
				cp.Acceptance, cp.AcceptanceRef = "confirmed", "same-ref"
				cp.Review, cp.ReviewRef = "verified", "same-ref"
				return cp, nil
			},
		}
		vMem, _ := NewReadingFromMemory(eng, aud, limits)
		assertRefused(t, vMem, pin, "delivery is not a review")
	})

	t.Run("malformed_memory_receipt_statuses_rejected", func(t *testing.T) {
		malformed := map[string]func(*memory.FirstWakeReading){
			"rejected_acceptance":      func(f *memory.FirstWakeReading) { f.Acceptance, f.AcceptanceRef = "rejected", "acc-1" },
			"rejected_review":          func(f *memory.FirstWakeReading) { f.Review, f.ReviewRef = "rejected", "rev-1" },
			"confirmed_missing_ref":    func(f *memory.FirstWakeReading) { f.Acceptance, f.AcceptanceRef = "confirmed", "" },
			"verified_missing_ref":     func(f *memory.FirstWakeReading) { f.Review, f.ReviewRef = "verified", "" },
			"unknown_with_acc_ref":     func(f *memory.FirstWakeReading) { f.Acceptance, f.AcceptanceRef = "unknown", "acc-1" },
			"unknown_with_review_ref":  func(f *memory.FirstWakeReading) { f.Review, f.ReviewRef = "unknown", "rev-1" },
			"empty_status":             func(f *memory.FirstWakeReading) { f.Acceptance = "" },
			"self_superseding_reading": func(f *memory.FirstWakeReading) { f.Supersedes = f.Claim },
		}
		for name, mutate := range malformed {
			t.Run(name, func(t *testing.T) {
				eng := &overrideWakeEngine{
					Engine: st,
					override: func(_ memory.Audience, _ string, _ memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
						cp := baseFW
						mutate(&cp)
						return cp, nil
					},
				}
				vMem, _ := NewReadingFromMemory(eng, aud, limits)
				assertRefused(t, vMem, pin, "")
			})
		}
	})

	t.Run("direct_validated_reading_invariants", func(t *testing.T) {
		valid := Reading{
			Pin: pin, Checkpoint: "cp-1", Build: 18, Claim: "c2", Author: "bob", Supersedes: "c1",
			Acceptance: "confirmed", AcceptanceRef: "acc-1", Review: "verified", ReviewRef: "rev-1",
		}
		if got, err := newValidatedReading(valid); err != nil || got != valid {
			t.Fatalf("expected valid reading, got %+v err=%v", got, err)
		}
		for name, mutate := range map[string]func(*Reading){
			"empty_pin":        func(r *Reading) { r.Pin = "" },
			"empty_checkpoint": func(r *Reading) { r.Checkpoint = "" },
		} {
			cp := valid
			mutate(&cp)
			if _, err := newValidatedReading(cp); err == nil {
				t.Fatalf("newValidatedReading accepted %s", name)
			}
		}
	})
}
