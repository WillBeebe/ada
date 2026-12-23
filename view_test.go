package ada

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/memoria/bank"
)

const (
	pinA = "7cd14ecc0c8ea67696f491fdfcd4a08654ec0b91e50cb087bff6e51477417dbf"
	pinB = "798280f7923e1fa61cb5ec0323d2cb353987d81cbd773138079f26da4bc3b023"
)

var limits = mater.Limits{MaxItems: 16, MaxBytes: 8192, PassTimeout: time.Second, Reconcile: time.Minute, Yield: time.Millisecond, StaleRetries: 1}

type runnableAda interface {
	Run(context.Context) error
	Drain(context.Context) error
}

func start(t *testing.T, v runnableAda) {
	t.Helper()
	go func() {
		if err := v.Run(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	synctest.Wait()
	t.Cleanup(func() {
		if err := v.Drain(context.Background()); err != nil {
			t.Error(err)
		}
	})
}

func TestP01SupersededForecast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := os.DirFS("testdata")
		scope := mater.Scope{Tenant: "test", Application: "memoria-room", Subject: "test:1:2", Kind: mater.Projection}
		resume := make(chan struct{})
		passes := 0
		load := func(_ context.Context, pin string, _ mater.Limits) (Forecast, int, error) {
			r, err := bank.Open(root, "test", pin)
			if err != nil {
				return Forecast{Pin: pin, Room: "test", X: 1, Y: 2, Reason: "unavailable"}, SnapshotBound, nil
			}
			f, err := r.Query(1, 2)
			if err != nil {
				return Forecast{}, 0, err
			}
			out := Forecast{Pin: pin, Room: "test", X: 1, Y: 2, Writers: f.Writers, Evidence: f.Evidence, Counts: f.Counts, Probabilities: f.Probabilities}
			switch {
			case f.Evidence == 0:
				out.Reason = "unseen"
			case f.Prediction == nil:
				out.Reason = "tie"
			default:
				out.Prediction, out.Reason = Choice(*f.Prediction), "leader"
			}
			return out, SnapshotBound, nil
		}
		v, err := newView(scope, limits, load, func(f Forecast) (Forecast, error) {
			passes++
			if passes == 1 {
				if f.Pin != pinA || f.Counts != [3]int{0, 0, 12} || f.Prediction != "C" || f.Reason != "leader" {
					t.Errorf("unexpected A: %+v", f)
				}
				<-resume // after computation, before guarded publication
			}
			return f, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		v.Approve(pinA)
		start(t, v)
		v.Approve(pinB)
		for range 99 { // Approve already signaled once.
			go v.Signal()
		}
		synctest.Wait()
		if passes != 1 {
			t.Fatal("read overlapped")
		}
		close(resume)
		synctest.Wait()
		if _, ok := v.Current(); ok || len(v.Published()) != 0 {
			t.Fatal("stale A published")
		}
		time.Sleep(2 * limits.Yield)
		synctest.Wait()
		got, ok := v.Current()
		if !ok || got.Pin != pinB || got.Counts != [3]int{0, 12, 12} || got.Prediction != "" || got.Reason != "tie" || passes != 2 {
			t.Fatalf("got %+v ready=%v passes=%d", got, ok, passes)
		}
		b, err := json.Marshal(got)
		if err != nil || !strings.Contains(string(b), `"prediction":null`) {
			t.Fatalf("missing null: %s", b)
		}
	})
}

func TestP02DamagedPinClearsAnswer(t *testing.T) {
	raw, err := os.ReadFile("testdata/test/" + pinA + ".json")
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		root := fstest.MapFS{"test/" + pinA + ".json": {Data: raw}, "test/" + pinB + ".json": {Data: raw}, "test/current": {Data: []byte(pinA)}}
		v, err := NewRoom(root, "test", "test", 1, 2, limits)
		if err != nil {
			t.Fatal(err)
		}
		v.Approve(pinA)
		start(t, v)
		if f, ok := v.Current(); !ok || f.Prediction != "C" {
			t.Fatalf("wrong A: %+v", f)
		}
		v.Approve(pinB)
		synctest.Wait()
		if f, ok := v.Current(); !ok || f.Pin != pinB || f.Reason != "unavailable" || f.Prediction != "" || f.Counts != ([3]int{}) {
			t.Fatalf("bad fallback: %+v", f)
		}
	})
}

func sample() Evidence {
	return Evidence{Audience: Audience{"test", "observer", "local", "releases", "inspect", "duty"}, Pin: "bound", Complete: true,
		History: []Claim{{Ref: "draft", Author: "writer", Build: 17}, {Ref: "update", Author: "writer", Build: 18, Supersedes: "draft"}},
		Live:    Ledger{Checkpoint: "head", OpenDuty: "duty", Acceptance: Receipt{"ack", "update"}}}
}

func source(e Evidence) Source {
	return func(context.Context, Audience, string, int) (Evidence, error) { return e, nil }
}

func TestFirstWakeAndRevocation(t *testing.T) {
	for _, tc := range []struct {
		receipt Receipt
		want    string
	}{
		{Receipt{"ack", "update"}, "confirmed"}, {Receipt{}, "unknown"}, {Receipt{"old", "draft"}, "unknown"},
	} {
		synctest.Test(t, func(t *testing.T) {
			e := sample()
			e.Live.Acceptance = tc.receipt
			v, err := NewReading(e.Audience, source(e), limits)
			if err != nil {
				t.Fatal(err)
			}
			v.Approve(e.Pin)
			start(t, v)
			r, ok := v.Current()
			if !ok || r.Acceptance != tc.want || r.Review != "unknown" || r.OpenDuty != "duty" || r.Build != 18 || r.Supersedes != "draft" {
				t.Fatalf("wrong reading: %+v", r)
			}
			v.Approve("")
			if r, ok := v.Current(); ok || r != (Reading{}) {
				t.Fatal("retained revoked reading")
			}
		})
	}
}

func TestEvidenceBoundary(t *testing.T) {
	for name, damage := range map[string]func(*Evidence){
		"other subject":      func(e *Evidence) { e.Audience.Subject = "other" },
		"other principal":    func(e *Evidence) { e.Audience.Principal = "other" },
		"other conversation": func(e *Evidence) { e.Audience.Conversation = "other" },
		"other purpose":      func(e *Evidence) { e.Audience.Purpose = "other" },
		"other task":         func(e *Evidence) { e.Audience.Task = "other" },
		"old pin":            func(e *Evidence) { e.Pin = "old" },
		"missing source":     func(e *Evidence) { e.Complete = false },
		"fork": func(e *Evidence) {
			e.History = append(e.History, Claim{Ref: "fork", Author: "writer", Build: 19, Supersedes: "draft"})
		},
		"gap":           func(e *Evidence) { e.History = e.History[1:] },
		"duplicate":     func(e *Evidence) { e.History[1].Ref = "draft" },
		"wrong receipt": func(e *Evidence) { e.Live.Review = e.Live.Acceptance },
	} {
		t.Run(name, func(t *testing.T) {
			e := sample()
			a, pin := e.Audience, e.Pin
			damage(&e)
			v, err := NewReading(a, source(e), limits)
			if err != nil {
				t.Fatal(err)
			}
			v.Approve(pin)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := v.Run(ctx); err == nil || ctx.Err() != nil {
				t.Fatalf("did not refuse: %v", err)
			}
			if _, ok := v.Current(); ok {
				t.Fatal("published disputed view")
			}
		})
	}
}
