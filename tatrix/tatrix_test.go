package tatrix

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/tatrix/internal/gate"
)

func TestManifest(t *testing.T) {
	for _, nodes := range [][]Node{nil, {{ID: "a"}, {ID: "a"}}, {{ID: "a", After: []string{"b"}}}, {{ID: "a", After: []string{"b"}}, {ID: "b", After: []string{"a"}}}, {{ID: "a"}, {ID: "b", After: []string{"a", "a"}}}, {{ID: "../outside"}}} {
		if _, err := (Graph{Campaign: "demo", Nodes: nodes}).Order(); err == nil {
			t.Errorf("accepted invalid graph %v", nodes)
		}
	}
}
func TestGateParity(t *testing.T) {
	raw, err := os.ReadFile("internal/gate/gate.fari")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != gate.FariSourceDigest {
		t.Fatal("stale policy: go generate ./tatrix")
	}
	for mask := 0; mask < 16; mask++ {
		a, b, c, d := mask&1 != 0, mask&2 != 0, mask&4 != 0, mask&8 != 0
		want := uint8(0)
		if a && b {
			want = 1
		} else if !a && c && d {
			want = 2
		}
		if gate.Resolve(a, b, c, d) != want {
			t.Fatal(mask)
		}
	}
	for n := uint32(0); n < 8; n++ {
		for m := uint32(0); m < 8; m++ {
			if gate.Ready(n, m, false) != (n == m) || gate.Ready(n, m, true) {
				t.Fatal(n, m)
			}
		}
	}
}
func win(id string) Result {
	return Result{Decision: "advance", Candidate: id + "-on", Reason: "passed", Evidence: "fixture-" + id}
}
func TestForkJoinAndResume(t *testing.T) {
	dir := t.TempDir()
	g := Graph{Campaign: "demo", Nodes: []Node{{ID: "join", After: []string{"left", "right"}}, {ID: "root"}, {ID: "left", After: []string{"root"}}, {ID: "right", After: []string{"root"}, Fallback: "fixed"}, {ID: "unclear"}, {ID: "waiting", After: []string{"unclear", "root"}}, {ID: "end", After: []string{"join"}}}}
	var calls []string
	trial := func(ctx context.Context, req Request) (Result, error) {
		calls = append(calls, req.ID)
		switch req.ID {
		case "right":
			return Result{Decision: "retire", VerifiedFallback: "fixed", Reason: "below gate", Evidence: "test"}, nil
		case "unclear":
			return Result{Decision: "inconclusive", Reason: "missing sample", Evidence: "test"}, nil
		case "join":
			if len(req.Parents) != 2 || req.Parents[0].Selection != "left-on" || req.Parents[1].Selection != "fixed" || req.Parents[1].Receipt == "" {
				t.Fatal(req)
			}
		case "waiting":
			t.Fatal("unsatisfied join ran")
		}
		return win(req.ID), nil
	}
	first, err := Run(t.Context(), dir, g, "v1", trial)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(calls, []string{"root", "unclear", "left", "right", "join", "end"}) {
		t.Fatal(calls)
	}
	for _, e := range first.Entries {
		if e.ID == "waiting" && !slices.Equal(e.Missing, []string{"unclear"}) {
			t.Fatal(e)
		}
	}
	calls = nil
	again, err := Run(t.Context(), dir, g, "v1", trial)
	if err != nil || len(calls) != 0 || !reflect.DeepEqual(first, again) {
		t.Fatalf("resume: %v calls %v", err, calls)
	}
	if _, err := Run(t.Context(), dir, g, "v2", trial); !errors.Is(err, ada.ErrScopeMismatch) {
		t.Fatal("accepted changed evaluator", err)
	}
	if err := save(filepath.Join(dir, first.Entries[0].OperationID+".json"), win("tampered")); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(t.Context(), dir, g, "v1", trial); err == nil {
		t.Fatal("trusted altered receipt")
	}
}
func TestInterruptedDelivery(t *testing.T) {
	for _, saved := range []bool{false, true} {
		t.Run(fmt.Sprint(saved), func(t *testing.T) {
			dir := t.TempDir()
			g := Graph{Campaign: "recovery", Nodes: []Node{{ID: "a"}, {ID: "b", After: []string{"a"}}, {ID: "other"}}}
			interruption := errors.New("interruption")
			count := 0
			trial := func(ctx context.Context, req Request) (Result, error) {
				if req.ID == "a" {
					count++
					if saved {
						if err := save(filepath.Join(dir, req.OperationID+".json"), win(req.ID)); err != nil {
							t.Fatal(err)
						}
					}
					return Result{}, interruption
				}
				return win(req.ID), nil
			}
			if _, err := Run(t.Context(), dir, g, "v1", trial); !errors.Is(err, interruption) {
				t.Fatal(err)
			}
			r, err := Run(t.Context(), dir, g, "v1", trial)
			if err != nil {
				t.Fatal(err)
			}
			if count != 1 || r.Entries[1].Status != "selected" {
				t.Fatal(r, count)
			}
			if saved {
				if r.Entries[2].Status != "selected" {
					t.Fatal(r)
				}
			} else if r.Entries[0].Status != "held" || r.Entries[2].Status != "waiting" {
				t.Fatal(r)
			}
		})
	}
}
func TestRejectInvalidDecision(t *testing.T) {
	for _, r := range []Result{{Decision: "advance"}, {Decision: "retire", Candidate: "bad"}, {Decision: "retire", VerifiedFallback: "wrong"}, {Decision: "oops"}} {
		r.Reason = "test"
		r.Evidence = "trace"
		if _, _, err := classify(Node{ID: "example", Fallback: "safe"}, r); err == nil {
			t.Fatal(r)
		}
	}
}
