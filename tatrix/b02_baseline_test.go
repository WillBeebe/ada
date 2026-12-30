package tatrix_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/ada/tatrix"
)

func TestB02_OfflinePlanDeterminismAndAuthBoundary(t *testing.T) {
	graphPath := filepath.Join("examples", "ada07.json")
	rawBefore, err := os.ReadFile(graphPath)
	if err != nil {
		t.Fatalf("read %s: %v", graphPath, err)
	}
	sumBefore := sha256.Sum256(rawBefore)

	var g tatrix.Graph
	if err := json.Unmarshal(rawBefore, &g); err != nil {
		t.Fatalf("unmarshal %s: %v", graphPath, err)
	}
	r1, err := tatrix.Plan(t.Context(), "", g, "b02-eval-pin")
	if err != nil {
		t.Fatalf("Plan #1: %v", err)
	}
	r2, err := tatrix.Plan(t.Context(), "", g, "b02-eval-pin")
	if err != nil {
		t.Fatalf("Plan #2: %v", err)
	}
	b1, _ := json.Marshal(r1)
	b2, _ := json.Marshal(r2)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("Plan not deterministic:\n%s\nvs\n%s", b1, b2)
	}
	if len(r1.Entries) != 19 {
		t.Fatalf("ada07 plan entries=%d, want 19", len(r1.Entries))
	}
	rawAfter, err := os.ReadFile(graphPath)
	if err != nil || sha256.Sum256(rawAfter) != sumBefore {
		t.Fatalf("input graph modified or unreadable: err=%v", err)
	}

	pol := tatrix.DefaultStandingAuthorization("user:b02")
	n := tatrix.Node{
		ID: "b02_gate", Kind: "experiment", Hypothesis: "h", Baseline: "c", Comparator: "c",
		PrimaryMetric: "quality", ExposureWindow: "100-jobs", StoppingRule: "msprt-0.05",
		ExpectedCostMillicents: 100_000, RollbackPath: "rb", Fallback: "fb", Features: []string{"f"},
	}
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(pol, n, tatrix.OriginUser, tatrix.TargetProduction, 0, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("default policy allowed production target: %v", err)
	}
	noRB := n
	noRB.RollbackPath, noRB.Fallback = "", ""
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(pol, noRB, tatrix.OriginUser, tatrix.TargetOffline, 0, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("missing rollback allowed: %v", err)
	}
}
