package tatrix

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	core "github.com/WillBeebe/ada/tatrix"
)

// Synthetic schema fixture; never loaded as real assignment evidence.
const pilotJSON = `{
 "open_gaps":0,"current_epoch":{"epoch":2},
 "fari_schedule_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
 "experiment":{"layer":"verification","layer_mode":"exclusive","bucket_end":100,"experiment_id":"exp-dual-google-verify-std","flag_key":"dual_google_verify_std","primary_metric":"wtu_consumed_est","state":"running","runtime_epoch":2,"treatment_pct":50,"updated_at_ns":30,"last_transition_at_ns":20,"config":{"min_trials_per_arm":20,"msprt_alpha":0.05}},
 "evaluation":{"experiment_id":"exp-dual-google-verify-std","flag_key":"dual_google_verify_std","primary_metric":"wtu_consumed_est","action":"ramp_up","experiment_epoch":2,"current_epoch":2,"from_pct":50,"to_pct":75,"from_state":"running","observed_updated_at_ns":30,"evaluated_at_ns":40,"epoch_drift_warning":false,
 "stats":{"experiment_id":"exp-dual-google-verify-std","multi_epoch":false,"total_trials":100,"control":{"n":50,"wtu_valid_n":50,"mean_wtu_consumed":10},"treatment":{"n":50,"wtu_valid_n":50,"mean_wtu_consumed":8}},
 "srm":{"checked":true,"detected":false,"stage_at_ns":20,"treatment_pct":50,"source":"assignments","control_n":50,"treatment_n":50},
 "completion":{"unlinked_trials":0,"control":{"assigned":50,"completed":50,"late":0},"treatment":{"assigned":50,"completed":50,"late":0}},"p_values":{"wtu_consumed_est":0.02}}
}`

func testTrial(t *testing.T, raw string) (string, core.Trial) {
	t.Helper()
	pin, trial, err := NewVerificationTrial([]byte(raw), fmt.Sprintf("%x", sha256.Sum256([]byte(raw))))
	if err != nil {
		t.Fatal(err)
	}
	return pin, trial
}
func TestVerificationTrial(t *testing.T) {
	for _, tc := range []struct{ from, to, want string }{
		{"", "", "advance"},
		{"exclusive", "orthogonal", "blocked"},
		{`"bucket_end":100`, `"bucket_end":50`, "blocked"}, {`"detected":false`, `"detected":true`, "blocked"}, {`"open_gaps":0`, `"open_gaps":1`, "blocked"}, {`"stage_at_ns":20`, `"stage_at_ns":1`, "blocked"}, {`"multi_epoch":false`, `"multi_epoch":true`, "blocked"}, {`"observed_updated_at_ns":30`, `"observed_updated_at_ns":21`, "blocked"}, {`"late":0`, `"late":1`, "blocked"}, {`"wtu_valid_n":50`, `"wtu_valid_n":49`, "blocked"}, {`"n":50`, `"n":51`, "blocked"}, {`"source":"assignments"`, `"source":"trials"`, "blocked"}, {`"epoch":2`, `"epoch":3`, "blocked"}, {`"completed":50`, `"completed":40`, "blocked"},
		{`"ramp_up"`, `"kill"`, "retire"}, {`"ramp_up"`, `"hold"`, "inconclusive"}, {`"ramp_up"`, `"roll_back"`, "inconclusive"}, {`"ramp_up"`, `"ramp_up","guardrail_breaches":["accept"]`, "retire"}, {`"min_trials_per_arm":20`, `"min_trials_per_arm":51`, "inconclusive"}, {"0.02", "0.026", "inconclusive"}, {"0.02", "null", "inconclusive"}, {`"mean_wtu_consumed":8`, `"mean_wtu_consumed":11`, "inconclusive"},
	} {
		raw := strings.Replace(pilotJSON, tc.from, tc.to, 1)
		_, trial := testTrial(t, raw)
		r, err := trial(t.Context(), core.Request{ID: "exp-dual-google-verify-std", Target: "offline"})
		if err != nil || r.Decision != tc.want || r.HoldoutVerified || r.WinTier > 1 || (r.WinTier == 1) != (tc.want == "advance") || (r.Candidate != "") != (tc.want == "advance") {
			t.Fatalf("%s: %+v %v", tc.from, r, err)
		}
	}
}
func TestVerificationBinding(t *testing.T) {
	if _, _, err := NewVerificationTrial([]byte(pilotJSON), "bad"); err == nil {
		t.Fatal("missing pin check")
	}
	for _, raw := range []string{"{", "{}", strings.Replace(pilotJSON, "dual_google_verify_std", "other", 1)} {
		if _, _, err := NewVerificationTrial([]byte(raw), fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))); err == nil {
			t.Fatal("invalid evidence accepted")
		}
	}
	_, trial := testTrial(t, pilotJSON)
	req := core.Request{ID: "exp-dual-google-verify-std", Target: "offline"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := trial(ctx, req); err == nil {
		t.Fatal("ignored context")
	}
	for _, q := range []core.Request{{ID: req.ID + ".confirm", Target: "offline"}, {ID: req.ID, Target: "canary"}, {ID: req.ID, Target: "production"}} {
		if _, err := trial(t.Context(), q); err == nil {
			t.Fatal(q)
		}
	}
}
func TestPilotThroughTatrix(t *testing.T) {
	for _, flash := range []bool{false, true} {
		raw := pilotJSON
		if flash {
			raw = strings.NewReplacer("exp-dual-google-verify-std", "exp-free-flash-precheck", "dual_google_verify_std", "flash_precheck_witness", "verification", "verify_staging", "exclusive", "orthogonal").Replace(raw)
		}
		var s pilotSnapshot
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			t.Fatal(err)
		}
		pin, trial := testTrial(t, raw)
		g := core.Graph{Campaign: "pilot", Nodes: []core.Node{{ID: s.Experiment.ID, Target: "offline"}}}
		dir := t.TempDir()
		rep, err := core.Run(t.Context(), dir, g, pin, trial)
		if err != nil {
			t.Fatal(err)
		}
		if len(rep.Entries) != 1 || rep.Entries[0].Status != "selected" || rep.Entries[0].Result.WinTier != 1 {
			t.Fatalf("%+v", rep.Entries)
		}
		if _, err := core.Run(t.Context(), dir, g, pin, func(context.Context, core.Request) (core.Result, error) {
			t.Error("repeated settled trial")
			return core.Result{}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
