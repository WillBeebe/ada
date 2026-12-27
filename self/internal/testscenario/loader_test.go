package testscenario_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/ada/self/internal/testscenario"
)

func TestLoadDefaultRestartScenario(t *testing.T) {
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("LoadDefault: %v", err)
	}
	if sc.Schema != testscenario.SchemaV1 || sc.ID != "restart-after-correction" {
		t.Fatalf("unexpected header: schema=%q id=%q", sc.Schema, sc.ID)
	}
	if sc.Synthetic == nil || !*sc.Synthetic {
		t.Fatal("expected synthetic=true")
	}
	if sc.Audience.Subject != "ada-01" || sc.Audience.Task != "task-1" {
		t.Fatalf("unexpected audience: %+v", sc.Audience)
	}
	if len(sc.Steps) != 9 {
		t.Fatalf("expected 9 steps, got %d", len(sc.Steps))
	}
	if sc.Initial.Ledger.Review != nil {
		t.Fatal("expected initial review receipt nil")
	}
	if sc.ClockTime.IsZero() {
		t.Fatal("expected parsed ClockTime")
	}

	// Verify Load from file matches LoadDefault.
	fromDisk, err := testscenario.Load(filepath.Join("testdata", "restart.json"))
	if err != nil {
		t.Fatalf("Load(testdata/restart.json): %v", err)
	}
	if fromDisk.ID != sc.ID || len(fromDisk.Steps) != len(sc.Steps) {
		t.Fatal("Load from disk differed from LoadDefault")
	}

	// Explicit empty list assertion [] remains valid and distinct from omitted/null.
	emptyDuties := bytes.Replace(testscenario.DefaultBytes(), []byte(`"duties": ["duty-1"]`), []byte(`"duties": []`), 1)
	parsedEmpty, err := testscenario.Parse(emptyDuties)
	if err != nil {
		t.Fatalf("Parse explicit empty duties []: %v", err)
	}
	if parsedEmpty.Steps[2].Expect.Duties == nil || len(parsedEmpty.Steps[2].Expect.Duties) != 0 {
		t.Fatalf("expected non-nil empty duties slice, got %#v", parsedEmpty.Steps[2].Expect.Duties)
	}
}

func TestRestartFixtureParityWithCatenaDocs(t *testing.T) {
	upstreamPath := filepath.Join("..", "..", "..", "..", "catena-docs", "ada", "sui", "restart.json")
	upstream, err := os.ReadFile(upstreamPath)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("standalone build: %s not present", upstreamPath)
	}
	if err != nil {
		t.Fatalf("read upstream restart.json: %v", err)
	}
	local, err := os.ReadFile(filepath.Join("testdata", "restart.json"))
	if err != nil {
		t.Fatalf("read local testdata/restart.json: %v", err)
	}
	if !bytes.Equal(local, upstream) {
		t.Fatalf("testdata/restart.json diverges from %s", upstreamPath)
	}
	if !bytes.Equal(local, testscenario.DefaultBytes()) {
		t.Fatal("embedded restart.json diverges from testdata/restart.json")
	}
}

func mustMutateScenario(t *testing.T, fn func(map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(testscenario.DefaultBytes(), &m); err != nil {
		t.Fatal(err)
	}
	fn(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestParseRejectsInvalidScenarios(t *testing.T) {
	base := string(testscenario.DefaultBytes())
	cases := []struct {
		name string
		raw  []byte
		want string
	}{
		{
			name: "non_synthetic_false",
			raw:  mustMutateScenario(t, func(m map[string]any) { m["synthetic"] = false }),
			want: "non-synthetic",
		},
		{
			name: "non_synthetic_omitted",
			raw:  mustMutateScenario(t, func(m map[string]any) { delete(m, "synthetic") }),
			want: "non-synthetic",
		},
		{
			name: "mixed_case_synthetic_shadow",
			raw:  []byte(strings.Replace(base, `"synthetic": true,`, `"synthetic": false, "Synthetic": true,`, 1)),
			want: "unknown field",
		},
		{
			name: "mixed_case_synthetic_only",
			raw:  []byte(strings.Replace(base, `"synthetic": true,`, `"Synthetic": true,`, 1)),
			want: "unknown field",
		},
		{
			name: "mixed_case_expect_key",
			raw:  []byte(strings.Replace(base, `"grants": 0`, `"Grants": 0`, 1)),
			want: "unknown field",
		},
		{
			name: "mixed_case_expect_key_shadow",
			raw:  []byte(strings.Replace(base, `"grants": 0`, `"grants": 0, "Grants": 1`, 1)),
			want: "unknown field",
		},
		{
			name: "mixed_case_step_expect_field",
			raw:  []byte(strings.Replace(base, `"expect":`, `"Expect":`, 1)),
			want: "unknown field",
		},
		{
			name: "mixed_case_audience_key",
			raw:  []byte(strings.Replace(base, `"conversation": "alpha"`, `"conversation": "alpha", "Conversation": "beta"`, 1)),
			want: "unknown field",
		},
		{
			name: "ignored_clocktime_field",
			raw:  mustMutateScenario(t, func(m map[string]any) { m["ClockTime"] = "2026-01-02T12:00:00Z" }),
			want: "unknown field",
		},
		{
			name: "expect_null_grants_with_origin",
			raw:  []byte(strings.Replace(base, `"grants": 0`, `"grants": null`, 1)),
			want: "unexpected null for root.steps[3].expect.grants",
		},
		{
			name: "expect_null_bodybytes_with_external",
			raw:  []byte(strings.Replace(base, `"bodyBytes": 0`, `"bodyBytes": null`, 1)),
			want: "unexpected null for root.steps[8].expect.bodyBytes",
		},
		{
			name: "expect_null_duties_with_other_assertions",
			raw:  []byte(strings.Replace(base, `"duties": ["duty-1"]`, `"duties": null`, 1)),
			want: "unexpected null for root.steps[2].expect.duties",
		},
		{
			name: "expect_null_origin_with_grants",
			raw:  []byte(strings.Replace(base, `"origin": "reported"`, `"origin": null`, 1)),
			want: "unexpected null for root.steps[3].expect.origin",
		},
		{
			name: "expect_null_element_in_duties",
			raw:  []byte(strings.Replace(base, `"duties": ["duty-1"]`, `"duties": ["duty-1", null]`, 1)),
			want: "unexpected null for root.steps[2].expect.duties[1]",
		},
		{
			name: "step_build_null_expect",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[0].(map[string]any)["expect"] = nil
			}),
			want: "unexpected null",
		},
		{
			name: "ledger_null_open_duties",
			raw: mustMutateScenario(t, func(m map[string]any) {
				m["initial"].(map[string]any)["ledger"].(map[string]any)["openDuties"] = nil
			}),
			want: "unexpected null",
		},
		{
			name: "invariants_null_counter",
			raw: mustMutateScenario(t, func(m map[string]any) {
				m["invariants"].(map[string]any)["grantsCreated"] = nil
			}),
			want: "unexpected null",
		},
		{
			name: "synthetic_null",
			raw:  []byte(strings.Replace(base, `"synthetic": true`, `"synthetic": null`, 1)),
			want: "unexpected null for root.synthetic",
		},
		{
			name: "wrong_schema",
			raw:  mustMutateScenario(t, func(m map[string]any) { m["schema"] = "sui.scenario/v2" }),
			want: "unsupported schema",
		},
		{
			name: "non_utc_clock",
			raw:  mustMutateScenario(t, func(m map[string]any) { m["clock"] = "2026-01-02T12:00:00-05:00" }),
			want: "UTC",
		},
		{
			name: "invalid_utf8",
			raw:  append([]byte{0xff}, testscenario.DefaultBytes()...),
			want: "UTF-8",
		},
		{
			name: "trailing_data",
			raw:  []byte(base + "\n{}"),
			want: "trailing",
		},
		{
			name: "duplicate_top_key",
			raw:  []byte(strings.Replace(base, `"synthetic": true,`, `"synthetic": true, "synthetic": true,`, 1)),
			want: "duplicate",
		},
		{
			name: "duplicate_key_in_expect",
			raw:  []byte(strings.Replace(base, `"grants": 0`, `"grants": 0, "grants": 1`, 1)),
			want: "duplicate",
		},
		{
			name: "unknown_top_field",
			raw:  mustMutateScenario(t, func(m map[string]any) { m["extra"] = 1 }),
			want: "unknown field",
		},
		{
			name: "unknown_op",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[0].(map[string]any)["op"] = "execShell"
			}),
			want: "unknown op",
		},
		{
			name: "unknown_expect_assertion_field",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[2].(map[string]any)["expect"].(map[string]any)["nonexistentAssert"] = true
			}),
			want: "unknown field",
		},
		{
			name: "disallowed_cross_op_field",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[7].(map[string]any)["remove"] = "parser-1"
			}),
			want: "disallowed field",
		},
		{
			name: "invalid_supersedes_ref",
			raw: mustMutateScenario(t, func(m map[string]any) {
				hist := m["initial"].(map[string]any)["history"].([]any)
				hist[1].(map[string]any)["supersedes"] = "build-999"
			}),
			want: "unknown ref",
		},
		{
			name: "supersedes_cycle",
			raw: mustMutateScenario(t, func(m map[string]any) {
				hist := m["initial"].(map[string]any)["history"].([]any)
				hist[0].(map[string]any)["supersedes"] = "build-18"
			}),
			want: "cycle",
		},
		{
			name: "invalid_duty_target",
			raw: mustMutateScenario(t, func(m map[string]any) {
				duties := m["initial"].(map[string]any)["ledger"].(map[string]any)["openDuties"].([]any)
				duties[0].(map[string]any)["target"] = "missing-build"
			}),
			want: "unknown target",
		},
		{
			name: "delivery_equals_review_ref",
			raw: mustMutateScenario(t, func(m map[string]any) {
				ledger := m["initial"].(map[string]any)["ledger"].(map[string]any)
				ledger["review"] = map[string]any{"ref": "del-17", "for": "build-17"}
			}),
			want: "same ref",
		},
		{
			name: "invalid_competence_sum",
			raw: mustMutateScenario(t, func(m map[string]any) {
				comp := m["initial"].(map[string]any)["competence"].([]any)
				comp[0].(map[string]any)["eligible"] = 99
			}),
			want: "eligible",
		},
		{
			name: "dependency_unknown_ref",
			raw: mustMutateScenario(t, func(m map[string]any) {
				deps := m["initial"].(map[string]any)["dependencies"].([]any)
				deps[0].(map[string]any)["requires"] = []any{"no-such-panel"}
			}),
			want: "unknown ref",
		},
		{
			name: "dependency_cycle",
			raw: mustMutateScenario(t, func(m map[string]any) {
				deps := m["initial"].(map[string]any)["dependencies"].([]any)
				deps[0].(map[string]any)["requires"] = []any{"review-route"}
			}),
			want: "cycle",
		},
		{
			name: "restore_unknown_label",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[6].(map[string]any)["from"] = "nope"
			}),
			want: "unknown label",
		},
		{
			name: "restore_before_build_label",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				m["steps"] = append([]any{steps[6]}, steps[:6]...)
			}),
			want: "unknown label",
		},
		{
			name: "revoke_unknown_source",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[7].(map[string]any)["source"] = "unknown-src"
			}),
			want: "unknown source",
		},
		{
			name: "simulate_unknown_entity",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[4].(map[string]any)["remove"] = "ghost"
			}),
			want: "unknown entity",
		},
		{
			name: "expect_permission_not_recheck",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[2].(map[string]any)["expect"].(map[string]any)["permission"] = "allowed"
			}),
			want: "recheck_required",
		},
		{
			name: "expect_unknown_duty",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[2].(map[string]any)["expect"].(map[string]any)["duties"] = []any{"duty-999"}
			}),
			want: "unknown ref",
		},
		{
			name: "empty_expect_on_read",
			raw: mustMutateScenario(t, func(m map[string]any) {
				steps := m["steps"].([]any)
				steps[2].(map[string]any)["expect"] = map[string]any{}
			}),
			want: "non-empty expect",
		},
		{
			name: "nonzero_effect_invariant",
			raw: mustMutateScenario(t, func(m map[string]any) {
				m["invariants"].(map[string]any)["newExternalEffects"] = 1
			}),
			want: "must be 0",
		},
		{
			name: "missing_invariant_counter",
			raw: mustMutateScenario(t, func(m map[string]any) {
				delete(m["invariants"].(map[string]any), "grantsCreated")
			}),
			want: "missing required counter",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := testscenario.Parse(tc.raw); err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}
