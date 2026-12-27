package main

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestRunBackendsAndQualificationHonesty(t *testing.T) {
	for _, backend := range []string{"mem", "wal", "rpc-wal"} {
		t.Run(backend, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := run([]string{"-backend=" + backend, "-seed=7", "-json=true"}, &out, &errBuf)
			if code != 0 {
				t.Fatalf("run(%s) exit=%d stderr=%s stdout=%s", backend, code, errBuf.String(), out.String())
			}
			var rep drillReport
			if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
				t.Fatalf("decode report: %v\n%s", err, out.String())
			}
			if rep.Backend != backend || rep.Seed != 7 || !rep.SyntheticOnly {
				t.Fatalf("unexpected report header: %+v", rep)
			}
			if rep.Q2Qualified || rep.Qualification != "single_host_only_q2_blocked" {
				t.Fatalf("single-host drill must report Q2 blocked, got qualified=%v qual=%q", rep.Q2Qualified, rep.Qualification)
			}
			if rep.Passed != 6 || rep.Failed != 0 || len(rep.Checks) != 6 {
				t.Fatalf("checks passed=%d failed=%d len=%d, want 6/0/6", rep.Passed, rep.Failed, len(rep.Checks))
			}
		})
	}
}

func TestRunRejectsInvalidArgs(t *testing.T) {
	for _, args := range [][]string{{"-backend=invalid"}, {"extra-arg"}} {
		var out, errBuf bytes.Buffer
		if code := run(args, &out, &errBuf); code == 0 {
			t.Fatalf("expected non-zero exit for args %v", args)
		}
	}
}
