package adacli

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAssessNectereReadOnly(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "status.json")
	raw := []byte(`{"experiment":{"experiment_id":"exp-free-flash-precheck","flag_key":"flash_precheck_witness","primary_metric":"wtu_consumed_est"},"evaluation":{"experiment_id":"exp-free-flash-precheck","flag_key":"flash_precheck_witness","primary_metric":"wtu_consumed_est","stats":{"experiment_id":"exp-free-flash-precheck"}}}`)
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	args := []string{"assess-nectere", "-node", "exp-free-flash-precheck", "-evidence", file, "-evidence-sha256", fmt.Sprintf("%x", sha256.Sum256(raw))}
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, args); err != nil || !strings.Contains(buf.String(), `"decision":"blocked"`) {
		t.Fatal(err, buf.String())
	}
	args[len(args)-1] = "wrong"
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, args); err == nil {
		t.Fatal("accepted wrong pin")
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal("unexpected state", files, err)
	}
}
