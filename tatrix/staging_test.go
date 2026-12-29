package tatrix

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCASStoreFailsClosedOnUnregisteredNonFileBackend(t *testing.T) {
	dir := t.TempDir()
	casDir := filepath.Join(dir, "cas")
	if err := os.MkdirAll(casDir, 0700); err != nil {
		t.Fatal(err)
	}
	marker := StagingBackendMarker{
		SchemaVersion: StagingBackendSchemaVerV1,
		Backend:       StagingBackendWAL,
		WALSubdir:     DefaultStagingWALSubdir,
	}
	if err := SaveJSON(filepath.Join(casDir, StagingBackendMarkerFile), marker); err != nil {
		t.Fatal(err)
	}

	st := NewCASStore(dir)
	if _, err := st.LoadOrInit("ctrl-fail-closed"); !errors.Is(err, ErrUnsupportedBackend) {
		t.Fatalf("LoadOrInit without fencedstaging driver = %v, want ErrUnsupportedBackend", err)
	}
	if _, _, err := st.PinCandidateCAS(1, Node{ID: "n1"}, "", "c1", nil); !errors.Is(err, ErrUnsupportedBackend) {
		t.Fatalf("PinCandidateCAS without fencedstaging driver = %v, want ErrUnsupportedBackend", err)
	}
	if _, _, err := st.AdoptCAS(1, "pin-1"); !errors.Is(err, ErrUnsupportedBackend) {
		t.Fatalf("AdoptCAS without fencedstaging driver = %v, want ErrUnsupportedBackend", err)
	}
	if _, _, _, err := st.RollbackCAS(1, "n1", "r", nil); !errors.Is(err, ErrUnsupportedBackend) {
		t.Fatalf("RollbackCAS without fencedstaging driver = %v, want ErrUnsupportedBackend", err)
	}
	if _, err := st.VerifyAllObjects(t.Context()); !errors.Is(err, ErrUnsupportedBackend) {
		t.Fatalf("VerifyAllObjects without fencedstaging driver = %v, want ErrUnsupportedBackend", err)
	}
}
