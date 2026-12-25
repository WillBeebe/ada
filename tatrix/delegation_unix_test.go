//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package tatrix

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestInspectIsolatedDirRejectsNonRegularFIFO(t *testing.T) {
	wd := t.TempDir()
	decDir := filepath.Join(wd, "ada", "decoder")
	if err := os.MkdirAll(decDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(decDir, "beam.go"), []byte("package decoder\n"), 0600); err != nil {
		t.Fatal(err)
	}
	fifoPath := filepath.Join(decDir, "pipe.fifo")
	if err := syscall.Mkfifo(fifoPath, 0600); err != nil {
		t.Fatalf("mkfifo failed: %v", err)
	}
	_, _, _, err := InspectIsolatedDir(wd, nil)
	if !errors.Is(err, ErrDelegationRejected) {
		t.Fatalf("expected ErrDelegationRejected for FIFO non-regular entry, got %v", err)
	}
}
