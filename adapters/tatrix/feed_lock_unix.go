//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package tatrix

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func lockCursorFile(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: active file lock on %s: %v", ErrCursorOwnerConflict, filepath.Base(path), err)
	}
	return f, nil
}
