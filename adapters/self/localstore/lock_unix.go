//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package localstore

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/WillBeebe/ada/self"
)

type osLocker struct{}

type unixLockHandle struct {
	file *os.File
}

func (h *unixLockHandle) Close() error {
	if h == nil || h.file == nil {
		return nil
	}
	f := h.file
	h.file = nil
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	return errors.Join(unlockErr, closeErr)
}

func (osLocker) Lock(dir string) (io.Closer, error) {
	if err := checkDirSafe(dir); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(dir, fileLock)
	if err := checkFileSafe(lockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, unavailableErr("open lock file", err)
	}
	linfo, lerr := os.Lstat(lockPath)
	finfo, ferr := f.Stat()
	if lerr != nil || ferr != nil {
		_ = f.Close()
		return nil, corruptErr("stat lock file", errors.Join(lerr, ferr))
	}
	if linfo.Mode()&os.ModeSymlink != 0 || linfo.IsDir() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, corruptErr("lock path changed or symlinked", ErrSymlink)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, wrapSuiErr(self.DiagConflict, "exclusive store lock already held", ErrLockHeld, self.ErrConflict, err)
	}
	return &unixLockHandle{file: f}, nil
}
