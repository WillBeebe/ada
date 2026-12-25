//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package tatrix

import (
	"os"
	"syscall"
)

// Hold an OS lock for this invocation, including receipt reconciliation.
func lockDir(dir string) (*os.File, error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
