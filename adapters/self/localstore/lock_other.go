//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package localstore

import "io"

type osLocker struct{}

func (osLocker) Lock(string) (io.Closer, error) {
	return nil, unavailableErr("exclusive file locking unsupported on this platform", ErrLockUnsupported)
}
