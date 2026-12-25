//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package tatrix

import (
	"errors"
	"os"
)

func lockDir(string) (*os.File, error) {
	return nil, errors.New("tatrix: exclusive campaign lock unavailable")
}
