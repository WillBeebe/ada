//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package tatrix

import "os"

func lockCursorFile(string) (*os.File, error) {
	return nil, nil
}
