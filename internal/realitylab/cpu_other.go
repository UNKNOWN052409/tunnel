//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package realitylab

import "errors"

func processCPU() (float64, error) {
	return 0, errors.New("process CPU accounting is unavailable on this platform")
}
