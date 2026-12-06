//go:build !linux && !darwin && !windows

package node

import (
	"errors"
	"os"
)

func lockDir(string) (*os.File, error) { return nil, errors.New("unsupported sandbox host") }
