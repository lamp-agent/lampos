//go:build linux

package main

import (
	"errors"
	"os"
	"syscall"
)

func lockHost(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("another computer controller owns this Docker host")
	}
	return func() {
		_ = f.Close()
	}, nil
}
