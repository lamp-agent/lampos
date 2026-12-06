//go:build !linux

package guestd

import (
	"errors"
	"os"
)

func (s *Server) freezeFS(bool) error {
	if os.Getenv("LAMP_GUEST_FS_FREEZE") == "1" {
		return errors.New("guest filesystem freeze requires Linux")
	}
	return nil
}
