//go:build !linux && !windows

package hands

import (
	"errors"
	"os"
)

func lockJobJournal(string) (*os.File, error) {
	return nil, errors.New("persistent Hands jobs require a Linux or Windows host")
}
