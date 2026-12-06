//go:build !linux

package guestd

import (
	"context"

	"github.com/lamp-agent/lampos/api"
)

func quiesceGuestUsers(context.Context) (func(), error) { return nil, api.ErrForbidden }
