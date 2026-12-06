//go:build !linux

package guestd

import (
	"context"
	"errors"
)

func WithFilteredEgress(context.Context) (context.Context, func(), error) {
	return nil, nil, errors.New("filtered guest egress requires Linux")
}
