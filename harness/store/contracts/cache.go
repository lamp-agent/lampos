package contracts

import (
	"errors"
	"time"

	"github.com/lamp-agent/lampos/pkg/fault"
)

var ErrFallbackLimited = fault.Limit(time.Second, errors.New("session cache fallback capacity exhausted"))
