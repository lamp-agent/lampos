package api

import "errors"

// ErrToolNotDispatched guarantees that the downstream business method received
// no request. An error after dispatch cannot carry this marker.
var ErrToolNotDispatched = errors.New("business tool was not dispatched")
