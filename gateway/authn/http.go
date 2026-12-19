// Package authn implements end-user and tenant application authentication,
// credential rotation and organization authorization for the gateway.
package authn

import (
	"io"
	"net/http"

	"github.com/lamp-agent/lampos/api"
)

// HTTP binds the gateway's request, admission and error contracts without
// taking ownership of the public router or the internal RPC transport.
type HTTP struct {
	Decode         func(io.Reader, any) error
	WriteJSON      func(http.ResponseWriter, int, any)
	Problem        func(http.ResponseWriter, int, string)
	Fail           func(http.ResponseWriter, error)
	WorkbenchError func(http.ResponseWriter, error)
	Admit          func(http.ResponseWriter, *http.Request, api.Scope) bool
}
