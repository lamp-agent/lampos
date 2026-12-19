// Package builtins defines model-facing tool schemas and pure argument helpers.
// The engine authorizes these tools and commits their effects.
package builtins

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// ParseArgs decodes a single JSON value and rejects unknown struct fields.
func ParseArgs(s string, v any) error {
	d := json.NewDecoder(strings.NewReader(s))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("%w: tool arguments: %v", api.ErrInvalid, err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing tool arguments", api.ErrInvalid)
	}
	return nil
}
