package engine

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"strings"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
)

// Version 0 had no marker. Version 1 reserves additive top-level properties
// for optional state. Any new dispatch semantics require a new version.
const checkpointVersion = store.MaxRunCheckpointVersion

var checkpointFields = func() map[string]bool {
	fields := make(map[string]bool)
	t := reflect.TypeFor[runCheckpoint]()
	for i := range t.NumField() {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !f.IsExported() || name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		fields[name] = true
	}
	return fields
}()

func strictCheckpoint(raw []byte, target *runCheckpoint) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(target) == nil && d.Decode(new(json.RawMessage)) == io.EOF
}

// decode keeps nested dispatch intents strict, including during mixed-version
// operation. Older workers must never drop a newer replica's optional fields.
func (c *runCheckpoint) decode(raw []byte, runID string) error {
	return c.decodeVersion(raw, runID, checkpointVersion)
}

func (c *runCheckpoint) decodeVersion(raw []byte, runID string, version uint32) error {
	var next runCheckpoint
	known := strictCheckpoint(raw, &next)
	if next.Version > version {
		// The scheduler releases the lease without a terminal transition or
		// crash takeover. A newer worker may resume the untouched checkpoint.
		return fault.ErrMaintenance
	}
	if !known {
		if next.Version == 0 {
			return errInvalidCheckpoint
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil {
			return errInvalidCheckpoint
		}
		next = runCheckpoint{additions: make(map[string]json.RawMessage)}
		for name, value := range fields {
			if !checkpointFields[name] {
				next.additions[name] = value
				delete(fields, name)
			}
		}
		filtered, err := json.Marshal(fields)
		if err != nil || !strictCheckpoint(filtered, &next) || next.Version != version {
			return errInvalidCheckpoint
		}
	}
	if (next.Version == 0 && len(next.OpaqueReasoning) != 0) || next.validatePhase(runID) != nil {
		return errInvalidCheckpoint
	}
	*c = next
	return nil
}

func (c runCheckpoint) encode() ([]byte, error) {
	raw, err := json.Marshal(c)
	if err != nil || len(c.additions) == 0 {
		return raw, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	for name, value := range c.additions {
		if !checkpointFields[name] {
			fields[name] = value
		}
	}
	return json.Marshal(fields)
}
