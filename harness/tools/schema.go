package tools

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/providers"
)

// SchemaCache binds the shared codec to a caller-selected tool definition.
type SchemaCache struct {
	codec boundary.ModelOutputCodec
}

func (c *SchemaCache) ValidateDefinition(def providers.ToolDefinition) error {
	return c.codec.ValidateDefinition(def.Parameters)
}

func (c *SchemaCache) Validate(def providers.ToolDefinition, args []byte) error {
	return c.codec.Validate(def.Parameters, args)
}

func (c *SchemaCache) Coerce(def providers.ToolDefinition, raw string) (json.RawMessage, error) {
	return c.codec.Coerce(def.Parameters, raw)
}
