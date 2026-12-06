package engine

import (
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

type schemaCache struct{ tools.SchemaCache }

func (c *schemaCache) validate(def providers.ToolDefinition, args []byte) error {
	return c.Validate(def, args)
}
