package gateway

import (
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type ResilienceConfig struct {
	DrillReadonlyMode resilience.ReadMode        `yaml:"drill_readonly_mode"`
	DrillTools        map[string]DrillToolConfig `yaml:"drill_tools"`
	Defcon            defcon.Config              `yaml:"defcon"`
	Operators         []ResilienceOperator       `yaml:"operators"`
	ChaosEnabled      bool                       `yaml:"chaos_enabled"`
	DrillRetentionTTL time.Duration              `yaml:"drill_retention_ttl"`
}

// DrillToolConfig is deployment-owned. Schemas and cassettes are literal JSON.
type DrillToolConfig struct {
	Description        string              `yaml:"description"`
	ParametersJSON     string              `yaml:"parameters_json"`
	SideEffectClass    api.SideEffectClass `yaml:"side_effect_class"`
	ResultJSON         string              `yaml:"result_json"`
	ReadTwinURL        string              `yaml:"read_twin_url"`
	ReadTwinSPKISHA256 string              `yaml:"read_twin_spki_sha256"`
}

func (cfg ResilienceConfig) shadowToolSink() (*resilience.ShadowToolSink, error) {
	tools := make(map[string]resilience.DrillTool, len(cfg.DrillTools))
	for name, t := range cfg.DrillTools {
		tools[name] = resilience.DrillTool{Description: t.Description, Parameters: json.RawMessage(t.ParametersJSON), Effect: t.SideEffectClass, Result: json.RawMessage(t.ResultJSON), ReadTwin: t.ReadTwinURL, ReadTwinSPKISHA256: t.ReadTwinSPKISHA256}
	}
	return resilience.NewShadowToolSink(resilience.ShadowConfig{Tools: tools, ReadMode: cfg.DrillReadonlyMode})
}

type ResilienceOperator struct {
	TenantID string `yaml:"tenant_id"`
	UserID   string `yaml:"user_id"`
}
