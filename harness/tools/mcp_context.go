package tools

import "context"

// MCPCaller partitions an owner's transport by the authenticated session and
// resolved Agent policy. No model or tool argument supplies this information.
type MCPCaller struct {
	SessionID, AgentID string
	Version, Authority int
}

type mcpCallerKey struct{}
type mcpBindingKey struct{}

// WithMCPBindings is populated from a private, fenced run checkpoint. It
// prevents granting old proposals access after removing and re-enabling MCP.
func WithMCPBindings(ctx context.Context, bindings map[string]string) context.Context {
	if len(bindings) == 0 {
		return ctx
	}
	return context.WithValue(ctx, mcpBindingKey{}, bindings)
}

func MCPBinding(ctx context.Context, server string) string {
	bindings, _ := ctx.Value(mcpBindingKey{}).(map[string]string)
	return bindings["mcp:"+server]
}

func WithMCPCaller(ctx context.Context, caller MCPCaller) context.Context {
	return context.WithValue(ctx, mcpCallerKey{}, caller)
}

func CurrentMCPCaller(ctx context.Context) MCPCaller {
	caller, _ := ctx.Value(mcpCallerKey{}).(MCPCaller)
	return caller
}
