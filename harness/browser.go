package harness

import (
	"context"

	"github.com/lamp-agent/lampos/api/browserflow"
)

type toolRunIDKey struct{}
type browserReporterKey struct{}

// WithToolRunID binds a browser request to its executing turn. This is a
// correlation identifier, never an authorization credential.
func WithToolRunID(ctx context.Context, runID string) context.Context {
	return context.WithValue(ctx, toolRunIDKey{}, runID)
}

func ToolRunID(ctx context.Context) string {
	id, _ := ctx.Value(toolRunIDKey{}).(string)
	return id
}

func WithBrowserReporter(ctx context.Context, report func(browserflow.BrowserActionTrace)) context.Context {
	return context.WithValue(ctx, browserReporterKey{}, report)
}

// ReportBrowserAction delivers the authenticated adapter's private evidence
// separately from web content returned to a model.
func ReportBrowserAction(ctx context.Context, action browserflow.BrowserActionTrace) {
	if report, ok := ctx.Value(browserReporterKey{}).(func(browserflow.BrowserActionTrace)); ok {
		report(action)
	}
}
