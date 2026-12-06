package telemetry

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const defaultAnomalyMultiplier = 5

func CostAnomalyMultiplier() float64 {
	if p := configured.Load(); p != nil {
		return p.costAnomalyMultiplier
	}
	return defaultAnomalyMultiplier
}

func (c *Config) loadObservability() error {
	for key, field := range map[string]*string{"LANGFUSE_HOST": &c.LangfuseHost, "LANGFUSE_PUBLIC_KEY": &c.LangfusePublicKey, "LANGFUSE_SECRET_KEY": &c.LangfuseSecretKey} {
		if v := os.Getenv("LAMP_" + key); v != "" {
			*field = v
		} else if v = os.Getenv(key); v != "" {
			*field = v
		}
	}
	if v := os.Getenv("LAMP_RELEASE"); v != "" {
		c.Release = v
	}
	if c.Release == "" {
		c.Release = "dev"
	}
	if !safeIdentifier(c.Release) {
		return errors.New("invalid telemetry release identifier")
	}
	if v := os.Getenv("LAMP_CONTENT_CAPTURE_MODE"); v != "" {
		c.ContentCaptureMode = v
	}
	switch c.ContentCaptureMode {
	case "", "NONE":
		c.ContentCaptureMode = "NONE"
	case "REDACTED_SAMPLED":
	case "FULL_DEV":
		if !c.localCollector() {
			return errors.New("FULL_DEV requires a local collector")
		}
	default:
		return errors.New("invalid content capture mode")
	}
	for key, field := range map[string]*float64{"LAMP_CONTENT_SAMPLE_RATIO": &c.ContentSampleRatio, "LAMP_COST_ANOMALY_MULTIPLIER": &c.CostAnomalyMultiplier} {
		if value, ok := os.LookupEnv(key); ok {
			n, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return errors.New("invalid " + key)
			}
			*field = n
		}
		if math.IsNaN(*field) || math.IsInf(*field, 0) {
			return errors.New("invalid " + key)
		}
	}
	if c.ContentSampleRatio < 0 || c.ContentSampleRatio > 1 {
		return errors.New("content sample ratio must be between 0 and 1")
	}
	if c.CostAnomalyMultiplier == 0 {
		c.CostAnomalyMultiplier = defaultAnomalyMultiplier
	}
	if c.CostAnomalyMultiplier < 1 {
		return errors.New("invalid cost anomaly multiplier")
	}
	for key, field := range map[string]*[]string{"LAMP_DEBUG_APP_IDS": &c.DebugAppIDs, "LAMP_DEBUG_SESSION_IDS": &c.DebugSessionIDs} {
		if raw, ok := os.LookupEnv(key); ok {
			*field = nil
			if raw != "" {
				for _, id := range strings.Split(raw, ",") {
					*field = append(*field, strings.TrimSpace(id))
				}
			}
		}
		if len(*field) > 1024 {
			return errors.New("too many telemetry debug selectors")
		}
		for _, id := range *field {
			if !safeIdentifier(id) {
				return errors.New("invalid telemetry debug selector")
			}
		}
	}
	return nil
}

func loopback(u *url.URL) bool {
	return strings.EqualFold(u.Hostname(), "localhost") || net.ParseIP(u.Hostname()).IsLoopback()
}

func (c Config) localCollector() bool {
	var host string
	switch c.Exporter {
	case "", "none", "memory":
		return true
	case "langfuse":
		host = c.LangfuseHost
	default:
		host = os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
		if host == "" {
			host = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
		}
	}
	u, err := url.Parse(host)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && loopback(u)
}

func (c Config) langfuseExporter(ctx context.Context) (sdktrace.SpanExporter, error) {
	if err := validateOTLPEndpoints(); err != nil {
		return nil, err
	}
	u, err := url.Parse(c.LangfuseHost)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || u.Path != "" && u.Path != "/" || u.Scheme != "https" && !(u.Scheme == "http" && loopback(u)) {
		return nil, errors.New("invalid Langfuse origin, use HTTPS or loopback HTTP")
	}
	if c.LangfusePublicKey == "" || c.LangfuseSecretKey == "" || strings.Contains(c.LangfusePublicKey, ":") || strings.ContainsAny(c.LangfusePublicKey+c.LangfuseSecretKey, " \r\n\t") {
		return nil, errors.New("invalid Langfuse credentials")
	}
	u.Path = "/api/public/otel/v1/traces"
	// A redirect must never move authorization or captured traces to another
	// host, even if the collector and redirect target share a parent domain.
	client := noRedirectClient()
	auth := base64.StdEncoding.EncodeToString([]byte(c.LangfusePublicKey + ":" + c.LangfuseSecretKey))
	return otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(u.String()), otlptracehttp.WithHeaders(map[string]string{"Authorization": "Basic " + auth}), otlptracehttp.WithHTTPClient(client))
}

func noRedirectClient() *http.Client {
	return &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
