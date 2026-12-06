package api

import (
	"encoding/base64"
	"encoding/json"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	RemoteHTTP = "HTTP_WEBHOOK"
	RemoteGRPC = "GRPC_DYNAMIC"
)

// RemoteToolSpec is a published business service binding. SigningSecret is a
// deployment-managed reference. Credential header values use secret:<reference>.
type RemoteToolSpec struct {
	Type                string            `json:"type"`
	Name                string            `json:"name"`
	Description         string            `json:"description"`
	ParametersSchema    json.RawMessage   `json:"parameters_schema"`
	EndpointURL         string            `json:"endpoint_url,omitempty"`
	Headers             map[string]string `json:"headers,omitempty"`
	TimeoutMS           int               `json:"timeout_ms,omitempty"`
	SideEffectClass     SideEffectClass   `json:"side_effect_class"`
	UntrustedOutput     bool              `json:"untrusted_output,omitempty"`
	SigningSecret       string            `json:"signing_secret,omitempty"`
	GRPCTarget          string            `json:"grpc_target,omitempty"`
	FullMethod          string            `json:"full_method,omitempty"`
	DescriptorSetBase64 string            `json:"descriptor_set_base64,omitempty"`
	TLSEnabled          bool              `json:"tls_enabled,omitempty"`
}

var remoteName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,63}$`)
var grpcMethod = regexp.MustCompile(`^/?[A-Za-z_][A-Za-z_0-9]*(\.[A-Za-z_][A-Za-z_0-9]*)*/[A-Za-z_][A-Za-z_0-9]*$`)
var headerName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]{0,63}$`)
var remoteSecret = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,95}$`)

func ValidRemoteSecretRef(ref string) bool { return remoteSecret.MatchString(ref) }

func ValidateRemoteToolSpec(s RemoteToolSpec) error {
	if !remoteName.MatchString(s.Name) || strings.TrimSpace(s.Description) == "" || len(s.Description) > 4096 || !utf8.ValidString(s.Description) ||
		len(s.ParametersSchema) > 64<<10 || !s.SideEffectClass.Valid() || s.TimeoutMS < 0 || s.TimeoutMS > 60000 {
		return ErrInvalid
	}
	var schema struct{ Type string }
	if json.Unmarshal(s.ParametersSchema, &schema) != nil || schema.Type != "object" {
		return ErrInvalid
	}
	if len(s.Headers) > 16 {
		return ErrInvalid
	}
	seen := map[string]bool{}
	for name, value := range s.Headers {
		key := strings.ToLower(name)
		if seen[key] || !headerName.MatchString(name) || strings.HasPrefix(key, "x-lamp-") || strings.HasPrefix(key, "grpc-") ||
			strings.HasSuffix(key, "-bin") || value == "" || len(value) > 4096 || strings.IndexFunc(value, func(c rune) bool { return c < 32 || c > 126 }) >= 0 {
			return ErrInvalid
		}
		seen[key] = true
		switch key {
		case "host", "content-type", "content-length", "content-encoding", "connection", "transfer-encoding", "trailer", "te", "upgrade", "forwarded", "expect", "proxy-authorization", "proxy-connection", "cookie", "set-cookie", "x-http-method", "x-method-override", "x-http-method-override", "x-original-url", "x-rewrite-url", "idempotency-key":
			return ErrInvalid
		}
		if strings.HasPrefix(key, "x-forwarded-") {
			return ErrInvalid
		}
		ref, secret := strings.CutPrefix(value, "secret:")
		if secret && !ValidRemoteSecretRef(ref) || !secret && sensitiveRemoteHeader(key, value) {
			return ErrInvalid
		}
	}
	switch s.Type {
	case RemoteHTTP:
		u, err := url.Parse(s.EndpointURL)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || len(s.EndpointURL) > 2048 || !ValidRemoteSecretRef(s.SigningSecret) || s.GRPCTarget != "" || s.FullMethod != "" || s.TLSEnabled || s.DescriptorSetBase64 != "" {
			return ErrInvalid
		}
	case RemoteGRPC:
		host, port, err := net.SplitHostPort(s.GRPCTarget)
		n, e := strconv.Atoi(port)
		if err != nil || e != nil || host == "" || n < 1 || n > 65535 || !grpcMethod.MatchString(s.FullMethod) || len(s.FullMethod) > 256 || s.EndpointURL != "" || s.SigningSecret != "" || len(s.DescriptorSetBase64) > 256<<10 {
			return ErrInvalid
		}
		if s.DescriptorSetBase64 != "" {
			if _, err := base64.StdEncoding.Strict().DecodeString(s.DescriptorSetBase64); err != nil {
				return ErrInvalid
			}
		}
	default:
		return ErrInvalid
	}
	return nil
}

func sensitiveRemoteHeader(name, value string) bool {
	for _, marker := range []string{"auth", "key", "token", "secret", "credential", "password", "signature"} {
		if strings.Contains(name, marker) {
			return true
		}
	}
	v := strings.ToLower(strings.TrimSpace(value))
	return strings.HasPrefix(v, "bearer ") || strings.HasPrefix(v, "basic ")
}
