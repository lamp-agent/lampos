package compliance

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api/s3"
	"github.com/redis/go-redis/v9"
)

// StorageBinding identifies the stores addressed by one PostgreSQL primary.
// It never contains access keys, passwords, session tokens or client settings.
type StorageBinding struct{ fingerprint [sha256.Size]byte }

var (
	ErrBindingMissing  = errors.New("erasure storage binding has not been registered by runtime")
	ErrBindingMismatch = errors.New("erasure storage binding differs from runtime")
	errInvalidBinding  = errors.New("invalid erasure storage binding")
)

func canonicalAddress(host, port string) (string, error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if host == "" || err != nil || n == 0 || !utf8.ValidString(host) {
		return "", errInvalidBinding
	}
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	} else {
		host = strings.ToLower(host)
	}
	return net.JoinHostPort(host, strconv.FormatUint(n, 10)), nil
}

func canonicalObjectFields(objects s3.Config) ([]string, error) {
	u, err := url.Parse(objects.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || !utf8.ValidString(u.Path) || objects.Bucket == "" {
		return nil, errInvalidBinding
	}
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	}
	endpoint, err := canonicalAddress(u.Hostname(), port)
	if err != nil {
		return nil, err
	}
	if objects.Region == "" {
		objects.Region = "us-east-1"
	}
	// Match api/s3's objectURL path semantics, including case-sensitive prefixes.
	return []string{u.Scheme, endpoint, strings.TrimRight(u.Path, "/"), objects.Region, objects.Bucket}, nil
}

// ObjectFingerprint lets a repository-free Gateway attest its upload location
// to Runtime without sending an endpoint, credentials or client configuration.
func ObjectFingerprint(objects s3.Config) (string, error) {
	fields, err := canonicalObjectFields(objects)
	if err != nil {
		return "", err
	}
	raw, _ := json.Marshal(append([]string{"lamp-object-v1"}, fields...))
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

// NewStorageBinding consumes the same validated S3 configuration and effective
// Valkey options used by the clients. An array gives unambiguous field boundaries.
func NewStorageBinding(objects s3.Config, cache *redis.Options) (StorageBinding, error) {
	var binding StorageBinding
	objectFields, err := canonicalObjectFields(objects)
	if err != nil || cache == nil || cache.DB < 0 {
		return binding, errInvalidBinding
	}
	network, addr := cache.Network, cache.Addr
	switch network {
	case "", "tcp":
		network = "tcp"
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return binding, errInvalidBinding
		}
		addr, err = canonicalAddress(host, port)
		if err != nil {
			return binding, err
		}
	case "unix":
		if !strings.HasPrefix(addr, "/") || !utf8.ValidString(addr) {
			return binding, errInvalidBinding
		}
	default:
		return binding, errInvalidBinding
	}
	fields := append([]string{"lamp-storage-v1"}, objectFields...)
	fields = append(fields, network, addr, strconv.Itoa(cache.DB), strconv.FormatBool(cache.TLSConfig != nil))
	data, err := json.Marshal(fields)
	if err != nil {
		return binding, errInvalidBinding
	}
	binding.fingerprint = sha256.Sum256(data)
	return binding, nil
}

// Register is runtime-only. Concurrent first boots serialize on the singleton
// constraint. A second runtime cannot replace the original cell by restarting.
func (b StorageBinding) Register(ctx context.Context, db *sql.DB) error {
	if db == nil || b == (StorageBinding{}) {
		return errInvalidBinding
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO erasure_storage_binding(fingerprint) VALUES($1) ON CONFLICT(singleton) DO NOTHING`, b.fingerprint[:]); err != nil {
		return fmt.Errorf("register erasure storage binding: %w", err)
	}
	return b.Verify(ctx, db)
}

// Verify is read-only. A scheduler may start before the first runtime, but
// must never decide which stores are authoritative or issue a receipt then.
func (b StorageBinding) Verify(ctx context.Context, db *sql.DB) error {
	if db == nil || b == (StorageBinding{}) {
		return errInvalidBinding
	}
	var matches bool
	err := db.QueryRowContext(ctx, `SELECT fingerprint=$1 FROM erasure_storage_binding WHERE singleton`, b.fingerprint[:]).Scan(&matches)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBindingMissing
	}
	if err != nil {
		return fmt.Errorf("check erasure storage binding: %w", err)
	}
	if !matches {
		return ErrBindingMismatch
	}
	return nil
}
