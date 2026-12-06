package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"
)

// ProcessContext applies the process memory limit before installing the shared
// interrupt and SIGTERM handler. Callers keep ownership of their work lifetime.
func ProcessContext() (context.Context, context.CancelFunc) {
	MustConfigureMemory()
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

const MaxConfigBytes = 2 << 20

func configDocument(r io.Reader, limit int64) ([]byte, error) {
	if r == nil || limit <= 0 || limit > MaxConfigBytes {
		return nil, errors.New("invalid configuration reader or size limit")
	}
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(b)) > limit || len(bytes.TrimSpace(b)) == 0 {
		return nil, errors.New("configuration must be a readable document within the size limit")
	}
	return b, nil
}

// DecodeYAML applies the service's typed schema to one bounded document. YAML
// errors may include the original scalar, which can contain a credential.
func DecodeYAML[T any](r io.Reader, out *T) error {
	b, err := configDocument(r, MaxConfigBytes)
	if err != nil {
		return err
	}
	if out == nil {
		return errors.New("missing configuration schema")
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	tmp := *out
	target := &tmp
	if err := dec.Decode(&target); err != nil || target == nil {
		return errors.New("invalid configuration YAML, field name or value type")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return errors.New("expected one configuration document")
	}
	*out = tmp
	return nil
}

// DecodeJSON uses the same size and one-document policy for a JSON host profile.
func DecodeJSON[T any](r io.Reader, out *T, limit int64) error {
	b, err := configDocument(r, limit)
	if err != nil {
		return err
	}
	if out == nil {
		return errors.New("missing configuration schema")
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	tmp := *out
	target := &tmp
	if err := dec.Decode(&target); err != nil || target == nil || dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid configuration JSON, field name or value type")
	}
	*out = tmp
	return nil
}

type TimeoutBudget struct {
	Connect, FirstToken, Turn time.Duration
}

// Validate orders all explicitly configured stages. A zero optional stage
// inherits its caller's budget.
func (b TimeoutBudget) Validate() error {
	if b.Turn <= 0 || b.Connect < 0 || b.FirstToken < 0 || b.Connect >= b.Turn || b.FirstToken >= b.Turn ||
		b.FirstToken > 0 && b.Connect >= b.FirstToken {
		return errors.New("require connect_timeout < first_token_timeout < timeout for configured timeouts")
	}
	return nil
}

// RequireSecret checks a declared reference without echoing its value.
func RequireSecret(field, ref string, lookup func(string) string) error {
	if ref == "" || lookup == nil || strings.TrimSpace(lookup(ref)) == "" {
		return fmt.Errorf("missing configured secret for %s", field)
	}
	return nil
}

// TCPListen checks the numeric port before opening listeners, exporters or databases.
// A zero port is available to supervised services that publish their bound address.
func TCPListen(addr string, allowEphemeral bool) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("invalid TCP listen address")
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 && !allowEphemeral {
		return errors.New("invalid listen port")
	}
	return nil
}
