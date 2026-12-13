package gateway

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
)

const (
	continuationDisabled   = "disabled"
	continuationCheckpoint = "checkpoint"
)

func (c Config) runtimeCheckpoints(options *engine.Config, getenv func(string) string) (string, error) {
	if err := configureCheckpoints(options, c.Storage.Driver == "memory", getenv); err != nil {
		return "", err
	}
	mode := continuationDisabled
	if !options.LegacyCheckpointWrites && options.Continuations != nil {
		mode = continuationCheckpoint
	}
	if declared := c.Durable.ToolContinuationMode; declared != "" && mode != declared {
		return "", errors.New("durable.tool_continuation_mode disagrees with the runtime checkpoint writer and replay key configuration")
	}
	return mode, nil
}

// Single-process memory fixtures and isolated evaluations have no prior
// checkpoints. Allocate a new key per Runtime or isolated evaluation case.
func ephemeralContinuationCipher() (engine.ContinuationCipher, error) {
	key := make([]byte, 32)
	defer clear(key)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	ring, err := envelope.NewLocal("ephemeral", map[string][]byte{"ephemeral": key})
	if err != nil {
		return nil, err
	}
	return envelope.PayloadCipher{Keys: ring}, nil
}

// The gateway, scheduler, offline worker and realtime processes do not need
// the serving fleet's private key ring.
func configureCheckpoints(options *engine.Config, memory bool, getenv func(string) string) error {
	switch getenv("LAMP_RUN_CHECKPOINT_WRITE_VERSION") {
	case "", "1":
	case "0":
		options.LegacyCheckpointWrites = true
	default:
		return errors.New("LAMP_RUN_CHECKPOINT_WRITE_VERSION must be 0 or 1")
	}
	var ring *envelope.KeyRing
	var err error
	if raw := getenv("LAMP_REASONING_KEYS"); raw != "" {
		if sharedWrappingKey(raw, getenv("LAMP_ENVELOPE_KEYS")) {
			return errors.New("LAMP_REASONING_KEYS requires a separate key ring")
		}
		ring, err = envelope.ParseLocalKeyRing(raw)
	} else if memory {
		options.Continuations, err = ephemeralContinuationCipher()
		return err
	} else {
		return nil
	}
	if err != nil {
		return errors.New("invalid LAMP_REASONING_KEYS")
	}
	options.Continuations = envelope.PayloadCipher{Keys: ring}
	return nil
}

// Rotation can leave inactive keys under new identifiers. Compare material,
// not serialized settings or key names.
func sharedWrappingKey(reasoning, credentials string) bool {
	if credentials == "" {
		return false
	}
	keys := make(map[[sha256.Size]byte]bool)
	overlap := false
	for i, raw := range []string{reasoning, credentials} {
		var config struct {
			Keys map[string][]byte `json:"keys"`
		}
		_ = json.Unmarshal([]byte(raw), &config)
		for _, k := range config.Keys {
			if len(k) == 32 {
				id := sha256.Sum256(k)
				if i == 0 {
					keys[id] = true
				} else if keys[id] {
					overlap = true
				}
			}
			clear(k)
		}
	}
	return overlap
}
