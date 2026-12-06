package app

import (
	"errors"
	"strings"
)

// ProjectionDSN resolves the BFF journal for both standalone and embedded
// servers. An erasure-enabled deployment must use the database covered by
// Scheduler's lamp_app.erase_owner contract. Never fall back to a local file.
func ProjectionDSN(getenv func(string) string) (string, error) {
	dsn := getenv("LAMP_APP_POSTGRES_DSN")
	switch getenv("LAMP_ERASURE_ENABLED") {
	case "", "false":
		return dsn, nil
	case "true":
	default:
		return "", errors.New("LAMP_ERASURE_ENABLED must be true or false")
	}
	switch getenv("LAMP_ERASURE_BFF") {
	case "primary":
		primary := getenv("LAMP_POSTGRES_DSN")
		if strings.TrimSpace(primary) == "" {
			return "", errors.New("primary erasure BFF requires LAMP_POSTGRES_DSN")
		}
		if dsn != "" && dsn != primary {
			return "", errors.New("LAMP_ERASURE_BFF=primary conflicts with LAMP_APP_POSTGRES_DSN")
		}
		return primary, nil
	case "separate":
		if strings.TrimSpace(dsn) == "" {
			return "", errors.New("separate erasure BFF requires LAMP_APP_POSTGRES_DSN")
		}
		return dsn, nil
	default:
		return "", errors.New("an erasure-enabled BFF requires LAMP_ERASURE_BFF=primary or separate")
	}
}
