package lifecycle

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestSchemaPinsFollowDeploymentMigrations(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(files) != PostgreSQLVersion {
		t.Fatalf("PostgreSQL has %d up migrations but the binary pins version %d", len(files), PostgreSQLVersion)
	}
	for i, path := range files {
		var version int
		if _, err := fmt.Sscanf(filepath.Base(path), "%04d_", &version); err != nil || version != i+1 {
			t.Fatalf("noncontiguous migration %s", path)
		}
	}
}
