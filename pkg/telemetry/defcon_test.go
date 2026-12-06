package telemetry

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestDEFCONExportsEffectiveGaugeAndSealedAudit(t *testing.T) {
	reader := memoryMetrics(t)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_AUDIT_DIR", dir)
	closeAudit, err := StartAudit("lamp-runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer closeAudit()
	ctrl, err := defcon.New(defcon.Config{}, AuditDefconTransition)
	if err != nil {
		t.Fatal(err)
	}
	uninstall, err := defcon.Install(ctrl)
	if err != nil {
		t.Fatal(err)
	}
	defer uninstall()
	if err := ctrl.Override(t.Context(), defcon.CoreSurvival); err != nil {
		t.Fatal(err)
	}
	g, ok := observations(t, reader)["lamp_resilience_defcon_level"].(metricdata.Gauge[int64])
	if !ok || len(g.DataPoints) != 1 || g.DataPoints[0].Value != int64(defcon.CoreSurvival) || g.DataPoints[0].Attributes.Len() != 0 {
		t.Fatalf("unexpected effective gauge: %+v", g)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Fatal("missing audit segment", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	var record auditLine
	if err != nil || json.Unmarshal(data, &record) != nil || VerifyAuditSegment(bytes.NewReader(data), record.Digest) != nil {
		t.Fatal("invalid transition segment", err)
	}
	state := record.Defcon
	if record.Event != "resilience_defcon" || record.Reason != "operator" || state == nil || state.Level != defcon.CoreSurvival || state.Revision != 1 || !state.Manual {
		t.Fatalf("unexpected transition: %+v", record)
	}
}
