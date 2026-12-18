package gateway

import "testing"

func TestUpgrade0041FencesInboxAndEvidence(t *testing.T) {
	p := newUpgradeProbe(t, 41)
	p.gate(41)
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=42 WHERE id=1")
	p.migrate(42, "up", "")
	p.expect("SELECT min_binary_version=41 FROM lamp_schema_version WHERE id=1")
	p.migrate(42, "up", "migration 0042 requires schema version 41")
	for _, statement := range []string{
		"ALTER TABLE lamp_schema_version DROP COLUMN min_binary_version",
		"ALTER TABLE session_write_fences RENAME COLUMN fence_epoch TO missing",
		"ALTER TABLE proactive_inbox_items RENAME COLUMN action_hash TO missing",
		"ALTER TABLE memory_evidence_anchors RENAME COLUMN content_sha256 TO missing",
		"DROP INDEX session_write_fences_expires",
		"DROP INDEX proactive_inbox_items_status",
		"DROP INDEX memory_evidence_anchors_memory",
	} {
		p.rejectPartial(t, statement)
	}

	p.run(`INSERT INTO session_write_fences(tenant_id,user_id,session_id,holder_id,expires_at)
 VALUES ('tenant','owner','session','worker',now()+interval '1 minute')`)
	p.expect("SELECT fence_epoch=1 AND acquired_at<expires_at FROM session_write_fences")
	p.rejectWrite(t, "UPDATE session_write_fences SET fence_epoch=0", "23514")
	p.rejectWrite(t, "INSERT INTO session_write_fences SELECT * FROM session_write_fences", "23505")

	// Force each guard to wait for a pending writer. A decided item or a
	// forgotten anchor still carries durable state that rollback would lose.
	p.migrate(42, "down", "rollback would discard proactive inbox items",
		`INSERT INTO proactive_inbox_items(tenant_id,user_id,item_id,source_run_id,agent_id,title,summary,status,decided_at)
 VALUES ('tenant','owner','item','run','agent','Review','Summary','DISMISSED',now())`)
	p.expect(`SELECT status='DISMISSED' AND urgency='NORMAL' AND agent_version=1
 AND draft_payload='{}' AND source_events='[]' FROM proactive_inbox_items`)
	p.rejectWrite(t, "UPDATE proactive_inbox_items SET urgency='other'", "23514")
	p.rejectWrite(t, "UPDATE proactive_inbox_items SET status='other'", "23514")
	p.run("DELETE FROM proactive_inbox_items")
	p.migrate(42, "down", "rollback would discard memory evidence anchors",
		`INSERT INTO memory_evidence_anchors(tenant_id,user_id,evidence_id,modality,artifact_uri,content_sha256,forgotten_at)
 VALUES ('tenant','owner','evidence','artifact_chunk','artifact://fixture',repeat('a',64),now())`)
	p.expect(`SELECT forgotten_at IS NOT NULL AND memory_id='' AND mime_type='text/plain' FROM memory_evidence_anchors`)
	p.rejectWrite(t, "UPDATE memory_evidence_anchors SET modality='other'", "23514")
	p.run("DELETE FROM memory_evidence_anchors")

	p.migrate(42, "down", "")
	p.expect(`SELECT to_regclass(format('%I.session_write_fences',current_schema())) IS NULL
 AND to_regclass(format('%I.proactive_inbox_items',current_schema())) IS NULL
 AND to_regclass(format('%I.memory_evidence_anchors',current_schema())) IS NULL
 AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='lamp_schema_version'::regclass
 AND attname='min_binary_version' AND NOT attisdropped)`)
	p.migrate(42, "up", "")
	p.expect("SELECT min_binary_version=41 FROM lamp_schema_version WHERE id=1")
}
