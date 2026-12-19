package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type callTiming struct {
	TTFAMs *int64 `json:"ttfa_ms,omitempty"`
}

func callTimingJSON(c *harness.CallTurn) any {
	if c == nil || c.TTFAMs == nil {
		return nil
	}
	raw, _ := json.Marshal(callTiming{c.TTFAMs})
	return string(raw)
}

const pgEventColumns = `id,seq_no,modality,role,text_content,media_attachments,tool_payload,
	input_tokens,output_tokens,cached_prompt_tokens,call_id,call_turn_id,COALESCE(covered_through_seq_no,0),call_metadata,subtype,COALESCE(external_message_id,''),participant,bot_hop_count`

const pgEvents = "SELECT " + pgEventColumns + " FROM session_events WHERE session_id=$1"

// Closed segments freeze the exact view inherited or retained at divergence.
// Immutability of their source rows permits a child to keep reading them even
// when its source session rewinds, publishes new rows or is later archived.
const pgLineageSpans = `WITH spans(src,lo,hi) AS (
 SELECT source_session_id,first_seq,last_seq FROM session_event_segments WHERE view_session_id=$1
 UNION ALL SELECT id,tail_start_seq_no,last_seq_no FROM sessions WHERE id=$1
)`

const pgVisibleFrom = " FROM spans JOIN session_events e ON e.session_id=src AND e.seq_no BETWEEN lo AND hi "

const pgVisibleEvents = pgLineageSpans + " SELECT " + pgEventColumns + ",src::text" + pgVisibleFrom

func pgEventPage(ctx context.Context, tx *sql.Tx, s harness.Session, after uint64, rawOnly bool, limit int) ([]harness.SessionEvent, error) {
	out := make([]harness.SessionEvent, 0)
	if after >= s.ActiveHead() {
		return out, nil
	}
	query := pgEvents + " AND seq_no>$2 AND seq_no<=$3"
	lineage := s.LineageRevision != 0
	if lineage {
		query = pgVisibleEvents + " WHERE seq_no>$2 AND seq_no<=$3"
	}
	args := []any{s.ID, after, s.ActiveHead()}
	if rawOnly {
		query += " AND modality<>'COMPACTION_SUMMARY'"
	}
	query += " ORDER BY seq_no"
	if limit > 0 {
		query += " LIMIT $4"
		args = append(args, limit)
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	for rows.Next() {
		e, err := scanEventColumns(rows, s, lineage)
		if err != nil {
			return nil, pgError(err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *Postgres) History(ctx context.Context, o api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, error) {
	if err := contracts.ValidPage(limit); err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, "")
	if err != nil {
		return nil, err
	}
	return pgEventPage(ctx, tx, s, after, false, limit)
}

func (p *Postgres) Recall(ctx context.Context, o api.Scope, id string) (harness.Window, error) {
	var w harness.Window
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return w, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, "")
	if err != nil {
		return w, err
	}
	w.Head = s.LastSeq
	w.LineageRevision = s.LineageRevision
	var coverage uint64
	if s.LineageRevision != 0 {
		summary, err := pgVisibleSummary(ctx, tx, s)
		if err != nil {
			return w, err
		}
		w.Summary = summary
		if summary != nil {
			coverage = summary.CoveredThrough
		}
	} else if s.LatestSummaryEventID != "" {
		e, err := scanEventColumns(tx.QueryRowContext(ctx, pgEvents+" AND id=$2", s.ID, s.LatestSummaryEventID), s, false)
		if err != nil {
			return w, pgError(err)
		}
		w.Summary, coverage = &e, e.CoveredThrough
	}
	w.Events, err = pgEventPage(ctx, tx, s, coverage, true, 0)
	return w, err
}

func pgVisibleSummary(ctx context.Context, tx *sql.Tx, s harness.Session) (*harness.SessionEvent, error) {
	e, err := scanEventColumns(tx.QueryRowContext(ctx, pgVisibleEvents+" WHERE seq_no<=$2 AND modality='COMPACTION_SUMMARY' ORDER BY seq_no DESC LIMIT 1", s.ID, s.ActiveHead()), s, true)
	if errors.Is(err, contracts.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, pgError(err)
	}
	return &e, nil
}

func (p *Postgres) Append(ctx context.Context, e harness.SessionEvent, expected uint64) error {
	_, err := p.AppendEvent(ctx, e, expected)
	return err
}

func (p *Postgres) AppendEvent(ctx context.Context, e harness.SessionEvent, expected uint64) (out harness.SessionEvent, failure error) {
	defer func() { telemetry.RecordCanonicalWriteFailure(ctx, e.Owner, failure) }()
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return e, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, e.Owner, e.SessionID, " FOR UPDATE")
	if err != nil {
		return e, err
	}
	stored, err := pgAppendInTx(ctx, tx, s, e, expected)
	if err != nil {
		return stored, err
	}
	return stored, pgError(tx.Commit())
}

// The caller holds the session row FOR UPDATE until the event and any other
// changes at this checkpoint have committed together.
func pgAppendInTx(ctx context.Context, tx *sql.Tx, s harness.Session, e harness.SessionEvent, expected uint64) (harness.SessionEvent, error) {
	if !contracts.ValidID(e.ID) || e.InputTokens > math.MaxInt64 || e.OutputTokens > math.MaxInt64 {
		return e, fmt.Errorf("%w: event ID or token counts", api.ErrInvalid)
	}
	if e.Call != nil && !contracts.ValidID(e.Call.CallID) {
		return e, fmt.Errorf("%w: call ID", api.ErrInvalid)
	}
	var call, turn, media, tool, coverage any
	if e.Call != nil {
		call, turn = e.Call.CallID, e.Call.TurnID
	}
	if len(e.Tool) > 0 {
		tool = string(e.Tool)
	}
	existing, err := scanEventColumns(tx.QueryRowContext(ctx, pgEvents+" AND id=$2", s.ID, e.ID), s, false)
	if err == nil {
		if s.LineageRevision != 0 {
			var visible bool
			if err = tx.QueryRowContext(ctx, pgLineageSpans+" SELECT EXISTS(SELECT 1"+pgVisibleFrom+" WHERE e.id=$2 AND e.seq_no<=$3)", s.ID, e.ID, s.ActiveHead()).Scan(&visible); err != nil {
				return e, pgError(err)
			}
			if !visible {
				return e, api.ErrConflict
			}
		}
		if contracts.SamePayload(existing, e) {
			return existing, nil
		}
		// jsonb normalizes numeric literals. Ask PostgreSQL to compare them
		// before applying the same identity and payload checks used by memory.
		if len(existing.Tool) > 0 && len(e.Tool) > 0 {
			var equal bool
			if err = tx.QueryRowContext(ctx, "SELECT $1::jsonb = $2::jsonb", string(existing.Tool), tool).Scan(&equal); err != nil {
				return e, pgError(err)
			}
			if equal {
				e.Tool = existing.Tool
				if contracts.SamePayload(existing, e) {
					return existing, nil
				}
			}
		}
		return e, api.ErrConflict
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return e, pgError(err)
	}
	var previous uint64
	if e.Modality == api.Summary && s.LineageRevision != 0 {
		summary, err := pgVisibleSummary(ctx, tx, s)
		if err != nil {
			return e, err
		}
		if summary != nil {
			previous = summary.CoveredThrough
		}
		var visible bool
		if err = tx.QueryRowContext(ctx, pgLineageSpans+" SELECT EXISTS(SELECT 1"+pgVisibleFrom+" WHERE e.seq_no=$2 AND e.seq_no<=$3)", s.ID, e.CoveredThrough, s.ActiveHead()).Scan(&visible); err != nil {
			return e, pgError(err)
		}
		if !visible {
			return e, api.ErrInvalid
		}
	} else if e.Modality == api.Summary && s.LatestSummaryEventID != "" {
		err = tx.QueryRowContext(ctx, "SELECT covered_through_seq_no FROM session_events WHERE session_id=$1 AND id=$2", s.ID, s.LatestSummaryEventID).Scan(&previous)
		if err != nil {
			return e, pgError(err)
		}
	}
	e, err = contracts.PrepareEvent(s, e, expected, previous)
	if err != nil {
		return e, err
	}
	if s.ActiveHeadSeqNo != nil {
		if err = sealRewoundTail(ctx, tx, s); err != nil {
			return e, pgError(err)
		}
	}
	if len(e.Media) > 0 {
		b, err := json.Marshal(e.Media)
		if err != nil {
			return e, err
		}
		media = string(b)
	}
	if e.CoveredThrough > 0 {
		coverage = e.CoveredThrough
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO session_events
		(id,session_id,seq_no,modality,role,text_content,media_attachments,tool_payload,input_tokens,output_tokens,cached_prompt_tokens,call_id,call_turn_id,covered_through_seq_no,call_metadata,subtype,external_message_id,participant,bot_hop_count)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`, e.ID, s.ID, e.Seq, e.Modality, e.Role, e.Text,
		media, tool, e.InputTokens, e.OutputTokens, e.CachedPromptTokens, call, turn, coverage, callTimingJSON(e.Call), e.Subtype, nilID(e.ExternalMessageID), participantJSON(e.Participant), e.BotHopCount)
	if err != nil {
		return e, pgError(err)
	}
	summary := s.LatestSummaryEventID
	if e.Modality == api.Summary {
		summary = e.ID
	}
	_, err = tx.ExecContext(ctx, "UPDATE sessions SET last_seq_no=$2,latest_summary_event_id=$3 WHERE id=$1", s.ID, e.Seq, nilID(summary))
	if err != nil {
		return e, pgError(err)
	}
	return e, nil
}

func scanEventColumns(row scanner, s harness.Session, withOrigin bool) (harness.SessionEvent, error) {
	e := harness.SessionEvent{Owner: s.Owner, DotID: s.DotID, SessionID: s.ID}
	var media, tool, timing, participant []byte
	var call, turn sql.NullString
	fields := []any{&e.ID, &e.Seq, &e.Modality, &e.Role, &e.Text, &media, &tool, &e.InputTokens, &e.OutputTokens, &e.CachedPromptTokens, &call, &turn, &e.CoveredThrough, &timing}
	fields = append(fields, &e.Subtype, &e.ExternalMessageID, &participant, &e.BotHopCount)
	if withOrigin {
		fields = append(fields, &e.SourceSessionID)
	}
	err := row.Scan(fields...)
	if err != nil {
		return e, pgError(err)
	}
	if e.SourceSessionID == s.ID {
		e.SourceSessionID = ""
	}
	if len(media) > 0 {
		if err = json.Unmarshal(media, &e.Media); err != nil {
			return e, err
		}
	}
	if len(participant) != 0 {
		if err := json.Unmarshal(participant, &e.Participant); err != nil {
			return e, err
		}
	}
	e.Tool = tool
	if call.Valid {
		e.Call = &harness.CallTurn{CallID: call.String, TurnID: turn.String}
		if len(timing) > 0 {
			var t callTiming
			// Older installations could store arbitrary JSON in call_metadata.
			if json.Unmarshal(timing, &t) == nil && t.TTFAMs != nil && *t.TTFAMs >= 0 {
				e.Call.TTFAMs = t.TTFAMs
			}
		}
	}
	return e, nil
}
