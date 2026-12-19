package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) CheckTimelinePoint(ctx context.Context, o api.Scope, id string, seq uint64, redo bool) error {
	if o.Validate() != nil || !contracts.ValidID(id) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, "")
	if err != nil {
		return err
	}
	if !contracts.TimelineEligible(s) {
		return api.ErrForbidden
	}
	return pgTimelinePoint(ctx, tx, s, seq, redo)
}

// Convert timeline query placeholders to numbered PostgreSQL parameters.
func bindTimelineQuery(src string) string {
	var b strings.Builder
	n := 0
	for _, ch := range src {
		if ch != '?' && ch != '@' {
			b.WriteRune(ch)
			continue
		}
		n++
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(n))
	}
	return b.String()
}

func timelineWriteAllowed(ctx context.Context, tx *sql.Tx, sessionID string) error {
	var pending bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM session_timeline_operations WHERE (session_id=$1 OR target_child_session_id=$2) AND state='PENDING')", sessionID, sessionID).Scan(&pending)
	if err != nil {
		return pgError(err)
	}
	if pending {
		return api.ErrConflict
	}
	return nil
}

// Serialize reservations with caller-selected session IDs of the same owner.
// The destination session may not exist until the FORKED operation stage.
func reserveSessionID(ctx context.Context, tx *sql.Tx, dotID, id string) error {
	var found int
	if err := tx.QueryRowContext(ctx, "SELECT 1 FROM dots WHERE id=$1 FOR UPDATE", dotID).Scan(&found); err != nil {
		return pgError(err)
	}
	return timelineWriteAllowed(ctx, tx, id)
}

func sealRewoundTail(ctx context.Context, tx *sql.Tx, s harness.Session) error {
	if s.ActiveHeadSeqNo == nil {
		return nil
	}
	cut := s.ActiveHead()
	if cut == s.LastSeq {
		_, err := tx.ExecContext(ctx, "UPDATE sessions SET active_head_seq_no=NULL,lineage_revision=lineage_revision+1 WHERE id=$1", s.ID)
		return err
	}
	if cut < s.LastSeq {
		if _, err := tx.ExecContext(ctx, "DELETE FROM session_event_segments WHERE view_session_id=$1 AND first_seq>$2", s.ID, cut); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE session_event_segments SET last_seq=$1 WHERE view_session_id=$2 AND last_seq>$3", cut, s.ID, cut); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO session_event_segments(dot_id,view_session_id,source_session_id,first_seq,last_seq)
 SELECT dot_id,id,id,tail_start_seq_no,$1 FROM sessions WHERE id=$2 AND tail_start_seq_no<=$3`, cut, s.ID, cut); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, "UPDATE sessions SET active_head_seq_no=NULL,tail_start_seq_no=last_seq_no+1,lineage_revision=lineage_revision+1 WHERE id=$1", s.ID)
	return err
}

func pgTimelinePoint(ctx context.Context, tx *sql.Tx, s harness.Session, seq uint64, allowRedo bool) error {
	if seq == 0 {
		return nil
	}
	if seq > s.LastSeq || (!allowRedo && seq > s.ActiveHead()) {
		return api.ErrInvalid
	}
	var present bool
	// Closed spans include inherited and local rows from previous divergences.
	const q = `SELECT EXISTS(SELECT 1 FROM session_event_segments g JOIN session_events e ON e.session_id=g.source_session_id AND e.seq_no BETWEEN g.first_seq AND g.last_seq
 WHERE g.view_session_id=@ AND e.seq_no=? UNION ALL SELECT 1 FROM sessions s JOIN session_events e ON e.session_id=s.id AND e.seq_no>=s.tail_start_seq_no WHERE s.id=@ AND e.seq_no=?)`
	if err := tx.QueryRowContext(ctx, bindTimelineQuery(q), s.ID, seq, s.ID, seq).Scan(&present); err != nil {
		return pgError(err)
	}
	if !present {
		return api.ErrInvalid
	}
	return nil
}

func (p *Postgres) currentAgent(ctx context.Context, tx *sql.Tx, s harness.Session) error {
	_, err := pgSelectAgent(ctx, tx, s.Owner, s.AgentID)
	return err
}

func (p *Postgres) idle(ctx context.Context, tx *sql.Tx, id string) error {
	var busy bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM agent_runs WHERE session_id=$1 AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))", id).Scan(&busy)
	if err != nil {
		return pgError(err)
	}
	if busy {
		return api.ErrConflict
	}
	return nil
}

func (p *Postgres) forkTx(ctx context.Context, tx *sql.Tx, src harness.Session, child string, point uint64) (harness.Session, error) {
	if !contracts.ValidID(child) || child == src.ID {
		return harness.Session{}, api.ErrInvalid
	}
	if existing, err := pgSession(ctx, tx, src.Owner, child, ""); err == nil {
		if existing.ForkedFromSessionID == src.ID && existing.ForkPointSeqNo == point {
			return existing, nil
		}
		return harness.Session{}, api.ErrConflict
	} else if !errors.Is(err, contracts.ErrNotFound) {
		return harness.Session{}, err
	}
	if err := pgTimelinePoint(ctx, tx, src, point, false); err != nil {
		return harness.Session{}, err
	}
	if err := p.currentAgent(ctx, tx, src); err != nil {
		return harness.Session{}, err
	}
	const insert = `INSERT INTO sessions(id,dot_id,kind,title,parent_session_id,spawned_from_event_id,agent_id,specialist_version,
 delegation_ceiling,forked_from_session_id,fork_point_seq_no,last_seq_no,tail_start_seq_no,lineage_revision,fork_checkpoint_no,fork_profile_kind,last_weaved_seq_no)
 SELECT $1,dot_id,'TASK_SUBSESSION',title,parent_session_id,spawned_from_event_id,agent_id,specialist_version,
 delegation_ceiling,id,$2,$2,$2::bigint+1,1,(SELECT COALESCE(MAX(receipt_no),0) FROM workspace_checkpoints),COALESCE(fork_profile_kind,kind),$2
 FROM sessions WHERE id=$3`
	if _, err := tx.ExecContext(ctx, insert, child, point, src.ID); err != nil {
		return harness.Session{}, pgError(err)
	}
	// Freeze only interval metadata. Rows remain owned by their original session.
	if _, err := tx.ExecContext(ctx, `INSERT INTO session_event_segments(dot_id,view_session_id,source_session_id,first_seq,last_seq,frozen_at)
 SELECT dot_id,$1,source_session_id,first_seq,LEAST(last_seq,$2),frozen_at FROM session_event_segments WHERE view_session_id=$3 AND first_seq<=$4`, child, point, src.ID, point); err != nil {
		return harness.Session{}, pgError(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO session_event_segments(dot_id,view_session_id,source_session_id,first_seq,last_seq)
 SELECT dot_id,$1,id,tail_start_seq_no,$2 FROM sessions WHERE id=$3 AND tail_start_seq_no<=$4`, child, point, src.ID, point); err != nil {
		return harness.Session{}, pgError(err)
	}
	return pgSession(ctx, tx, src.Owner, child, "")
}

func (p *Postgres) rewindTx(ctx context.Context, tx *sql.Tx, src harness.Session, target uint64) (harness.Session, error) {
	if err := pgTimelinePoint(ctx, tx, src, target, true); err != nil {
		return harness.Session{}, err
	}
	if src.ActiveHead() == target {
		return src, nil
	}
	var head any = target
	if target == src.LastSeq {
		head = nil
	}
	if _, err := tx.ExecContext(ctx, "UPDATE sessions SET active_head_seq_no=$1,lineage_revision=lineage_revision+1 WHERE id=$2", head, src.ID); err != nil {
		return harness.Session{}, pgError(err)
	}
	return pgSession(ctx, tx, src.Owner, src.ID, "")
}

func (p *Postgres) changeSession(ctx context.Context, o api.Scope, id, child string, point uint64) (harness.Session, error) {
	if o.Validate() != nil || !contracts.ValidID(id) {
		return harness.Session{}, api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return harness.Session{}, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, " FOR UPDATE")
	if err != nil {
		return harness.Session{}, err
	}
	if !contracts.TimelineEligible(s) {
		return harness.Session{}, api.ErrForbidden
	}
	if err = timelineWriteAllowed(ctx, tx, id); err != nil {
		return harness.Session{}, err
	}
	if err = p.idle(ctx, tx, id); err != nil {
		return harness.Session{}, err
	}
	if err = p.currentAgent(ctx, tx, s); err != nil {
		return harness.Session{}, err
	}
	if child != "" {
		if err := reserveSessionID(ctx, tx, s.DotID, child); err != nil {
			return harness.Session{}, err
		}
		s, err = p.forkTx(ctx, tx, s, child, point)
	} else {
		s, err = p.rewindTx(ctx, tx, s, point)
	}
	if err != nil {
		return harness.Session{}, err
	}
	return s, pgError(tx.Commit())
}

func (p *Postgres) ForkSession(ctx context.Context, o api.Scope, id, child string, seq uint64) (harness.Session, error) {
	if !contracts.ValidID(child) {
		return harness.Session{}, api.ErrInvalid
	}
	return p.changeSession(ctx, o, id, child, seq)
}

func (p *Postgres) RewindSession(ctx context.Context, o api.Scope, id string, seq uint64) (harness.Session, error) {
	return p.changeSession(ctx, o, id, "", seq)
}
