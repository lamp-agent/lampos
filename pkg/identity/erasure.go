package identity

import (
	"bytes"
	"encoding/json"
	"regexp"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const erasureReceiptType = "lamp-erasure-complete+jws"

var receiptJobID = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

// ErasureReceipt is a durable completion attestation, never a bearer credential.
// The random job UUID is the only reference. Owner and target data stay out.
type ErasureReceipt struct {
	Version     int       `json:"version"`
	JobID       string    `json:"job_id"`
	CompletedAt time.Time `json:"completed_at"`
}

func (r ErasureReceipt) valid() bool {
	return r.Version == 1 && receiptJobID.MatchString(r.JobID) && r.JobID != "00000000-0000-0000-0000-000000000000" &&
		r.CompletedAt.Unix() > 0 && r.CompletedAt == r.CompletedAt.UTC().Truncate(time.Second)
}

func (a *Authority) SignErasureReceipt(jobID string, completedAt time.Time) (string, error) {
	if a == nil || a.role != Scheduler {
		return "", api.ErrForbidden
	}
	r := ErasureReceipt{Version: 1, JobID: jobID, CompletedAt: completedAt.UTC().Truncate(time.Second)}
	if !r.valid() {
		return "", api.ErrInvalid
	}
	return a.signPayload(erasureReceiptType, r)
}

// VerifyErasureReceipt accepts historical evidence while its scheduler key is
// pinned. An offline auditor can load a separate archived public JWKS.
func (a *Authority) VerifyErasureReceipt(raw string) (ErasureReceipt, error) {
	body, issuer, err := a.verifyPayload(raw, erasureReceiptType)
	if err != nil {
		return ErasureReceipt{}, err
	}
	var r ErasureReceipt
	if issuer != service(Scheduler) || json.Unmarshal(body, &r) != nil || !r.valid() {
		return ErasureReceipt{}, api.ErrForbidden
	}
	// Require the exact evidence schema, including no duplicate or extra fields.
	canonical, err := json.Marshal(r)
	if err != nil || !bytes.Equal(body, canonical) {
		return ErasureReceipt{}, api.ErrForbidden
	}
	return r, nil
}

func (v *WorkloadVerifier) VerifyErasureReceipt(raw string) (ErasureReceipt, error) {
	if v == nil {
		return ErasureReceipt{}, api.ErrForbidden
	}
	return v.authority.VerifyErasureReceipt(raw)
}
