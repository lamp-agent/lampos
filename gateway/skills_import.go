package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/faultwire"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/pkg/compliance"
)

type skillImportRequest struct {
	Name      string `json:"name"`
	Content   string `json:"content"`
	Overwrite bool   `json:"overwrite"`
}

type skillImportReceipt struct {
	Name         string   `json:"name"`
	Description  string   `json:"description"`
	Tools        []string `json:"tools"`
	Sandbox      string   `json:"sandbox"`
	Version      string   `json:"version,omitempty"`
	Status       string   `json:"status"`
	BundleDigest string   `json:"bundle_digest,omitempty"`
}

func importReceipt(doc skills.ImportedSkill, status string) *skillImportReceipt {
	tools := doc.Tools
	if tools == nil {
		tools = []string{}
	}
	return &skillImportReceipt{Name: doc.Name, Description: doc.Description, Tools: tools, Sandbox: doc.Sandbox, Version: doc.Version, Status: status}
}

func (s *service) listImportedSkillsHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	if _, business := appCaller(r.Context()); business || strings.HasPrefix(owner.TenantID, "app.") {
		fail(w, api.ErrForbidden)
		return
	}
	if r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	ctx := r.Context()
	if deadline := authorizationDeadline(ctx); !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	out, err := s.agentControl(ctx, agentRequest{Owner: owner, Action: "skills.list"})
	if err != nil {
		workbenchError(w, err)
		return
	}
	items := out.ImportedList
	if items == nil {
		items = []*skillImportReceipt{}
	}
	writeJSON(w, http.StatusOK, map[string][]*skillImportReceipt{"items": items})
}

func (s *service) importSkillHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "no-store")
	if _, business := appCaller(r.Context()); business || strings.HasPrefix(owner.TenantID, "app.") {
		fail(w, api.ErrForbidden)
		return
	}
	preview := r.URL.RawQuery == "preview=true"
	if r.URL.RawQuery != "" && !preview && r.URL.RawQuery != "preview=false" {
		fail(w, api.ErrInvalid)
		return
	}
	// A single ASCII byte can occupy six bytes as a JSON Unicode escape.
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 6*skills.MaxSkillMDSize+1024))
	var req skillImportRequest
	if err != nil || !utf8.Valid(raw) || decodeCallJSON(bytes.NewReader(raw), &req) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	doc, err := skills.ParseAndNormalizeSkillMD(req.Name, req.Content)
	if err != nil {
		faultwire.WriteHTTP(w, http.StatusBadRequest, faultwire.Envelope{
			Category: faultwire.ClientInvalid, Code: "invalid_skill_markdown", Field: "content",
			Message: strings.TrimPrefix(err.Error(), api.ErrInvalid.Error()+": "),
		})
		return
	}
	if preview {
		writeJSON(w, http.StatusOK, importReceipt(doc, "preview"))
		return
	}
	ctx := r.Context()
	if deadline := authorizationDeadline(ctx); !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	out, err := s.agentControl(ctx, agentRequest{Owner: owner, Action: "skills.import", Import: &req})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if out.Imported == nil {
		workbenchError(w, errWorkbenchUnavailable)
		return
	}
	writeJSON(w, http.StatusCreated, out.Imported)
}

func (s *service) registerImportedSkill(ctx context.Context, owner api.Scope, req skillImportRequest) (*skillImportReceipt, error) {
	doc, err := skills.ParseAndNormalizeSkillMD(req.Name, req.Content)
	if err != nil {
		return nil, api.ErrInvalid
	}
	digest, err := doc.BundleDigest(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.saveImportedSkill(ctx, owner, doc, digest, req.Overwrite); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, api.ErrConflict
		}
		return nil, err
	}
	receipt := importReceipt(doc, "imported")
	receipt.BundleDigest = digest
	return receipt, nil
}

// Keep owner imports separate from discovery of deployment-wide skills.
func (c Config) importedSkillDir() string {
	if c.SkillsDir == "" && c.Storage.Driver == "postgres" && c.Objects.Endpoint == "" && c.MediaDir != "" {
		return filepath.Join(c.MediaDir, "skills")
	}
	return c.SkillsDir
}

func (s *service) saveImportedSkill(ctx context.Context, owner api.Scope, doc skills.ImportedSkill, digest string, overwrite bool) error {
	if s.config.Storage.Driver != "postgres" {
		return s.importedSkills.save(ctx, owner, doc, digest, overwrite)
	}
	if s.db == nil || (s.importedSkills.objects == nil && s.importedSkills.dir == "") {
		return errWorkbenchUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := compliance.LockActiveOwner(ctx, tx, owner); err != nil {
		return err
	}
	if err := s.importedSkills.save(ctx, owner, doc, digest, overwrite); err != nil {
		return err
	}
	return tx.Commit()
}
