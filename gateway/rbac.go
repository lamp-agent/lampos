package gateway

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type OrganizationRBACConfig struct {
	Enabled   bool                    `yaml:"enabled"`
	Bootstrap []OrganizationBootstrap `yaml:"bootstrap"`
}

// OrganizationBootstrap is an explicit deployment grant to create the
// organization for an existing tenant and become its first owner.
type OrganizationBootstrap struct {
	TenantID string `yaml:"tenant_id"`
	UserID   string `yaml:"user_id"`
}

func (cfg Config) validateOrganizationRBAC() error {
	c := cfg.OrganizationRBAC
	if !c.Enabled && len(c.Bootstrap) != 0 || c.Enabled && cfg.Storage.Driver != "postgres" {
		return errors.New("organization_rbac requires PostgreSQL and explicit enablement")
	}
	seen := make(map[string]bool, len(c.Bootstrap))
	for _, p := range c.Bootstrap {
		o := api.Scope{TenantID: p.TenantID, UserID: p.UserID}
		if !validOrgID(p.TenantID) || !validOrgSubject(p.UserID) || !liveTicketOwner(o) || seen[p.TenantID] {
			return errors.New("invalid or duplicate organization bootstrap tenant")
		}
		seen[p.TenantID] = true
	}
	return nil
}

func validOrgID(id string) bool {
	return api.ValidExternalID(id) && !strings.ContainsAny(id, `/\`) &&
		id != "." && id != ".." && !strings.HasPrefix(id, "app.") && !traffic.Reserved(id)
}

func validOrgSubject(id string) bool {
	return utf8.ValidString(id) && validLoginID(id, 1020) && utf8.RuneCountInString(id) <= 255 && !traffic.Reserved(id)
}

func orgRoleRank(role string) int {
	switch role {
	case "owner":
		return 4
	case "admin":
		return 3
	case "member":
		return 2
	case "viewer":
		return 1
	default:
		return 0
	}
}

type organization struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
}

type organizationMember struct {
	UserID    string    `json:"user_id"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type organizationRequest struct {
	Owner                                 api.Scope
	Action, ID, UserID, Role, Name, After string
	Limit                                 int
}

type organizationReply struct {
	Organization *organization        `json:"organization,omitempty"`
	Members      []organizationMember `json:"members,omitempty"`
	Member       *organizationMember  `json:"member,omitempty"`
	Next         string               `json:"next_cursor,omitempty"`
	Profile      *harness.Session     `json:"profile,omitempty"`
	Bound        bool                 `json:"bound,omitempty"`
}

// Use the authenticated tenant for every check. Organization IDs from paths
// cannot switch the principal's tenant or open its sessions.
func (s *service) guardOrgRole(ctx context.Context, owner api.Scope, minimum string) error {
	_, err := s.checkOrgRole(ctx, owner, minimum)
	return err
}

func (s *service) checkOrgRole(ctx context.Context, owner api.Scope, minimum string) (bool, error) {
	if !s.config.OrganizationRBAC.Enabled || strings.HasPrefix(owner.TenantID, "app.") {
		return false, nil
	}
	out, err := s.organizationControl(ctx, organizationRequest{Owner: owner, Action: "guard", Role: minimum})
	return out.Bound, err
}

func (s *service) guardOrgControl(ctx context.Context, owner api.Scope, method string) error {
	switch method {
	case "GetSession", "ListTasks", "History", "Recall":
		return s.guardOrgRole(ctx, owner, "viewer")
	case "Bootstrap", "BeginComputerMutation", "ComputerSession", "CreateTask", "RenameTask", "ArchiveTask", "Spawn":
		return s.guardOrgRole(ctx, owner, "member")
	default:
		// A mutation admitted while the role was valid must still be released.
		return nil
	}
}

func (s *service) guardOrgRequest(r *http.Request, owner api.Scope) error {
	// Erasure has an independent same-tenant administrative grant and must
	// remain available when an organization is suspended.
	if r.Pattern == "POST "+agentAPIPrefix+"/users/{user_id}/erase" ||
		r.Pattern == "GET "+agentAPIPrefix+"/users/{user_id}/erase" ||
		r.Pattern == "POST "+agentAPIPrefix+"/apps/{app_id}/users/{user_id}/erase" ||
		r.Pattern == "GET "+agentAPIPrefix+"/apps/{app_id}/users/{user_id}/erase" {
		return nil
	}
	role := "member"
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) && r.Pattern != "GET "+mcpEndpoint {
		role = "viewer"
	}
	return s.guardOrgRole(r.Context(), owner, role)
}

func (s *service) watchCallOrg(ctx context.Context, cancel context.CancelFunc, owner api.Scope) func() {
	if !s.config.OrganizationRBAC.Enabled {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if s.guardOrgRole(ctx, owner, "member") != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (s *service) mountOrgRBAC(mux *http.ServeMux) {
	if !s.roles.Gateway {
		return
	}
	mux.HandleFunc("GET /v1/orgs", s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
		s.organizationHTTP(w, r, owner, "list")
	}))
	if !s.config.OrganizationRBAC.Enabled {
		return
	}
	for route, action := range map[string]string{
		"POST /v1/orgs":                              "create",
		"GET /v1/orgs/{org_id}/members":              "members",
		"PUT /v1/orgs/{org_id}/members/{user_id}":    "put",
		"DELETE /v1/orgs/{org_id}/members/{user_id}": "delete",
	} {
		mux.HandleFunc(route, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			s.organizationHTTP(w, r, owner, action)
		}))
	}
}

func (s *service) organizationHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	q := organizationRequest{Owner: owner, Action: action, ID: r.PathValue("org_id"), UserID: r.PathValue("user_id")}
	if action != "members" && r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	switch action {
	case "create":
		var req struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &req) != nil {
			fail(w, api.ErrInvalid)
			return
		}
		q.ID, q.Name = req.ID, req.Name
	case "members":
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			fail(w, api.ErrInvalid)
			return
		}
		q.Limit = 100
		for k, values := range query {
			if len(values) != 1 || k != "limit" && k != "after" {
				fail(w, api.ErrInvalid)
				return
			}
			if k == "after" {
				q.After = values[0]
			} else {
				q.Limit, err = strconv.Atoi(values[0])
			}
		}
		if err != nil {
			fail(w, api.ErrInvalid)
			return
		}
	case "put":
		var req struct {
			Role string `json:"role"`
		}
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &req) != nil {
			fail(w, api.ErrInvalid)
			return
		}
		q.Role = req.Role
	}
	var out organizationReply
	enabled := s.config.OrganizationRBAC.Enabled
	if enabled || action != "list" {
		var err error
		out, err = s.organizationControl(r.Context(), q)
		if err != nil {
			workbenchError(w, err)
			return
		}
	}
	switch action {
	case "list":
		items := []organization{}
		if out.Organization != nil {
			items = append(items, *out.Organization)
		}
		writeJSON(w, http.StatusOK, map[string]any{"enabled": enabled, "items": items})
	case "create":
		writeJSON(w, http.StatusCreated, out.Organization)
	case "members":
		if out.Members == nil {
			out.Members = []organizationMember{}
		}
		writeJSON(w, http.StatusOK, struct {
			Items []organizationMember `json:"items"`
			Next  string               `json:"next_cursor,omitempty"`
		}{out.Members, out.Next})
	case "put":
		writeJSON(w, http.StatusOK, out.Member)
	case "delete":
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *service) organizationControl(ctx context.Context, q organizationRequest) (organizationReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if s.db != nil {
		return s.localOrganization(ctx, q)
	}
	var reply organizationReply
	if s.brain == nil || s.brain.authority == nil {
		return reply, api.ErrUnavailable
	}
	body, err := s.brain.post(ctx, "Organization", q)
	if err != nil {
		return reply, err
	}
	defer body.Close()
	if err := decodeCallJSON(io.LimitReader(body, 2<<20), &reply); err != nil {
		return reply, api.ErrUnavailable
	}
	return reply, nil
}

func (s *service) rpcOrganization(w http.ResponseWriter, r *http.Request) {
	if s.runtimeAuthority == nil {
		callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
		return
	}
	var q organizationRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	out, err := s.localOrganization(ctx, q)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *service) localOrganization(ctx context.Context, q organizationRequest) (organizationReply, error) {
	var out organizationReply
	if !s.config.OrganizationRBAC.Enabled || s.db == nil {
		return out, api.ErrUnavailable
	}
	if !liveTicketOwner(q.Owner) || strings.HasPrefix(q.Owner.TenantID, "app.") {
		return out, api.ErrForbidden
	}
	switch q.Action {
	case "guard", "list", "profile":
		if q.Action == "guard" && orgRoleRank(q.Role) == 0 {
			return out, api.ErrInvalid
		}
		org, err := s.lookupOrganization(ctx, q.Owner)
		if errors.Is(err, sql.ErrNoRows) {
			// Tenants without an organization retain the legacy access path.
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if org.Status != "ACTIVE" || org.Role == "" || orgRoleRank(org.Role) < orgRoleRank(q.Role) {
			return out, api.ErrForbidden
		}
		out.Bound = true
		if q.Action == "profile" {
			if s.agents == nil || s.repo == nil {
				return out, api.ErrUnavailable
			}
			snap, err := s.agents.Resolve(ctx, q.Owner, harness.DefaultAgentID, 0)
			if err != nil {
				return out, err
			}
			session, err := s.repo.Get(ctx, q.Owner, snap.Binding.PrimarySessionID)
			if err != nil {
				return out, err
			}
			out.Profile = &session
		} else if q.Action == "list" {
			out.Organization = &org
		}
		return out, nil
	case "create", "members", "put", "delete":
		if !validOrgID(q.ID) {
			return out, api.ErrInvalid
		}
		if q.ID != q.Owner.TenantID {
			return out, api.ErrForbidden
		}
	default:
		return out, api.ErrInvalid
	}
	if q.Action == "create" {
		if !utf8.ValidString(q.Name) || !validLoginID(q.Name, 200) {
			return out, api.ErrInvalid
		}
		for _, p := range s.config.OrganizationRBAC.Bootstrap {
			if p.TenantID == q.Owner.TenantID && p.UserID == q.Owner.UserID {
				if err := defcon.CheckWrite(); err != nil {
					return out, err
				}
				org, err := s.createOrganization(ctx, q.Owner, q.Name)
				out.Organization = &org
				return out, err
			}
		}
		return out, api.ErrForbidden
	}
	if q.Action == "members" {
		if q.Limit < 1 || q.Limit > 200 || q.After != "" && !validOrgSubject(q.After) {
			return out, api.ErrInvalid
		}
		return s.listOrganizationMembers(ctx, q)
	}
	if !validOrgSubject(q.UserID) || q.Action == "put" && orgRoleRank(q.Role) == 0 {
		return out, api.ErrInvalid
	}
	if err := defcon.CheckWrite(); err != nil {
		return out, err
	}
	return s.changeOrganizationMember(ctx, q)
}

const sameOrgTenant = "u.tenant_id=sha256(convert_to(o.id,'UTF8'))"

func (s *service) lookupOrganization(ctx context.Context, owner api.Scope) (organization, error) {
	var org organization
	err := s.db.QueryRowContext(ctx, `SELECT o.id,o.name,o.status,o.created_at,COALESCE(m.role,'')
		FROM organizations o
		LEFT JOIN users u ON `+sameOrgTenant+` AND u.subject=$2 AND NOT u.erasing
		LEFT JOIN org_memberships m ON m.org_id=o.id AND m.user_id=u.id
		WHERE o.id=$1`, owner.TenantID, owner.UserID).Scan(&org.ID, &org.Name, &org.Status, &org.CreatedAt, &org.Role)
	return org, err
}

func (s *service) createOrganization(ctx context.Context, owner api.Scope, name string) (organization, error) {
	org := organization{ID: owner.TenantID, Name: name, Status: "ACTIVE", Role: "owner"}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return org, err
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `INSERT INTO organizations(id,name) VALUES($1,$2)
		ON CONFLICT(id) DO NOTHING RETURNING created_at`, org.ID, org.Name).Scan(&org.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return org, api.ErrConflict
	}
	if err != nil {
		return org, err
	}
	if _, _, err := store.EnsurePostgresDotTx(ctx, tx, owner); err != nil {
		return org, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO org_memberships(org_id,user_id,role)
		SELECT o.id,u.id,'owner' FROM organizations o JOIN users u ON `+sameOrgTenant+`
		WHERE o.id=$1 AND u.subject=$2 AND NOT u.erasing`, owner.TenantID, owner.UserID)
	if err != nil {
		return org, err
	}
	return org, tx.Commit()
}

func (s *service) listOrganizationMembers(ctx context.Context, q organizationRequest) (organizationReply, error) {
	var out organizationReply
	// A repeatable read keeps the caller's membership and the roster in the
	// same snapshot if a concurrent administrator changes either.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var allowed bool
	err = tx.QueryRowContext(ctx, `SELECT true FROM organizations o JOIN users u ON `+sameOrgTenant+`
		JOIN org_memberships m ON m.org_id=o.id AND m.user_id=u.id
		WHERE o.id=$1 AND u.subject=$2 AND o.status='ACTIVE' AND NOT u.erasing`, q.ID, q.Owner.UserID).Scan(&allowed)
	if errors.Is(err, sql.ErrNoRows) {
		return out, api.ErrForbidden
	}
	if err != nil {
		return out, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT u.subject,m.role,m.created_at,m.updated_at FROM organizations o
		JOIN org_memberships m ON m.org_id=o.id JOIN users u ON u.id=m.user_id AND `+sameOrgTenant+`
		WHERE o.id=$1 AND u.subject>$2 AND NOT u.erasing ORDER BY u.subject LIMIT $3`, q.ID, q.After, q.Limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(out.Members) == q.Limit {
			out.Next = out.Members[len(out.Members)-1].UserID
			break
		}
		var member organizationMember
		if err := rows.Scan(&member.UserID, &member.Role, &member.CreatedAt, &member.UpdatedAt); err != nil {
			return out, err
		}
		out.Members = append(out.Members, member)
	}
	return out, rows.Err()
}

func (s *service) changeOrganizationMember(ctx context.Context, q organizationRequest) (organizationReply, error) {
	var out organizationReply
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	// Serialize all role changes on the organization row, then acquire user
	// key-share locks to order admission relative to the erasure fence.
	var status string
	err = tx.QueryRowContext(ctx, "SELECT status FROM organizations WHERE id=$1 FOR UPDATE", q.ID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) || err == nil && status != "ACTIVE" {
		return out, api.ErrForbidden
	}
	if err != nil {
		return out, err
	}
	var actor string
	err = tx.QueryRowContext(ctx, `SELECT m.role FROM organizations o JOIN users u ON `+sameOrgTenant+`
		JOIN org_memberships m ON m.org_id=o.id AND m.user_id=u.id
		WHERE o.id=$1 AND u.subject=$2 AND NOT u.erasing FOR KEY SHARE OF u`, q.ID, q.Owner.UserID).Scan(&actor)
	if errors.Is(err, sql.ErrNoRows) || err == nil && orgRoleRank(actor) < orgRoleRank("admin") {
		return out, api.ErrForbidden
	}
	if err != nil {
		return out, err
	}
	var storedUser, prior string
	err = tx.QueryRowContext(ctx, `SELECT u.id,COALESCE(m.role,'') FROM organizations o JOIN users u ON `+sameOrgTenant+`
		LEFT JOIN org_memberships m ON m.org_id=o.id AND m.user_id=u.id
		WHERE o.id=$1 AND u.subject=$2 AND NOT u.erasing FOR KEY SHARE OF u`, q.ID, q.UserID).Scan(&storedUser, &prior)
	if errors.Is(err, sql.ErrNoRows) {
		return out, api.ErrForbidden
	}
	if err != nil {
		return out, err
	}
	if actor != "owner" && (prior == "owner" || q.Role == "owner") {
		return out, api.ErrForbidden
	}
	if prior == "owner" && (q.Action == "delete" || q.Role != "owner") {
		var another bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM organizations o JOIN org_memberships m ON m.org_id=o.id
			JOIN users u ON u.id=m.user_id AND `+sameOrgTenant+`
			WHERE o.id=$1 AND m.role='owner' AND m.user_id<>$2::uuid AND NOT u.erasing FOR KEY SHARE OF u)`, q.ID, storedUser).Scan(&another)
		if err != nil {
			return out, err
		}
		if !another {
			return out, api.ErrConflict
		}
	}
	if q.Action == "delete" {
		if _, err := tx.ExecContext(ctx, "DELETE FROM org_memberships WHERE org_id=$1 AND user_id=$2::uuid", q.ID, storedUser); err != nil {
			return out, err
		}
		return out, tx.Commit()
	}
	member := organizationMember{UserID: q.UserID}
	err = tx.QueryRowContext(ctx, `INSERT INTO org_memberships(org_id,user_id,role) VALUES($1,$2::uuid,$3)
		ON CONFLICT(org_id,user_id) DO UPDATE SET role=EXCLUDED.role,
		updated_at=CASE WHEN org_memberships.role=EXCLUDED.role THEN org_memberships.updated_at ELSE clock_timestamp() END
		RETURNING role,created_at,updated_at`, q.ID, storedUser, q.Role).Scan(&member.Role, &member.CreatedAt, &member.UpdatedAt)
	if err != nil {
		return out, err
	}
	out.Member = &member
	return out, tx.Commit()
}
