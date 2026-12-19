package authn

import (
	"context"
	"database/sql"
	"errors"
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

func (c OrganizationRBACConfig) Validate(driver string) error {
	if !c.Enabled && len(c.Bootstrap) != 0 || c.Enabled && driver != "postgres" {
		return errors.New("organization_rbac requires PostgreSQL and explicit enablement")
	}
	seen := make(map[string]bool, len(c.Bootstrap))
	for _, p := range c.Bootstrap {
		o := api.Scope{TenantID: p.TenantID, UserID: p.UserID}
		if !validOrgID(p.TenantID) || !validOrgSubject(p.UserID) || !LiveTicketOwner(o) || seen[p.TenantID] {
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
	return utf8.ValidString(id) && ValidLoginID(id, 1020) && utf8.RuneCountInString(id) <= 255 && !traffic.Reserved(id)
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

type OrganizationMember struct {
	UserID    string    `json:"user_id"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type OrganizationRequest struct {
	Owner                                 api.Scope
	Action, ID, UserID, Role, Name, After string
	Limit                                 int
}

type OrganizationReply struct {
	Organization *organization        `json:"organization,omitempty"`
	Members      []OrganizationMember `json:"members,omitempty"`
	Member       *OrganizationMember  `json:"member,omitempty"`
	Next         string               `json:"next_cursor,omitempty"`
	Profile      *harness.Session     `json:"profile,omitempty"`
	Bound        bool                 `json:"bound,omitempty"`
}

// Organizations reads the current membership locally on the Runtime or
// delegates the check to that same authority from a split gateway.
type Organizations struct {
	Config  OrganizationRBACConfig
	DB      *sql.DB
	Profile func(context.Context, api.Scope) (harness.Session, error)
	Remote  func(context.Context, OrganizationRequest) (OrganizationReply, error)
}

// Use the authenticated tenant for every check. Organization IDs from paths
// cannot switch the principal's tenant or open its sessions.
func (s Organizations) Guard(ctx context.Context, owner api.Scope, minimum string) error {
	_, err := s.Check(ctx, owner, minimum)
	return err
}

func (s Organizations) Check(ctx context.Context, owner api.Scope, minimum string) (bool, error) {
	if !s.Config.Enabled || strings.HasPrefix(owner.TenantID, "app.") {
		return false, nil
	}
	out, err := s.Control(ctx, OrganizationRequest{Owner: owner, Action: "guard", Role: minimum})
	return out.Bound, err
}

func (s Organizations) GuardControl(ctx context.Context, owner api.Scope, method string) error {
	switch method {
	case "GetSession", "ListTasks", "History", "Recall":
		return s.Guard(ctx, owner, "viewer")
	case "Bootstrap", "BeginComputerMutation", "ComputerSession", "CreateTask", "RenameTask", "ArchiveTask", "Spawn":
		return s.Guard(ctx, owner, "member")
	default:
		// A mutation admitted while the role was valid must still be released.
		return nil
	}
}

func (s Organizations) WatchCall(ctx context.Context, cancel context.CancelFunc, owner api.Scope) func() {
	if !s.Config.Enabled {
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
				if s.Guard(ctx, owner, "member") != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (s Organizations) Serve(h HTTP, w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	q := OrganizationRequest{Owner: owner, Action: action, ID: r.PathValue("org_id"), UserID: r.PathValue("user_id")}
	if action != "members" && r.URL.RawQuery != "" {
		h.Fail(w, api.ErrInvalid)
		return
	}
	switch action {
	case "create":
		var req struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if h.Decode(http.MaxBytesReader(w, r.Body, 4096), &req) != nil {
			h.Fail(w, api.ErrInvalid)
			return
		}
		q.ID, q.Name = req.ID, req.Name
	case "members":
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			h.Fail(w, api.ErrInvalid)
			return
		}
		q.Limit = 100
		for k, values := range query {
			if len(values) != 1 || k != "limit" && k != "after" {
				h.Fail(w, api.ErrInvalid)
				return
			}
			if k == "after" {
				q.After = values[0]
			} else {
				q.Limit, err = strconv.Atoi(values[0])
			}
		}
		if err != nil {
			h.Fail(w, api.ErrInvalid)
			return
		}
	case "put":
		var req struct {
			Role string `json:"role"`
		}
		if h.Decode(http.MaxBytesReader(w, r.Body, 4096), &req) != nil {
			h.Fail(w, api.ErrInvalid)
			return
		}
		q.Role = req.Role
	}
	var out OrganizationReply
	enabled := s.Config.Enabled
	if enabled || action != "list" {
		var err error
		out, err = s.Control(r.Context(), q)
		if err != nil {
			h.WorkbenchError(w, err)
			return
		}
	}
	switch action {
	case "list":
		items := []organization{}
		if out.Organization != nil {
			items = append(items, *out.Organization)
		}
		h.WriteJSON(w, http.StatusOK, map[string]any{"enabled": enabled, "items": items})
	case "create":
		h.WriteJSON(w, http.StatusCreated, out.Organization)
	case "members":
		if out.Members == nil {
			out.Members = []OrganizationMember{}
		}
		h.WriteJSON(w, http.StatusOK, struct {
			Items []OrganizationMember `json:"items"`
			Next  string               `json:"next_cursor,omitempty"`
		}{out.Members, out.Next})
	case "put":
		h.WriteJSON(w, http.StatusOK, out.Member)
	case "delete":
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s Organizations) Control(ctx context.Context, q OrganizationRequest) (OrganizationReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if s.DB != nil {
		return s.Local(ctx, q)
	}
	if s.Remote == nil {
		return OrganizationReply{}, api.ErrUnavailable
	}
	return s.Remote(ctx, q)
}

func (s Organizations) Local(ctx context.Context, q OrganizationRequest) (OrganizationReply, error) {
	var out OrganizationReply
	if !s.Config.Enabled || s.DB == nil {
		return out, api.ErrUnavailable
	}
	if !LiveTicketOwner(q.Owner) || strings.HasPrefix(q.Owner.TenantID, "app.") {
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
			if s.Profile == nil {
				return out, api.ErrUnavailable
			}
			session, err := s.Profile(ctx, q.Owner)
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
		if !utf8.ValidString(q.Name) || !ValidLoginID(q.Name, 200) {
			return out, api.ErrInvalid
		}
		for _, p := range s.Config.Bootstrap {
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

func (s Organizations) lookupOrganization(ctx context.Context, owner api.Scope) (organization, error) {
	var org organization
	err := s.DB.QueryRowContext(ctx, `SELECT o.id,o.name,o.status,o.created_at,COALESCE(m.role,'')
		FROM organizations o
		LEFT JOIN users u ON `+sameOrgTenant+` AND u.subject=$2 AND NOT u.erasing
		LEFT JOIN org_memberships m ON m.org_id=o.id AND m.user_id=u.id
		WHERE o.id=$1`, owner.TenantID, owner.UserID).Scan(&org.ID, &org.Name, &org.Status, &org.CreatedAt, &org.Role)
	return org, err
}

func (s Organizations) createOrganization(ctx context.Context, owner api.Scope, name string) (organization, error) {
	org := organization{ID: owner.TenantID, Name: name, Status: "ACTIVE", Role: "owner"}
	tx, err := s.DB.BeginTx(ctx, nil)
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

func (s Organizations) listOrganizationMembers(ctx context.Context, q OrganizationRequest) (OrganizationReply, error) {
	var out OrganizationReply
	// A repeatable read keeps the caller's membership and the roster in the
	// same snapshot if a concurrent administrator changes either.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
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
		var member OrganizationMember
		if err := rows.Scan(&member.UserID, &member.Role, &member.CreatedAt, &member.UpdatedAt); err != nil {
			return out, err
		}
		out.Members = append(out.Members, member)
	}
	return out, rows.Err()
}

func (s Organizations) changeOrganizationMember(ctx context.Context, q OrganizationRequest) (OrganizationReply, error) {
	var out OrganizationReply
	tx, err := s.DB.BeginTx(ctx, nil)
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
	member := OrganizationMember{UserID: q.UserID}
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
