package authn

import "testing"

func TestOrganizationRoleRankAndConfiguration(t *testing.T) {
	for rank, role := range []string{"OWNER", "viewer", "member", "admin", "owner"} {
		if actual := orgRoleRank(role); actual != rank {
			t.Errorf("%q rank = %d, want %d", role, actual, rank)
		}
	}
	cfg := OrganizationRBACConfig{Enabled: true}
	if cfg.Validate("memory") == nil {
		t.Fatal("organization RBAC enabled without PostgreSQL")
	}
	cfg.Bootstrap = []OrganizationBootstrap{{TenantID: "tenant", UserID: "first"}, {TenantID: "tenant", UserID: "second"}}
	if cfg.Validate("postgres") == nil {
		t.Fatal("multiple first owners accepted for one tenant")
	}
	cfg.Bootstrap = cfg.Bootstrap[:1]
	if err := cfg.Validate("postgres"); err != nil {
		t.Fatal(err)
	}
}
