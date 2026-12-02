package security

import (
	"testing"
)

func TestRBACBuiltinRoles(t *testing.T) {
	e := NewRBACEngine()
	roles := e.ListRoles()
	if len(roles) != 5 {
		t.Errorf("expected 5 built-in roles, got %d", len(roles))
	}
}

func TestRBACAssignRole(t *testing.T) {
	e := NewRBACEngine()
	err := e.AssignRole("identity-1", "admin")
	if err != nil {
		t.Fatalf("AssignRole: %v", err)
	}

	roles := e.RolesFor("identity-1")
	if len(roles) != 1 || roles[0] != "admin" {
		t.Errorf("expected [admin], got %v", roles)
	}
}

func TestRBACRevokeRole(t *testing.T) {
	e := NewRBACEngine()
	e.AssignRole("identity-1", "admin")
	err := e.RevokeRole("identity-1", "admin")
	if err != nil {
		t.Fatalf("RevokeRole: %v", err)
	}

	roles := e.RolesFor("identity-1")
	if len(roles) != 0 {
		t.Errorf("expected empty roles, got %v", roles)
	}
}

func TestRBACHasPermissionAdmin(t *testing.T) {
	e := NewRBACEngine()
	e.AssignRole("identity-1", "admin")

	if !e.HasPermission("identity-1", ActionAdminister, Resource("*")) {
		t.Error("expected admin to have administer permission")
	}
	if !e.HasPermission("identity-1", ActionRead, Resource("anything")) {
		t.Error("expected admin to have read on anything")
	}
}

func TestRBACHasPermissionNone(t *testing.T) {
	e := NewRBACEngine()

	if e.HasPermission("unknown", ActionRead, Resource("anything")) {
		t.Error("expected no permission for unassigned identity")
	}
}

func TestRBACHasPermissionObserver(t *testing.T) {
	e := NewRBACEngine()
	e.AssignRole("identity-1", "observer")

	if !e.HasPermission("identity-1", ActionRead, Resource("anything")) {
		t.Error("expected observer to read anything")
	}
	if e.HasPermission("identity-1", ActionDelete, Resource("anything")) {
		t.Error("expected observer NOT to delete")
	}
}

func TestRBACRegisterCustomRole(t *testing.T) {
	e := NewRBACEngine()
	custom := &Role{
		ID:   "custom-reader",
		Name: "Custom Reader",
		Permissions: []Permission{
			{Action: ActionRead, Resource: Resource("logs")},
		},
	}
	err := e.RegisterRole(custom)
	if err != nil {
		t.Fatalf("RegisterRole: %v", err)
	}

	e.AssignRole("identity-1", "custom-reader")
	if !e.HasPermission("identity-1", ActionRead, Resource("logs")) {
		t.Error("expected read on logs")
	}
	if e.HasPermission("identity-1", ActionRead, Resource("secrets")) {
		t.Error("expected no read on secrets")
	}
}

func TestABACEval(t *testing.T) {
	e := NewABACEngine()

	perm := Permission{
		Action:   ActionRead,
		Resource: Resource("logs"),
		Conditions: []Condition{
			{Attribute: "region", Operator: "eq", Value: "us-east"},
		},
	}

	// Match
	ctx := ABACContext{
		Attrs: map[string]string{"region": "us-east"},
	}
	if !e.Eval(perm, ctx) {
		t.Error("expected ABAC eval to pass")
	}

	// No match
	ctx2 := ABACContext{
		Attrs: map[string]string{"region": "eu-west"},
	}
	if e.Eval(perm, ctx2) {
		t.Error("expected ABAC eval to fail")
	}
}

func TestABACEvalNoConditions(t *testing.T) {
	e := NewABACEngine()
	perm := Permission{Action: ActionRead, Resource: Resource("logs")}

	if !e.Eval(perm, ABACContext{}) {
		t.Error("expected no-conditions to always pass ABAC")
	}
}

func TestAccessControllerCheck(t *testing.T) {
	rbac := NewRBACEngine()
	abac := NewABACEngine()
	ac := NewAccessController(rbac, abac)

	rbac.AssignRole("identity-1", "observer")

	err := ac.CheckAccess("identity-1", ActionRead, Resource("logs"), nil)
	if err != nil {
		t.Errorf("expected allow, got: %v", err)
	}

	err = ac.CheckAccess("identity-1", ActionDelete, Resource("logs"), nil)
	if err == nil {
		t.Error("expected deny for delete by observer")
	}
}

func TestRoleClone(t *testing.T) {
	clone := RoleObserver.Clone()
	if clone.ID != RoleObserver.ID {
		t.Errorf("expected ID %s, got %s", RoleObserver.ID, clone.ID)
	}
	if len(clone.Permissions) != len(RoleObserver.Permissions) {
		t.Errorf("expected %d permissions, got %d", len(RoleObserver.Permissions), len(clone.Permissions))
	}
}

func TestRoleHasPermission(t *testing.T) {
	if !RoleAdmin.HasPermission(ActionAdminister, Resource("*")) {
		t.Error("admin should have administer on *")
	}
	if RoleNone.HasPermission(ActionRead, Resource("*")) {
		t.Error("none should have no permissions")
	}
}
