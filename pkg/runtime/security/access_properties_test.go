package security

import (
	"fmt"
	"testing"
)

func TestAccessControllerAssignedGrantMatrix(t *testing.T) {
	for _, resource := range []Resource{"logs", "*"} {
		for _, inherited := range []bool{false, true} {
			for _, action := range []Action{ActionRead, ActionAdminister} {
				if action == ActionAdminister && resource != "*" {
					continue
				}
				t.Run(fmt.Sprintf("resource=%s/inherited=%t/action=%s", resource, inherited, action), func(t *testing.T) {
					rbac := NewRBACEngine()
					ac := NewAccessController(rbac, NewABACEngine())
					role := &Role{ID: "restricted", Permissions: []Permission{{Action: action, Resource: resource, Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "us-east"}}}}}
					if err := rbac.RegisterRole(role); err != nil {
						t.Fatal(err)
					}
					assigned := role.ID
					if inherited {
						if err := rbac.RegisterRole(&Role{ID: "child", Parents: []RoleID{role.ID}}); err != nil {
							t.Fatal(err)
						}
						assigned = "child"
					}
					if err := rbac.AssignRole("subject", assigned); err != nil {
						t.Fatal(err)
					}
					for _, attrs := range []map[string]string{nil, {}, {"region": "eu-west"}, {"other": "us-east"}} {
						if err := ac.CheckAccess("subject", ActionRead, "logs", attrs); err == nil {
							t.Fatal("missing or mismatched attributes bypassed assigned grant conditions")
						}
					}
					if err := ac.CheckAccess("subject", ActionRead, "logs", map[string]string{"region": "us-east"}); err != nil {
						t.Fatal(err)
					}
					if err := ac.CheckAccess("unassigned", ActionRead, "logs", map[string]string{"region": "us-east"}); err == nil {
						t.Fatal("unassigned role granted access")
					}
				})
			}
		}
	}
}

func TestAccessControllerUsesAlternativeAssignedGrants(t *testing.T) {
	rbac := NewRBACEngine()
	ac := NewAccessController(rbac, NewABACEngine())
	for _, region := range []string{"us-east", "eu-west"} {
		role := &Role{ID: RoleID(region), Permissions: []Permission{{Action: ActionRead, Resource: "logs", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: region}}}}}
		if err := rbac.RegisterRole(role); err != nil {
			t.Fatal(err)
		}
		if err := rbac.AssignRole("subject", role.ID); err != nil {
			t.Fatal(err)
		}
	}
	if err := rbac.RegisterRole(&Role{ID: "unassigned-denial", Permissions: []Permission{{Action: ActionRead, Resource: "logs", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "nowhere"}}}}}); err != nil {
		t.Fatal(err)
	}
	for _, region := range []string{"us-east", "eu-west"} {
		if err := ac.CheckAccess("subject", ActionRead, "logs", map[string]string{"region": region}); err != nil {
			t.Fatalf("valid alternative assigned grant was vetoed: %v", err)
		}
	}
	if err := ac.CheckAccess("subject", ActionRead, "logs", map[string]string{"region": "nowhere"}); err == nil {
		t.Fatal("unassigned role granted access")
	}
}

func TestAccessControllerRoleOwnership(t *testing.T) {
	rbac := NewRBACEngine()
	ac := NewAccessController(rbac, NewABACEngine())
	role := &Role{ID: "restricted", Permissions: []Permission{{Action: ActionRead, Resource: "logs", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "us-east"}}}}}
	if err := rbac.RegisterRole(role); err != nil {
		t.Fatal(err)
	}
	if err := rbac.AssignRole("subject", role.ID); err != nil {
		t.Fatal(err)
	}
	role.Permissions[0].Conditions[0].Value = "attacker"
	role.Permissions[0].Action = ActionAdminister
	role.Parents = []RoleID{"admin"}
	for _, snapshot := range rbac.ListRoles() {
		if snapshot.ID == "restricted" {
			snapshot.Permissions[0].Conditions[0].Value = "attacker"
			snapshot.Parents = []RoleID{"admin"}
		}
	}
	if err := ac.CheckAccess("subject", ActionRead, "logs", map[string]string{"region": "us-east"}); err != nil {
		t.Fatal(err)
	}
	if err := ac.CheckAccess("subject", ActionRead, "logs", map[string]string{"region": "attacker"}); err == nil {
		t.Fatal("caller mutation changed stored conditions")
	}
	if err := ac.CheckAccess("subject", ActionDelete, "logs", nil); err == nil {
		t.Fatal("caller mutation changed assigned role hierarchy")
	}
}

func TestAccessControllerBoundedCyclicHierarchy(t *testing.T) {
	rbac := NewRBACEngine()
	ac := NewAccessController(rbac, NewABACEngine())
	for _, role := range []*Role{
		{ID: "a", Parents: []RoleID{"b"}},
		{ID: "b", Parents: []RoleID{"a", "grant"}},
		{ID: "grant", Permissions: []Permission{{Action: ActionRead, Resource: "logs", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "us-east"}}}}},
	} {
		if err := rbac.RegisterRole(role); err != nil {
			t.Fatal(err)
		}
	}
	if err := rbac.AssignRole("subject", "a"); err != nil {
		t.Fatal(err)
	}
	if err := ac.CheckAccess("subject", ActionRead, "logs", nil); err == nil {
		t.Fatal("cycle bypassed missing attributes")
	}
	if err := ac.CheckAccess("subject", ActionRead, "logs", map[string]string{"region": "us-east"}); err != nil {
		t.Fatal(err)
	}
	if err := ac.CheckAccess("subject", ActionDelete, "logs", nil); err == nil {
		t.Fatal("cycle granted unrelated action")
	}
}
