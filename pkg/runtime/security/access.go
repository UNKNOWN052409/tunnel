package security

import (
	"fmt"
	"sort"
	"sync"
)

// ──────────────────────────────────────────────
// Permission
// ──────────────────────────────────────────────

// Action represents an operation that can be permitted or denied.
type Action string

const (
	ActionCreate    Action = "create"
	ActionRead     Action = "read"
	ActionUpdate   Action = "update"
	ActionDelete   Action = "delete"
	ActionExecute  Action = "execute"
	ActionAdminister Action = "administer"
)

// Resource represents a system resource that actions apply to.
type Resource string

// Permission binds an action to a resource, optionally with conditions.
type Permission struct {
	Action     Action       `json:"action"`
	Resource   Resource     `json:"resource"`
	Conditions []Condition  `json:"conditions,omitempty"`
}

// Condition is an attribute-based check on a permission.
type Condition struct {
	Attribute string `json:"attribute"` // e.g. "region", "time", "priority"
	Operator  string `json:"operator"`  // eq, neq, gt, lt, in
	Value     string `json:"value"`
}

// ──────────────────────────────────────────────
// Role
// ──────────────────────────────────────────────

// RoleID uniquely identifies a role.
type RoleID string

// Role defines a named set of permissions with optional hierarchy.
type Role struct {
	ID          RoleID       `json:"id"`
	Name        string       `json:"name"`
	Permissions []Permission `json:"permissions"`
	Parents     []RoleID     `json:"parents,omitempty"` // inherited roles
}

// HasPermission checks if this role grants a specific permission.
// Resource "*" acts as a wildcard matching any resource.
func (r *Role) HasPermission(action Action, resource Resource) bool {
	for _, p := range r.Permissions {
		if p.Action == action && (p.Resource == resource || p.Resource == Resource("*")) {
			return true
		}
	}
	return false
}

// Clone returns a copy of the role.
func (r *Role) Clone() *Role {
	perms := make([]Permission, len(r.Permissions))
	copy(perms, r.Permissions)
	parents := make([]RoleID, len(r.Parents))
	copy(parents, r.Parents)
	return &Role{
		ID:          r.ID,
		Name:        r.Name,
		Permissions: perms,
		Parents:     parents,
	}
}

// ──────────────────────────────────────────────
// Predefined Roles
// ──────────────────────────────────────────────

var (
	// RoleAdmin has full access to all resources.
	RoleAdmin = &Role{
		ID:   "admin",
		Name: "Administrator",
		Permissions: []Permission{
			{Action: ActionAdminister, Resource: Resource("*")},
		},
	}
	// RoleOperator has operational access (read, execute, create/update limited).
	RoleOperator = &Role{
		ID:   "operator",
		Name: "Operator",
		Permissions: []Permission{
			{Action: ActionRead, Resource: Resource("*")},
			{Action: ActionExecute, Resource: Resource("*")},
			{Action: ActionCreate, Resource: Resource("workflow")},
			{Action: ActionCreate, Resource: Resource("task")},
			{Action: ActionUpdate, Resource: Resource("config")},
		},
	}
	// RoleDeveloper has read and execute on most resources, create on sandboxed.
	RoleDeveloper = &Role{
		ID:   "developer",
		Name: "Developer",
		Permissions: []Permission{
			{Action: ActionRead, Resource: Resource("*")},
			{Action: ActionExecute, Resource: Resource("workflow")},
			{Action: ActionExecute, Resource: Resource("task")},
			{Action: ActionCreate, Resource: Resource("sandbox")},
			{Action: ActionUpdate, Resource: Resource("sandbox")},
		},
	}
	// RoleObserver is read-only.
	RoleObserver = &Role{
		ID:   "observer",
		Name: "Observer",
		Permissions: []Permission{
			{Action: ActionRead, Resource: Resource("*")},
		},
	}
	// RoleNone is the default — no permissions.
	RoleNone = &Role{
		ID:   "none",
		Name: "None",
	}
)

// ──────────────────────────────────────────────
// RBACEngine
// ──────────────────────────────────────────────

// RBACEngine implements Role-Based Access Control.
type RBACEngine struct {
	mu         sync.RWMutex
	roles      map[RoleID]*Role
	assignments map[IdentityID][]RoleID // identity -> assigned roles
}

// NewRBACEngine creates an RBAC engine.
func NewRBACEngine() *RBACEngine {
	e := &RBACEngine{
		roles:       make(map[RoleID]*Role),
		assignments: make(map[IdentityID][]RoleID),
	}
	// Register built-in roles
	e.roles[RoleAdmin.ID] = RoleAdmin
	e.roles[RoleOperator.ID] = RoleOperator
	e.roles[RoleDeveloper.ID] = RoleDeveloper
	e.roles[RoleObserver.ID] = RoleObserver
	e.roles[RoleNone.ID] = RoleNone
	return e
}

// RegisterRole adds a custom role.
func (e *RBACEngine) RegisterRole(role *Role) error {
	if role == nil || role.ID == "" {
		return fmt.Errorf("role must have an ID")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.roles[role.ID] = role
	return nil
}

// AssignRole assigns a role to an identity.
func (e *RBACEngine) AssignRole(identity IdentityID, role RoleID) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if _, exists := e.roles[role]; !exists {
		return fmt.Errorf("role %s not found", role)
	}

	// Check for duplicate
	for _, r := range e.assignments[identity] {
		if r == role {
			return nil // already assigned
		}
	}
	e.assignments[identity] = append(e.assignments[identity], role)
	return nil
}

// RevokeRole removes a role assignment from an identity.
func (e *RBACEngine) RevokeRole(identity IdentityID, role RoleID) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	roles, exists := e.assignments[identity]
	if !exists {
		return fmt.Errorf("identity %s has no roles", identity)
	}

	filtered := make([]RoleID, 0, len(roles))
	for _, r := range roles {
		if r != role {
			filtered = append(filtered, r)
		}
	}
	e.assignments[identity] = filtered
	return nil
}

// HasPermission checks if an identity has a permission, including inherited roles.
// Role hierarchy depth is bounded at 3 to prevent recursion loops.
func (e *RBACEngine) HasPermission(identity IdentityID, action Action, resource Resource) bool {
	e.mu.RLock()
	assignedRoles := e.assignments[identity]
	e.mu.RUnlock()

	// Walk role assignments and parents (bounded depth 3)
	seen := make(map[RoleID]bool)
	var check func(rid RoleID, depth int) bool
	check = func(rid RoleID, depth int) bool {
		if depth > 3 || seen[rid] {
			return false
		}
		seen[rid] = true

		e.mu.RLock()
		role, exists := e.roles[rid]
		e.mu.RUnlock()

		if !exists {
			return false
		}

		// Direct permission check
		if role.HasPermission(action, resource) {
			return true
		}
		// Administer implies everything
		if role.HasPermission(ActionAdminister, Resource("*")) {
			return true
		}

		// Check inherited roles
		for _, parent := range role.Parents {
			if check(parent, depth+1) {
				return true
			}
		}
		return false
	}

	for _, rid := range assignedRoles {
		if check(rid, 0) {
			return true
		}
	}
	return false
}

// RolesFor returns the roles assigned to an identity.
func (e *RBACEngine) RolesFor(identity IdentityID) []RoleID {
	e.mu.RLock()
	defer e.mu.RUnlock()
	roles := e.assignments[identity]
	result := make([]RoleID, len(roles))
	copy(result, roles)
	return result
}

// ListRoles returns all registered roles.
func (e *RBACEngine) ListRoles() []*Role {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := make([]*Role, 0, len(e.roles))
	for _, role := range e.roles {
		result = append(result, role.Clone())
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// ──────────────────────────────────────────────
// ABACEngine
// ──────────────────────────────────────────────

// ABACContext provides attribute context for ABAC evaluation.
type ABACContext struct {
	Subject  IdentityID          `json:"subject"`
	Resource Resource            `json:"resource"`
	Action   Action              `json:"action"`
	Attrs    map[string]string   `json:"attrs"` // dynamic attributes
}

// ABACEngine evaluates attribute-based conditions.
type ABACEngine struct{}

// NewABACEngine creates an ABAC engine.
func NewABACEngine() *ABACEngine {
	return &ABACEngine{}
}

// Eval evaluates a single permission against a context.
func (e *ABACEngine) Eval(perm Permission, ctx ABACContext) bool {
	if perm.Conditions == nil || len(perm.Conditions) == 0 {
		return true // no conditions = always allowed (RBAC handles action/resource)
	}

	for _, cond := range perm.Conditions {
		if !e.evalCondition(cond, ctx) {
			return false
		}
	}
	return true
}

func (e *ABACEngine) evalCondition(cond Condition, ctx ABACContext) bool {
	attrVal, exists := ctx.Attrs[cond.Attribute]
	if !exists {
		return false
	}

	switch cond.Operator {
	case "eq":
		return attrVal == cond.Value
	case "neq":
		return attrVal != cond.Value
	case "in":
		// comma-separated list
		return containsCSV(cond.Value, attrVal)
	default:
		return false
	}
}

// ──────────────────────────────────────────────
// AccessController
// ──────────────────────────────────────────────

// AccessController combines RBAC and ABAC for full access control.
type AccessController struct {
	rbac *RBACEngine
	abac *ABACEngine
}

// NewAccessController creates an access controller.
func NewAccessController(rbac *RBACEngine, abac *ABACEngine) *AccessController {
	return &AccessController{rbac: rbac, abac: abac}
}

// CheckAccess checks if an identity can perform an action on a resource.
// Returns nil if allowed, error with reason if denied.
func (ac *AccessController) CheckAccess(identity IdentityID, action Action, resource Resource, ctx map[string]string) error {
	// RBAC check first (fast path)
	if !ac.rbac.HasPermission(identity, action, resource) {
		return fmt.Errorf("access denied: identity %s has no %s permission on %s",
			identity, action, resource)
	}

	// If there are ABAC conditions, evaluate them
	if len(ctx) > 0 {
		abacCtx := ABACContext{
			Subject:  identity,
			Resource: resource,
			Action:   action,
			Attrs:    ctx,
		}
		// Evaluate all permissions that match action+resource
		for _, role := range ac.rbac.ListRoles() {
			for _, perm := range role.Permissions {
				if perm.Action == action && perm.Resource == resource {
					if !ac.abac.Eval(perm, abacCtx) {
						return fmt.Errorf("access denied: ABAC conditions not met for %s %s",
							action, resource)
					}
				}
			}
		}
	}

	return nil
}

// RBAC returns the underlying RBAC engine.
func (ac *AccessController) RBAC() *RBACEngine {
	return ac.rbac
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func containsCSV(csv, value string) bool {
	start := 0
	for i := 0; i <= len(csv); i++ {
		if i == len(csv) || csv[i] == ',' {
			token := csv[start:i]
			if token == value {
				return true
			}
			start = i + 1
		}
	}
	return false
}
