package control

import (
	"context"
	"strings"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

type controlPermission struct {
	action   security.Action
	resource security.Resource
}

// Permissions are deliberately enumerated. New commands must acquire an explicit
// authorization contract before they can be exposed by authenticated adapters.
func permissionForCommand(command string) (controlPermission, bool) {
	var permission controlPermission
	switch command {
	case "system.status", "system.info", "system.version":
		permission = controlPermission{security.ActionRead, security.Resource("system")}
	case "config.get", "config.list", "config.validate", "config.diff", "config.preview", "config.export":
		permission = controlPermission{security.ActionRead, security.Resource("config")}
	case "config.set", "config.rollback", "config.import":
		permission = controlPermission{security.ActionUpdate, security.Resource("config")}
	case "lifecycle.shutdown", "lifecycle.restart":
		permission = controlPermission{security.ActionExecute, security.Resource("lifecycle")}
	case "plugin.list", "plugin.status":
		permission = controlPermission{security.ActionRead, security.Resource("plugin")}
	case "plugin.start", "plugin.stop", "plugin.reload":
		permission = controlPermission{security.ActionExecute, security.Resource("plugin")}
	case "health.status", "health.details":
		permission = controlPermission{security.ActionRead, security.Resource("health")}
	case "metrics.snapshot":
		permission = controlPermission{security.ActionRead, security.Resource("metrics")}
	case "scheduler.status", "scheduler.stats":
		permission = controlPermission{security.ActionRead, security.Resource("scheduler")}
	case "router.status", "router.routes", "router.policies":
		permission = controlPermission{security.ActionRead, security.Resource("router")}
	case "transport.list":
		permission = controlPermission{security.ActionRead, security.Resource("transport")}
	case "tunnel.list":
		permission = controlPermission{security.ActionRead, security.Resource("tunnel")}
	case "knowledge.policies":
		permission = controlPermission{security.ActionRead, security.Resource("knowledge")}
	case "resilience.status":
		permission = controlPermission{security.ActionRead, security.Resource("resilience")}
	case "orchestration.status":
		permission = controlPermission{security.ActionRead, security.Resource("orchestration")}
	case "federation.status", "federation.nodes":
		permission = controlPermission{security.ActionRead, security.Resource("federation")}
	case "security.identities", "security.roles":
		permission = controlPermission{security.ActionRead, security.Resource("security")}
	case "observability.traces", "observability.profiles", "observability.diagnostics.health",
		"observability.alerts", "observability.events", "observability.performance", "observability.logs":
		permission = controlPermission{security.ActionRead, security.Resource("observability")}
	case "observability.diagnostics.snapshot":
		// Snapshot actively collects diagnostics and stores a new snapshot.
		permission = controlPermission{security.ActionExecute, security.Resource("observability")}
	default:
		return controlPermission{}, false
	}
	return permission, true
}

func verifiedControlIdentity(result *security.RequestVerification) (*security.Identity, error) {
	if result == nil || result.Decision != "allow" || result.Identity == nil ||
		result.Identity.ID == "" || !result.Identity.IsValid() {
		return nil, NewManagementError(ErrManagementForbidden, "verified identity required")
	}
	if result.Token != nil && (!result.Token.IsValid() || result.Token.IdentityID != result.Identity.ID) {
		return nil, NewManagementError(ErrManagementForbidden, "invalid identity credential")
	}
	return result.Identity, nil
}

func authorizeControlRequest(ctx context.Context, zt *security.ZTEngine, token string, command string) (context.Context, *security.Identity, error) {
	if ctx == nil {
		return nil, nil, NewManagementError(ErrManagementValidation, "request context required")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	permission, ok := permissionForCommand(command)
	if !ok {
		return nil, nil, NewManagementError(ErrManagementForbidden, "command has no authorization policy")
	}
	if zt == nil {
		return nil, nil, NewManagementError(ErrManagementForbidden, "authentication unavailable")
	}
	if strings.TrimSpace(token) == "" {
		return nil, nil, NewManagementError(ErrManagementAuth, "authorization token required")
	}
	result, err := zt.VerifyRequest(token, permission.action, permission.resource, nil)
	if err != nil {
		return nil, nil, NewManagementError(ErrManagementAuth, "authentication failed")
	}
	identity, err := verifiedControlIdentity(result)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	ctx = context.WithValue(ctx, security.ContextKeyToken, token)
	ctx = security.WithIdentity(ctx, identity)
	// Recheck the operation at the authenticated-context boundary as well. The
	// credential context preserves scoped API-key authorization, and identity
	// verification remains fail-closed with older token-only decision caches.
	if err := zt.VerifyContextRequest(ctx, permission.action, permission.resource, nil); err != nil {
		return nil, nil, NewManagementError(ErrManagementForbidden, "access denied")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return ctx, identity, nil
}
