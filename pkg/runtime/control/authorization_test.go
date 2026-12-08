package control

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

type controlAuthorizationFixture struct {
	server   *APIServer
	zt       *security.ZTEngine
	rbac     *security.RBACEngine
	apiKeys  *security.APIKeyManager
	identity *security.Identity
	token    string
	mu       sync.Mutex
	requests []ManagementRequest
}

func newControlAuthorizationFixture(t *testing.T, permissions ...security.Permission) *controlAuthorizationFixture {
	t.Helper()
	identities := security.NewIdentityProvider()
	tokens := security.NewTokenManager()
	apiKeys := security.NewAPIKeyManager()
	rbac := security.NewRBACEngine()
	if err := rbac.RegisterRole(&security.Role{ID: "control-test", Permissions: permissions}); err != nil {
		t.Fatal(err)
	}
	identity, err := identities.Generate(security.IdentityAPIClient, "control-test", nil, time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := rbac.AssignRole(identity.ID, "control-test"); err != nil {
		t.Fatal(err)
	}
	token, err := tokens.Issue(identity.ID, security.TokenAccess, map[string]string{}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(token)
	if err != nil {
		t.Fatal(err)
	}
	audit := security.NewAuditLog(1000)
	zt := security.NewZTEngine(security.DefaultZTEngineConfig(), identities, tokens, apiKeys,
		security.NewAccessController(rbac, security.NewABACEngine()), audit)
	cfg := DefaultConfig()
	cfg.APIPort = 0
	cfg.RateLimitBurst = 1000
	cp := &ControlPlane{
		config:     cfg,
		state:      StateRunning,
		dispatcher: NewCommandDispatcher(),
		rateLim:    NewRateLimiter(1000, 1000),
	}
	fixture := &controlAuthorizationFixture{
		zt: zt, rbac: rbac, apiKeys: apiKeys, identity: identity,
		token: base64.RawURLEncoding.EncodeToString(encoded),
	}
	fixture.server = NewAPIServer(cp, cfg, zt, audit)
	for _, methods := range fixture.server.routes {
		for method, route := range methods {
			cp.dispatcher.RegisterHandler(route.command, fixture.recordRequest)
			// Keep real routing and authorization, substituting only runtime work.
			route.handler = fixture.server.commandHandler(route.command)
			methods[method] = route
		}
	}
	return fixture
}

func (fixture *controlAuthorizationFixture) recordRequest(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fixture.mu.Lock()
	fixture.requests = append(fixture.requests, *req)
	fixture.mu.Unlock()
	return &ManagementResponse{Status: "ok", Payload: req.Command}, nil
}

func (fixture *controlAuthorizationFixture) request(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+fixture.token)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	fixture.server.mux.ServeHTTP(w, req)
	return w
}

func TestControlReadPermissionCannotMutate(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionRead, Resource: "*"})
	// Reuse the token across reads and mutations to catch authorization reuse.
	for _, test := range []struct {
		method, path, body string
		status             int
	}{
		{http.MethodGet, "/api/v1/config", "", http.StatusOK},
		{http.MethodGet, "/api/v1/system/status", "", http.StatusOK},
		{http.MethodGet, "/api/v1/plugins", "", http.StatusOK},
		{http.MethodGet, "/api/v1/config/diff", "", http.StatusOK},
		{http.MethodPost, "/api/v1/config/preview", `{"runtime.log.level":"debug"}`, http.StatusOK},
		{http.MethodPost, "/api/v1/config", `{"key":"runtime.log.level","value":"debug"}`, http.StatusForbidden},
		{http.MethodPost, "/api/v1/config/rollback", `{"version":1}`, http.StatusForbidden},
		{http.MethodPost, "/api/v1/lifecycle/shutdown", "", http.StatusForbidden},
		{http.MethodPost, "/api/v1/lifecycle/restart", "", http.StatusForbidden},
		{http.MethodGet, "/api/v1/observability/diagnostics/snapshot", "", http.StatusForbidden},
	} {
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			response := fixture.request(test.method, test.path, test.body)
			if response.Code != test.status {
				t.Fatalf("status %d, want %d: %s", response.Code, test.status, response.Body.String())
			}
		})
	}
	for _, req := range fixture.requests {
		switch req.Command {
		case "config.set", "config.rollback", "lifecycle.shutdown", "lifecycle.restart", "observability.diagnostics.snapshot":
			t.Fatalf("read-only identity dispatched mutation %s", req.Command)
		}
	}
}

func TestControlAuthorizationResourceAndActionMatrix(t *testing.T) {
	for _, test := range []struct {
		name                                    string
		permission                              security.Permission
		allowedMethod, allowedPath, allowedBody string
		deniedMethod, deniedPath, deniedBody    string
	}{
		{"config reader", security.Permission{Action: security.ActionRead, Resource: "config"},
			http.MethodGet, "/api/v1/config", "", http.MethodGet, "/api/v1/plugins", ""},
		{"config writer", security.Permission{Action: security.ActionUpdate, Resource: "config"},
			http.MethodPost, "/api/v1/config", `{"key":"x","value":"y"}`, http.MethodGet, "/api/v1/config", ""},
		{"lifecycle operator", security.Permission{Action: security.ActionExecute, Resource: "lifecycle"},
			http.MethodPost, "/api/v1/lifecycle/shutdown", "", http.MethodPost, "/api/v1/config", `{}`},
		{"plugin reader", security.Permission{Action: security.ActionRead, Resource: "plugin"},
			http.MethodGet, "/api/v1/plugins/status", "", http.MethodPost, "/api/v1/lifecycle/restart", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newControlAuthorizationFixture(t, test.permission)
			if response := fixture.request(test.allowedMethod, test.allowedPath, test.allowedBody); response.Code != http.StatusOK {
				t.Fatalf("allowed request: %d %s", response.Code, response.Body.String())
			}
			if response := fixture.request(test.deniedMethod, test.deniedPath, test.deniedBody); response.Code != http.StatusForbidden {
				t.Fatalf("wrong action/resource allowed: %d %s", response.Code, response.Body.String())
			}
			if len(fixture.requests) != 1 {
				t.Fatalf("dispatched %d requests, want only the allowed request", len(fixture.requests))
			}
		})
	}
	legacy := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionExecute, Resource: "control"})
	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/v1/system/status", ""},
		{http.MethodPost, "/api/v1/config", `{}`},
		{http.MethodPost, "/api/v1/lifecycle/shutdown", ""},
	} {
		if response := legacy.request(route.method, route.path, route.body); response.Code != http.StatusForbidden {
			t.Fatalf("generic execute/control granted %s: %d", route.path, response.Code)
		}
	}
}

func TestControlAuthorizationRechecksRevokedRoleAfterRead(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionRead, Resource: "config"})
	if response := fixture.request(http.MethodGet, "/api/v1/config", ""); response.Code != http.StatusOK {
		t.Fatal(response.Body.String())
	}
	if err := fixture.rbac.RevokeRole(fixture.identity.ID, "control-test"); err != nil {
		t.Fatal(err)
	}
	if response := fixture.request(http.MethodGet, "/api/v1/config", ""); response.Code != http.StatusForbidden {
		t.Fatalf("cached authorization survived role revocation: %d", response.Code)
	}
	if len(fixture.requests) != 1 {
		t.Fatal("request dispatched after role revocation")
	}
}

func TestControlRejectsUnknownMethodsPathsAndActions(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionAdminister, Resource: "*"})
	fixture.server.cp.dispatcher.RegisterHandler("unreviewed.command", fixture.recordRequest)
	fixture.server.routes["/api/v1/unreviewed"] = map[string]controlRoute{
		http.MethodPost: {command: "unreviewed.command", handler: fixture.server.commandHandler("unreviewed.command")},
	}
	for _, test := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/api/v1/lifecycle/shutdown", http.StatusMethodNotAllowed},
		{http.MethodPut, "/api/v1/config", http.StatusMethodNotAllowed},
		{http.MethodDelete, "/api/v1/plugins", http.StatusMethodNotAllowed},
		{http.MethodPost, "/api/v1/system/status", http.StatusMethodNotAllowed},
		{http.MethodPost, "/api/v1/unknown", http.StatusNotFound},
		{http.MethodGet, "/api/v1/config/extra", http.StatusNotFound},
		{http.MethodGet, "/api/v1//config", http.StatusNotFound},
		{http.MethodGet, "/api/v1/system/../config", http.StatusNotFound},
		{http.MethodGet, "/api/v1/config/", http.StatusNotFound},
		{http.MethodGet, "/api/v9/config", http.StatusNotFound},
		{http.MethodPost, "/api/v1/unreviewed", http.StatusForbidden},
		{http.MethodGet, "/api/v1/%63onfig", http.StatusNotFound},
	} {
		response := fixture.request(test.method, test.path, "")
		if response.Code != test.status {
			t.Errorf("%s %s: %d, want %d", test.method, test.path, response.Code, test.status)
		}
	}
	if len(fixture.requests) != 0 {
		t.Fatalf("invalid route dispatched %d commands", len(fixture.requests))
	}
}

func TestControlAuthenticationFailsClosed(t *testing.T) {
	for _, mode := range []string{"nil engine", "disabled engine", "wrong-scope API key", "missing token", "multiple tokens"} {
		t.Run(mode, func(t *testing.T) {
			fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionRead, Resource: "system"})
			req := httptest.NewRequest(http.MethodGet, "/api/v1/system/status", nil)
			req.Header.Set("Authorization", "Bearer "+fixture.token)
			want := http.StatusForbidden
			switch mode {
			case "nil engine":
				fixture.server.zt = nil
			case "disabled engine":
				cfg := security.DefaultZTEngineConfig()
				cfg.Enabled = false
				fixture.server.zt = security.NewZTEngine(cfg, nil, nil, nil, nil, nil)
			case "wrong-scope API key":
				raw, _, err := fixture.apiKeys.Generate("control-test", []security.Permission{{Action: security.ActionRead, Resource: "config"}}, nil, time.Hour)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+raw)
			case "missing token":
				req.Header.Del("Authorization")
				want = http.StatusUnauthorized
			case "multiple tokens":
				req.Header.Add("Authorization", "Bearer "+fixture.token)
				want = http.StatusUnauthorized
			}
			response := httptest.NewRecorder()
			fixture.server.mux.ServeHTTP(response, req)
			if response.Code != want || len(fixture.requests) != 0 {
				t.Fatalf("status %d, want %d; dispatched %d: %s", response.Code, want, len(fixture.requests), response.Body.String())
			}
		})
	}
}

func TestControlScopedAPIKeyPreservesVerifiedIdentityAndReadOnlyPermissions(t *testing.T) {
	fixture := newControlAuthorizationFixture(t)
	raw, key, err := fixture.apiKeys.Generate("control-reader", []security.Permission{{Action: security.ActionRead, Resource: "config"}}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	fixture.token = raw
	if response := fixture.request(http.MethodGet, "/api/v1/config", ""); response.Code != http.StatusOK {
		t.Fatalf("valid scoped API key denied: %d %s", response.Code, response.Body.String())
	}
	if len(fixture.requests) != 1 || fixture.requests[0].Identity != key.ID {
		t.Fatal("API-key verified identity was not propagated")
	}
	for _, test := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/v1/system/status", ""},
		{http.MethodPost, "/api/v1/config", `{}`},
		{http.MethodPost, "/api/v1/lifecycle/shutdown", ""},
	} {
		if response := fixture.request(test.method, test.path, test.body); response.Code != http.StatusForbidden {
			t.Fatalf("scoped API key authorized %s %s: %d", test.method, test.path, response.Code)
		}
	}
	if len(fixture.requests) != 1 {
		t.Fatal("scoped API key dispatched unauthorized commands")
	}
}

func TestVerifiedControlIdentityRejectsIncompleteVerification(t *testing.T) {
	for _, verification := range []*security.RequestVerification{
		nil,
		{Decision: "deny", Identity: &security.Identity{ID: "valid"}},
		{Decision: "allow"},
		{Decision: "allow", Identity: &security.Identity{}},
		{Decision: "allow", Identity: &security.Identity{ID: "suspended", Status: security.IdentitySuspended}},
		{Decision: "allow", Identity: &security.Identity{ID: "expired", Expires: time.Now().Add(-time.Hour)}},
		{Decision: "allow", Identity: &security.Identity{ID: "valid"}, Token: &security.Token{IdentityID: "valid", ExpiresAt: time.Now().Add(-time.Hour)}},
		{Decision: "allow", Identity: &security.Identity{ID: "valid"}, Token: &security.Token{IdentityID: "other", ExpiresAt: time.Now().Add(time.Hour)}},
	} {
		if identity, err := verifiedControlIdentity(verification); err == nil || identity != nil {
			t.Fatalf("accepted incomplete verification: %#v", verification)
		}
	}
}

func TestWrapZTEngineEnforcesCommandPermissionsAndVerifiedIdentity(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionRead, Resource: "*"})
	ctx := context.WithValue(context.Background(), security.ContextKeyToken, fixture.token)
	called := 0
	wrapped := WrapZTEngine(fixture.zt)(func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
		called++
		identity, ok := security.IdentityFromContext(ctx)
		if !ok || identity == nil || identity.ID != fixture.identity.ID || req.Identity != string(identity.ID) {
			t.Fatal("verified identity was not propagated")
		}
		return &ManagementResponse{Status: "ok"}, nil
	})
	request := &ManagementRequest{Command: "config.get", Identity: "spoofed"}
	if _, err := wrapped(ctx, request); err != nil {
		t.Fatal(err)
	}
	if request.Identity != "spoofed" {
		t.Fatal("middleware mutated caller request")
	}
	for _, command := range []string{"config.set", "config.import", "config.rollback", "lifecycle.shutdown", "lifecycle.restart", "plugin.start", "plugin.stop", "plugin.reload", "unknown.command"} {
		if _, err := wrapped(ctx, &ManagementRequest{Command: command, Identity: "admin"}); err == nil {
			t.Errorf("read-only identity authorized %s", command)
		}
	}
	if _, err := wrapped(context.Background(), &ManagementRequest{Command: "config.get", Identity: "admin"}); err == nil {
		t.Fatal("caller-provided identity bypassed token verification")
	}
	if called != 1 {
		t.Fatalf("dispatched %d calls, want one read", called)
	}
	plugin := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionExecute, Resource: "plugin"})
	pluginContext := context.WithValue(context.Background(), "token", plugin.token)
	pluginHandler := WrapZTEngine(plugin.zt)(plugin.recordRequest)
	for _, command := range []string{"plugin.start", "plugin.stop", "plugin.reload"} {
		if _, err := pluginHandler(pluginContext, &ManagementRequest{Command: command}); err != nil {
			t.Fatalf("plugin execution permission denied %s: %v", command, err)
		}
	}
	if _, err := pluginHandler(pluginContext, &ManagementRequest{Command: "lifecycle.shutdown"}); err == nil {
		t.Fatal("plugin permission authorized lifecycle mutation")
	}
}

func TestWrapZTEngineRejectsNilAndDisabledVerification(t *testing.T) {
	called := false
	next := func(context.Context, *ManagementRequest) (*ManagementResponse, error) {
		called = true
		return nil, nil
	}
	ctx := context.WithValue(context.Background(), security.ContextKeyToken, "token")
	disabled := security.DefaultZTEngineConfig()
	disabled.Enabled = false
	for _, zt := range []*security.ZTEngine{nil, security.NewZTEngine(disabled, nil, nil, nil, nil, nil)} {
		wrapped := WrapZTEngine(zt)(next)
		if _, err := wrapped(ctx, &ManagementRequest{Command: "config.get"}); err == nil {
			t.Fatal("unverified command accepted")
		}
		if _, err := wrapped(nil, &ManagementRequest{Command: "config.get"}); err == nil {
			t.Fatal("nil context accepted")
		}
		if _, err := wrapped(ctx, nil); err == nil {
			t.Fatal("nil request accepted")
		}
	}
	if called {
		t.Fatal("authentication failure invoked handler")
	}
}
