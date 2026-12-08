package control

import (
	"context"
	"encoding/json"
	"mime"
	"net/http"
	"sort"
	"strings"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

type controlRoute struct {
	command  string
	jsonBody bool
	handler  http.HandlerFunc
}

type controlPayloadKey struct{}

func (s *APIServer) registerRoutes() {
	s.routes = make(map[string]map[string]controlRoute)
	prefix := "/api/" + s.cfg.APIVersion + "/"
	register := func(method, path, command string, jsonBody bool, handler http.HandlerFunc) {
		if handler == nil {
			handler = s.commandHandler(command)
		}
		if s.routes[prefix+path] == nil {
			s.routes[prefix+path] = make(map[string]controlRoute)
		}
		s.routes[prefix+path][method] = controlRoute{command: command, jsonBody: jsonBody, handler: handler}
	}
	for _, route := range []struct{ path, command string }{
		{"system/status", "system.status"},
		{"system/info", "system.info"},
		{"config", "config.get"},
		{"config/validate", "config.validate"},
		{"config/diff", "config.diff"},
		{"config/preview", "config.preview"},
		{"health", "health.status"},
		{"health/details", "health.details"},
		{"metrics", "metrics.snapshot"},
		{"scheduler/status", "scheduler.status"},
		{"scheduler/stats", "scheduler.stats"},
		{"router/status", "router.status"},
		{"router/routes", "router.routes"},
		{"router/policies", "router.policies"},
		{"plugins", "plugin.list"},
		{"plugins/status", "plugin.status"},
		{"transports", "transport.list"},
		{"tunnels", "tunnel.list"},
		{"knowledge/policies", "knowledge.policies"},
		{"resilience/status", "resilience.status"},
		{"orchestration/status", "orchestration.status"},
		{"federation/status", "federation.status"},
		{"federation/nodes", "federation.nodes"},
		{"security/identities", "security.identities"},
		{"security/roles", "security.roles"},
	} {
		register(http.MethodGet, route.path, route.command, false, nil)
	}
	register(http.MethodPost, "config", "config.set", true, nil)
	register(http.MethodPost, "config/validate", "config.validate", false, nil)
	register(http.MethodPost, "config/preview", "config.preview", true, nil)
	register(http.MethodPost, "config/rollback", "config.rollback", true, nil)
	register(http.MethodPost, "lifecycle/shutdown", "lifecycle.shutdown", false, nil)
	register(http.MethodPost, "lifecycle/restart", "lifecycle.restart", false, nil)
	for _, route := range []struct {
		path    string
		command string
		handler http.HandlerFunc
	}{
		{"observability/traces", "observability.traces", s.handleAPIObservabilityTraces},
		{"observability/profiles", "observability.profiles", s.handleAPIObservabilityProfiles},
		{"observability/diagnostics/snapshot", "observability.diagnostics.snapshot", s.handleAPIObservabilitySnapshot},
		{"observability/diagnostics/health", "observability.diagnostics.health", s.handleAPIObservabilityHealth},
		{"observability/alerts", "observability.alerts", s.handleAPIObservabilityAlerts},
		{"observability/events", "observability.events", s.handleAPIObservabilityEvents},
		{"observability/performance", "observability.performance", s.handleAPIObservabilityPerformance},
		{"observability/logs", "observability.logs", s.handleAPIObservabilityLogs},
	} {
		register(http.MethodGet, route.path, route.command, false, route.handler)
	}
	// Routing through one exact-path table avoids authorizing an unknown command
	// through a catch-all permission or a subtree handler.
	s.mux = s.withMiddleware(s.serveRoute)
}

func (s *APIServer) serveRoute(w http.ResponseWriter, r *http.Request) {
	route, ok := s.routes[r.URL.Path][r.Method]
	if !ok || route.handler == nil {
		s.writeError(w, http.StatusNotFound, "route not found")
		return
	}
	route.handler(w, r)
}

func (s *APIServer) commandHandler(command string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		identity, ok := security.IdentityFromContext(r.Context())
		if !ok || identity == nil || identity.ID == "" {
			s.writeError(w, http.StatusForbidden, "verified identity required")
			return
		}
		payload, _ := r.Context().Value(controlPayloadKey{}).(map[string]interface{})
		var requestPayload interface{}
		if payload != nil {
			requestPayload = payload
		}
		resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
			Command:   command,
			Version:   s.cfg.APIVersion,
			Payload:   requestPayload,
			RequestID: w.Header().Get("X-Request-Id"),
			Identity:  string(identity.ID),
		})
		if s.requestContextValid(w, r.Context()) {
			s.writeResponse(w, resp, err)
		}
	}
}

func (s *APIServer) withMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recover() != nil {
				s.writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		requestID := r.Header.Get("X-Request-Id")
		if requestID == "" || len(requestID) > 128 || strings.ContainsAny(requestID, "\r\n") {
			requestID = generateRequestID()
		}
		w.Header().Set("X-Request-Id", requestID)
		if !s.requestContextValid(w, ctx) {
			return
		}
		if r.URL.RawPath != "" && r.URL.EscapedPath() != r.URL.Path {
			s.writeError(w, http.StatusNotFound, "route not found")
			return
		}
		if r.URL.Path == "/healthz" {
			s.handleHealthz(w, r)
			return
		}
		methods, ok := s.routes[r.URL.Path]
		if !ok {
			s.writeError(w, http.StatusNotFound, "route not found")
			return
		}
		allowed := make([]string, 0, len(methods)+1)
		for method := range methods {
			allowed = append(allowed, method)
		}
		sort.Strings(allowed)
		allowed = append(allowed, http.MethodOptions)
		w.Header().Set("Allow", strings.Join(allowed, ", "))
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", strings.Join(allowed, ", "))
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Request-Id")
		if r.Method == http.MethodOptions {
			if _, ok := methods[r.Header.Get("Access-Control-Request-Method")]; !ok {
				s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		route, ok := methods[r.Method]
		if !ok {
			s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		permission, ok := permissionForCommand(route.command)
		if !ok {
			s.writeError(w, http.StatusForbidden, "route has no authorization policy")
			return
		}
		if s.cp == nil || s.cp.dispatcher == nil || s.cp.rateLim == nil {
			s.writeError(w, http.StatusServiceUnavailable, "control plane unavailable")
			return
		}
		auth := strings.Fields(r.Header.Get("Authorization"))
		if len(r.Header.Values("Authorization")) != 1 || len(auth) != 2 || !strings.EqualFold(auth[0], "Bearer") {
			s.writeError(w, http.StatusUnauthorized, "missing or invalid authorization token")
			return
		}
		ctx, identity, err := authorizeControlRequest(ctx, s.zt, auth[1], route.command)
		if err != nil {
			s.auditRequest("", permission, "deny", "authentication or authorization failed")
			s.writeResponse(w, nil, err)
			return
		}
		if !s.cp.rateLim.Allow(string(identity.ID)) {
			s.writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		r = r.WithContext(ctx)
		data, ok := s.readControlBody(w, r)
		if !ok {
			return
		}
		if route.jsonBody {
			if contentType := r.Header.Get("Content-Type"); contentType != "" {
				mediaType, _, err := mime.ParseMediaType(contentType)
				if err != nil || mediaType != "application/json" {
					s.writeError(w, http.StatusUnsupportedMediaType, "JSON content type required")
					return
				}
			}
			var payload map[string]interface{}
			if err := json.Unmarshal(data, &payload); err != nil || payload == nil {
				s.writeError(w, http.StatusBadRequest, "one JSON object is required")
				return
			}
			r = r.WithContext(context.WithValue(ctx, controlPayloadKey{}, payload))
		} else if len(data) != 0 {
			s.writeError(w, http.StatusBadRequest, "request body is not supported for this route")
			return
		}
		if !s.requestContextValid(w, r.Context()) {
			return
		}
		s.auditRequest(string(identity.ID), permission, "allow", "")
		next(w, r)
	}
}
