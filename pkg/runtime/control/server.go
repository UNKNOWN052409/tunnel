package control

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// APIServer
// ──────────────────────────────────────────────

// APIServer serves the REST API for the Control Plane.
type APIServer struct {
	cp      *ControlPlane
	cfg     Config
	server  *http.Server
	mux     *http.ServeMux
	zt      *security.ZTEngine
	audit   *security.AuditLog
	started bool
	mu      sync.Mutex
}

// NewAPIServer creates an HTTP REST API server for the Control Plane.
func NewAPIServer(cp *ControlPlane, cfg Config, zt *security.ZTEngine, audit *security.AuditLog) *APIServer {
	s := &APIServer{
		cp:    cp,
		cfg:   cfg,
		mux:   http.NewServeMux(),
		zt:    zt,
		audit: audit,
	}

	s.registerRoutes()
	return s
}

// Addr returns the listen address.
func (s *APIServer) Addr() string {
	return fmt.Sprintf("%s:%d", s.cfg.APIAddr, s.cfg.APIPort)
}

// Start begins listening for HTTP requests.
func (s *APIServer) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return nil
	}

	addr := s.Addr()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("control: api server listen on %s: %w", addr, err)
	}

	s.server = &http.Server{
		Handler:      s.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	s.started = true
	go func() {
		if err := s.server.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("control: api server error: %v", err)
		}
	}()

	return nil
}

// Stop gracefully shuts down the HTTP server.
func (s *APIServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		return nil
	}

	s.started = false
	return s.server.Shutdown(ctx)
}

// registerRoutes sets up the HTTP handler tree.
func (s *APIServer) registerRoutes() {
	// Health endpoint (unauthenticated)
	s.mux.HandleFunc("/healthz", s.handleHealthz)

	// API v1 routes
	prefix := "/api/" + s.cfg.APIVersion + "/"

	// System
	s.mux.HandleFunc(prefix+"system/status", s.withMiddleware(s.handleAPISystemStatus))
	s.mux.HandleFunc(prefix+"system/info", s.withMiddleware(s.handleAPISystemInfo))

	// Config
	s.mux.HandleFunc(prefix+"config", s.withMiddleware(s.handleAPIConfig))
	s.mux.HandleFunc(prefix+"config/validate", s.withMiddleware(s.handleAPIConfigValidate))
	s.mux.HandleFunc(prefix+"config/diff", s.withMiddleware(s.handleAPIConfigDiff))
	s.mux.HandleFunc(prefix+"config/preview", s.withMiddleware(s.handleAPIConfigPreview))
	s.mux.HandleFunc(prefix+"config/rollback", s.withMiddleware(s.handleAPIConfigRollback))

	// Health
	s.mux.HandleFunc(prefix+"health", s.withMiddleware(s.handleAPIHealth))
	s.mux.HandleFunc(prefix+"health/details", s.withMiddleware(s.handleAPIHealthDetails))

	// Metrics
	s.mux.HandleFunc(prefix+"metrics", s.withMiddleware(s.handleAPIMetrics))

	// Scheduler
	s.mux.HandleFunc(prefix+"scheduler/status", s.withMiddleware(s.handleAPISchedulerStatus))
	s.mux.HandleFunc(prefix+"scheduler/stats", s.withMiddleware(s.handleAPISchedulerStats))

	// Router
	s.mux.HandleFunc(prefix+"router/status", s.withMiddleware(s.handleAPIRouterStatus))
	s.mux.HandleFunc(prefix+"router/routes", s.withMiddleware(s.handleAPIRouterRoutes))
	s.mux.HandleFunc(prefix+"router/policies", s.withMiddleware(s.handleAPIRouterPolicies))

	// Plugins
	s.mux.HandleFunc(prefix+"plugins", s.withMiddleware(s.handleAPIPlugins))
	s.mux.HandleFunc(prefix+"plugins/status", s.withMiddleware(s.handleAPIPluginStatus))

	// Transport
	s.mux.HandleFunc(prefix+"transports", s.withMiddleware(s.handleAPITransports))

	// Tunnel
	s.mux.HandleFunc(prefix+"tunnels", s.withMiddleware(s.handleAPITunnels))

	// Knowledge
	s.mux.HandleFunc(prefix+"knowledge/policies", s.withMiddleware(s.handleAPIKnowledgePolicies))

	// Resilience
	s.mux.HandleFunc(prefix+"resilience/status", s.withMiddleware(s.handleAPIResilienceStatus))

	// Orchestration
	s.mux.HandleFunc(prefix+"orchestration/status", s.withMiddleware(s.handleAPIOrchStatus))

	// Federation
	s.mux.HandleFunc(prefix+"federation/status", s.withMiddleware(s.handleAPIFedStatus))
	s.mux.HandleFunc(prefix+"federation/nodes", s.withMiddleware(s.handleAPIFedNodes))

	// Security
	s.mux.HandleFunc(prefix+"security/identities", s.withMiddleware(s.handleAPISecurityIdentities))
	s.mux.HandleFunc(prefix+"security/roles", s.withMiddleware(s.handleAPISecurityRoles))

	// Lifecycle
	s.mux.HandleFunc(prefix+"lifecycle/shutdown", s.withMiddleware(s.handleAPIShutdown))
	s.mux.HandleFunc(prefix+"lifecycle/restart", s.withMiddleware(s.handleAPIRestart))

	// Observability API (Phase 14)
	s.mux.HandleFunc(prefix+"observability/traces", s.withMiddleware(s.handleAPIObservabilityTraces))
	s.mux.HandleFunc(prefix+"observability/profiles", s.withMiddleware(s.handleAPIObservabilityProfiles))
	s.mux.HandleFunc(prefix+"observability/diagnostics/snapshot", s.withMiddleware(s.handleAPIObservabilitySnapshot))
	s.mux.HandleFunc(prefix+"observability/diagnostics/health", s.withMiddleware(s.handleAPIObservabilityHealth))
	s.mux.HandleFunc(prefix+"observability/alerts", s.withMiddleware(s.handleAPIObservabilityAlerts))
	s.mux.HandleFunc(prefix+"observability/events", s.withMiddleware(s.handleAPIObservabilityEvents))
	s.mux.HandleFunc(prefix+"observability/performance", s.withMiddleware(s.handleAPIObservabilityPerformance))
	s.mux.HandleFunc(prefix+"observability/logs", s.withMiddleware(s.handleAPIObservabilityLogs))
}

// ──────────────────────────────────────────────
// Middleware
// ──────────────────────────────────────────────

// withMiddleware wraps an http.HandlerFunc with the standard middleware chain.
func (s *APIServer) withMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 1. Recovery
		defer func() {
			if rec := recover(); rec != nil {
				s.writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()

		// 2. Request ID
		requestID := r.Header.Get("X-Request-Id")
		if requestID == "" {
			requestID = generateRequestID()
		}
		w.Header().Set("X-Request-Id", requestID)

		// 3. CORS
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Request-Id")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// 4. Authentication (Bearer token)
		authHeader := r.Header.Get("Authorization")
		tokenStr := ""
		if strings.HasPrefix(authHeader, "Bearer ") {
			tokenStr = strings.TrimPrefix(authHeader, "Bearer ")
		}

		if tokenStr == "" {
			s.writeError(w, http.StatusUnauthorized, "missing authorization token")
			return
		}

		result, err := s.zt.VerifyRequest(tokenStr, security.ActionExecute, security.Resource("control"), nil)
		if err != nil || result == nil || result.Decision != "allow" {
			s.auditRequest("", r.URL.Path, "deny", "authentication failed")
			s.writeError(w, http.StatusForbidden, "access denied")
			return
		}

		// 5. Rate limiting
		identity := string(result.Identity.ID)
		if !s.cp.rateLim.Allow(identity) {
			s.writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}

		// 6. Audit
		s.auditRequest(identity, r.URL.Path, "allow", "")

		// Store identity in context
		ctx := security.WithIdentity(r.Context(), result.Identity)
		next(w, r.WithContext(ctx))
	}
}

// ──────────────────────────────────────────────
// Handlers
// ──────────────────────────────────────────────

func (s *APIServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (s *APIServer) handleAPISystemStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "system.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPISystemInfo(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "system.info",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
			Command: "config.get",
		})
		s.writeResponse(w, resp, err)
	case http.MethodPost:
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			s.writeError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
			Command: "config.set",
			Payload: body,
		})
		s.writeResponse(w, resp, err)
	default:
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *APIServer) handleAPIConfigValidate(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "config.validate",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIHealth(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "health.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIMetrics(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "metrics.snapshot",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPISchedulerStats(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "scheduler.stats",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIRouterStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "router.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIPlugins(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "plugin.list",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIShutdown(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "lifecycle.shutdown",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIRestart(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "lifecycle.restart",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIConfigDiff(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "config.diff",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIConfigPreview(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "config.preview",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIConfigRollback(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "config.rollback",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIHealthDetails(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "health.details",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPISchedulerStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "scheduler.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIRouterRoutes(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "router.routes",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIRouterPolicies(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "router.policies",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIPluginStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "plugin.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPITransports(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "transport.list",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPITunnels(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "tunnel.list",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIKnowledgePolicies(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "knowledge.policies",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIResilienceStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "resilience.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIOrchStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "orchestration.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIFedStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "federation.status",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPIFedNodes(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "federation.nodes",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPISecurityIdentities(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "security.identities",
	})
	s.writeResponse(w, resp, err)
}

func (s *APIServer) handleAPISecurityRoles(w http.ResponseWriter, r *http.Request) {
	resp, err := s.cp.dispatcher.Dispatch(r.Context(), &ManagementRequest{
		Command: "security.roles",
	})
	s.writeResponse(w, resp, err)
}

// ──────────────────────────────────────────────
// Response helpers
// ──────────────────────────────────────────────

func (s *APIServer) writeResponse(w http.ResponseWriter, resp *ManagementResponse, err error) {
	w.Header().Set("Content-Type", "application/json")

	if err != nil {
		status := http.StatusInternalServerError
		if me, ok := err.(*ManagementError); ok {
			switch me.Code {
			case ErrManagementAuth:
				status = http.StatusUnauthorized
			case ErrManagementForbidden:
				status = http.StatusForbidden
			case ErrManagementRateLimit:
				status = http.StatusTooManyRequests
			case ErrManagementValidation:
				status = http.StatusBadRequest
			case ErrManagementNotFound:
				status = http.StatusNotFound
			case ErrManagementConflict:
				status = http.StatusConflict
			case ErrManagementNotImplemented:
				status = http.StatusNotImplemented
			}
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	if resp == nil {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *APIServer) writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "error",
		"error":  msg,
	})
}

func (s *APIServer) auditRequest(identity, path, result, detail string) {
	if s.audit == nil {
		return
	}
	_ = s.audit.Append(security.AuditEvent{
		Type:     security.AuditAuthorization,
		Identity: security.IdentityID(identity),
		Action:   "api:" + path,
		Resource: "control",
		Result:   result,
		Detail:   detail,
		Source:   "control-api",
	})
}

func (s *APIServer) handleAPIObservabilityTraces(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.TraceStore() == nil {
		s.writeError(w, http.StatusNotImplemented, "tracing not available")
		return
	}
	store := s.cp.TraceStore()
	spans := store.QuerySpans(r.URL.Query().Get("trace_id"), r.URL.Query().Get("component"), time.Time{}, time.Time{}, 100)
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: spans}, nil)
}

func (s *APIServer) handleAPIObservabilityProfiles(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.Profiler() == nil {
		s.writeError(w, http.StatusNotImplemented, "profiling not available")
		return
	}
	store := s.cp.Profiler().Store
	profiles := store.List()
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: profiles}, nil)
}

func (s *APIServer) handleAPIObservabilitySnapshot(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.Diagnostics() == nil {
		s.writeError(w, http.StatusNotImplemented, "diagnostics not available")
		return
	}
	snapshot := s.cp.Diagnostics().Snapshot(r.Context())
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: snapshot}, nil)
}

func (s *APIServer) handleAPIObservabilityHealth(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.Diagnostics() == nil {
		s.writeError(w, http.StatusNotImplemented, "diagnostics not available")
		return
	}
	report := s.cp.Diagnostics().HealthReport(r.Context())
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: report}, nil)
}

func (s *APIServer) handleAPIObservabilityAlerts(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.AlertManager() == nil {
		s.writeError(w, http.StatusNotImplemented, "alerting not available")
		return
	}
	alerts := s.cp.AlertManager().Store().Recent(100)
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: alerts}, nil)
}

func (s *APIServer) handleAPIObservabilityEvents(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.EventRetention() == nil {
		s.writeError(w, http.StatusNotImplemented, "event retention not available")
		return
	}
	retention := s.cp.EventRetention()
	filter := observability.EventFilter{}
	events := retention.Query(filter, 100)
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: events}, nil)
}

func (s *APIServer) handleAPIObservabilityPerformance(w http.ResponseWriter, r *http.Request) {
	if s.cp == nil || s.cp.PerformanceRecorder() == nil {
		s.writeError(w, http.StatusNotImplemented, "performance recorder not available")
		return
	}
	window := s.cp.PerformanceRecorder().Window()
	snapshot, ok := window.Latest()
	if !ok {
		s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: "no data"}, nil)
		return
	}
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: snapshot}, nil)
}

func (s *APIServer) handleAPIObservabilityLogs(w http.ResponseWriter, r *http.Request) {
	// Logs are accessible through the runtime logger's ring buffer sink if configured
	s.writeResponse(w, &ManagementResponse{Status: "ok", Payload: "log access requires RingBufferSink configuration"}, nil)
}

func generateRequestID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		// Degrade gracefully: use timestamp-based ID if CSPRNG fails.
		return fmt.Sprintf("req-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// Ensure io import is used
