package control

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// APIServer
// ──────────────────────────────────────────────

// APIServer serves the REST API for the Control Plane.
type APIServer struct {
	cp       *ControlPlane
	cfg      Config
	server   *http.Server
	mux      http.Handler
	zt       *security.ZTEngine
	audit    *security.AuditLog
	listener net.Listener
	routes   map[string]map[string]controlRoute
	started  bool
	mu       sync.Mutex
}

// NewAPIServer creates an HTTP REST API server for the Control Plane.
func NewAPIServer(cp *ControlPlane, cfg Config, zt *security.ZTEngine, audit *security.AuditLog) *APIServer {
	s := &APIServer{
		cp:    cp,
		cfg:   cfg,
		zt:    zt,
		audit: audit,
	}

	s.registerRoutes()
	return s
}

// Addr returns the listen address, including an assigned ephemeral port after Start.
func (s *APIServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started && s.listener != nil {
		return s.listener.Addr().String()
	}
	return net.JoinHostPort(s.cfg.APIAddr, strconv.Itoa(s.cfg.APIPort))
}

// Start begins listening for HTTP requests.
func (s *APIServer) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil
	}
	if !validAPIVersion(s.cfg.APIVersion) {
		return fmt.Errorf("control: invalid API version")
	}
	tlsConfig, err := controlTLSConfig(s.cfg)
	if err != nil {
		return err
	}
	addr := net.JoinHostPort(s.cfg.APIAddr, strconv.Itoa(s.cfg.APIPort))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("control: api server listen on %s: %w", addr, err)
	}
	if tlsConfig != nil {
		ln = tls.NewListener(ln, tlsConfig)
	}
	server := &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: controlReadHeaderTimeout,
		ReadTimeout:       controlReadTimeout,
		WriteTimeout:      controlWriteTimeout,
		IdleTimeout:       controlIdleTimeout,
		MaxHeaderBytes:    controlMaxHeaderBytes,
	}
	s.server = server
	s.listener = ln
	s.started = true
	go func() {
		err := server.Serve(ln)
		s.mu.Lock()
		if s.server == server {
			s.started = false
			s.listener = nil
		}
		s.mu.Unlock()
		if err != nil && err != http.ErrServerClosed {
			log.Printf("control: api server error: %v", err)
		}
	}()
	return nil
}

// Stop gracefully shuts down the HTTP server.
func (s *APIServer) Stop(ctx context.Context) error {
	if ctx == nil {
		return NewManagementError(ErrManagementValidation, "shutdown context required")
	}
	s.mu.Lock()
	server := s.server
	if server == nil {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	s.mu.Unlock()
	if err := server.Shutdown(ctx); err != nil {
		_ = server.Close()
		return err
	}
	return nil
}

func (s *APIServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.requestContextValid(w, r.Context()) {
		return
	}
	data, ok := s.readControlBody(w, r)
	if !ok {
		return
	}
	if len(data) != 0 {
		s.writeError(w, http.StatusBadRequest, "request body is not supported for this route")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if s.cp == nil || s.cp.State() != StateRunning || (s.cp.runtime != nil && s.cp.runtime.Phase() != core.PhaseRunning) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not ready"}`))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// ──────────────────────────────────────────────
// Response helpers
// ──────────────────────────────────────────────

func (s *APIServer) writeResponse(w http.ResponseWriter, resp *ManagementResponse, err error) {
	w.Header().Set("Content-Type", "application/json")

	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, context.Canceled) {
			status = http.StatusRequestTimeout
		} else if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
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
			case ErrManagementTimeout:
				status = http.StatusGatewayTimeout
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

func (s *APIServer) auditRequest(identity string, permission controlPermission, result, detail string) {
	if s.audit == nil {
		return
	}
	_ = s.audit.Append(security.AuditEvent{
		Type:     security.AuditAuthorization,
		Identity: security.IdentityID(identity),
		Action:   string(permission.action),
		Resource: string(permission.resource),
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
