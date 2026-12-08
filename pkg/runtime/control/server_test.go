package control

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthzEndpoint(t *testing.T) {
	s := &APIServer{cp: &ControlPlane{state: StateRunning}}
	handler := s.handleHealthz

	req := httptest.NewRequest("GET", "/healthz", nil)
	w := httptest.NewRecorder()
	handler(w, req)

	resp := w.Result()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var result map[string]string
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatalf("error parsing response: %v", err)
	}
	if result["status"] != "ok" {
		t.Fatalf("expected status ok, got %s", result["status"])
	}
}

func TestWriteResponse_Success(t *testing.T) {
	s := &APIServer{}
	w := httptest.NewRecorder()

	s.writeResponse(w, &ManagementResponse{
		Status:  "ok",
		Payload: map[string]string{"result": "done"},
	}, nil)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "done") {
		t.Fatalf("expected response body to contain 'done', got %s", string(body))
	}
}

func TestWriteResponse_Error(t *testing.T) {
	s := &APIServer{}
	w := httptest.NewRecorder()

	s.writeResponse(w, nil, NewManagementError(ErrManagementNotFound, "not found"))

	resp := w.Result()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", resp.StatusCode)
	}
}

func TestWriteResponse_AuthError(t *testing.T) {
	s := &APIServer{}
	w := httptest.NewRecorder()

	s.writeResponse(w, nil, NewManagementError(ErrManagementAuth, "unauthorized"))

	resp := w.Result()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
}

func TestWriteResponse_RateLimitError(t *testing.T) {
	s := &APIServer{}
	w := httptest.NewRecorder()

	s.writeResponse(w, nil, NewManagementError(ErrManagementRateLimit, "rate limited"))

	resp := w.Result()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", resp.StatusCode)
	}
}

func TestWriteError(t *testing.T) {
	s := &APIServer{}
	w := httptest.NewRecorder()

	s.writeError(w, http.StatusBadRequest, "invalid request")

	resp := w.Result()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", resp.StatusCode)
	}
}

func TestGenerateRequestID(t *testing.T) {
	id1 := generateRequestID()
	id2 := generateRequestID()

	if id1 == "" {
		t.Fatal("expected non-empty request ID")
	}
	if id1 == id2 {
		t.Fatal("expected unique request IDs")
	}
}

func TestCORSHeaders(t *testing.T) {
	s := NewAPIServer(nil, DefaultConfig(), nil, nil)
	req := httptest.NewRequest(http.MethodOptions, "/api/v1/config", nil)
	req.Header.Set("Access-Control-Request-Method", http.MethodPost)
	w := httptest.NewRecorder()
	s.mux.ServeHTTP(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for OPTIONS, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("expected CORS header")
	}
	if got := resp.Header.Get("Access-Control-Allow-Methods"); got != "GET, POST, OPTIONS" {
		t.Fatalf("CORS advertised unrecognized methods: %s", got)
	}
	for _, test := range []struct {
		path, method string
		status       int
	}{
		{"/api/v1/config", http.MethodDelete, http.StatusMethodNotAllowed},
		{"/api/v1/lifecycle/shutdown", http.MethodGet, http.StatusMethodNotAllowed},
		{"/api/v1/unknown", http.MethodPost, http.StatusNotFound},
	} {
		request := httptest.NewRequest(http.MethodOptions, test.path, nil)
		request.Header.Set("Access-Control-Request-Method", test.method)
		response := httptest.NewRecorder()
		s.mux.ServeHTTP(response, request)
		if response.Code != test.status {
			t.Errorf("preflight %s %s: %d, want %d", test.method, test.path, response.Code, test.status)
		}
	}
}

func TestHealthzReportsOnlyActualControlReadiness(t *testing.T) {
	for _, test := range []struct {
		name   string
		cp     *ControlPlane
		status int
	}{
		{"missing control plane", nil, http.StatusServiceUnavailable},
		{"starting", &ControlPlane{state: StateStarting}, http.StatusServiceUnavailable},
		{"running", &ControlPlane{state: StateRunning}, http.StatusOK},
		{"paused", &ControlPlane{state: StatePaused}, http.StatusServiceUnavailable},
		{"draining", &ControlPlane{state: StateDraining}, http.StatusServiceUnavailable},
		{"stopped", &ControlPlane{state: StateStopped}, http.StatusServiceUnavailable},
		{"failed", &ControlPlane{state: StateFailed}, http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := NewAPIServer(test.cp, DefaultConfig(), nil, nil)
			response := httptest.NewRecorder()
			server.mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if response.Code != test.status {
				t.Fatalf("status %d, want %d: %s", response.Code, test.status, response.Body.String())
			}
			var payload map[string]interface{}
			if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil || len(payload) != 1 || payload["status"] == nil {
				t.Fatalf("healthz exposed measurements or invalid response: %s", response.Body.String())
			}
		})
	}
	server := NewAPIServer(&ControlPlane{state: StateRunning}, DefaultConfig(), nil, nil)
	response := httptest.NewRecorder()
	server.mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("healthz accepted unsupported method: %d", response.Code)
	}
}

func TestAPIResponseJSONStructure(t *testing.T) {
	s := &APIServer{}
	w := httptest.NewRecorder()

	s.writeResponse(w, &ManagementResponse{
		Status:  "ok",
		Payload: "test",
	}, nil)

	var response struct {
		Status  string      `json:"status"`
		Payload interface{} `json:"payload"`
	}
	if err := json.NewDecoder(w.Result().Body).Decode(&response); err != nil {
		t.Fatalf("error decoding JSON response: %v", err)
	}
	if response.Status != "ok" {
		t.Fatalf("expected status ok, got %s", response.Status)
	}
}
