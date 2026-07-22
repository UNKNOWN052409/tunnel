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
	s := &APIServer{}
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
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}

	mw := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			next(w, r)
		}
	}

	req := httptest.NewRequest("OPTIONS", "/api/v1/test", nil)
	w := httptest.NewRecorder()

	mw(handler)(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for OPTIONS, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("expected CORS header")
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
