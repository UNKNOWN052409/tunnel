package control

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/config"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// HC-01: reality/history-properties.json additional_commit_repairs.
// Commit 1badc40a05221ba1b1c1a116c5bd74594a576e06 changed control.go
// from blob 9300b0517339a863e1a72e054680ea102c980e85 to
// 399405c33e41e1eac39a7e481f68ceaf9af75364. Both preserved blobs were
// read and Git-object SHA-1 verified locally. The constant-version repair
// is in config.export, not config.validate as the ledger description says.
// These assertions use real managers and built-in handlers, never config.Diff
// or config.Preview as an oracle. No runtime or mutation results are claimed.

func TestConfigHistoricalPropertiesHC01ChangedPreviewRollback(t *testing.T) {
	for _, tc := range []struct {
		name, removed, added, label string
		initial, changed            float64
	}{
		{"dotted", "hc01.old.value", "hc01.new.value", "debug", 2, 7},
		{"case", "HC01.Mixed-Key", "hc01.Mixed-Key", "warn", 11, 29},
		{"unicode", "hc01.旧", "hc01.新", "trace", 31, 47},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initial := hc01InitialValues(tc.initial)
			initial[tc.removed] = "retained-" + tc.name
			cp, manager, path := hc01Runtime(t, initial)
			previewKey := "hc01.preview." + tc.name
			keys := hc01Keys(initial, tc.added, previewKey)
			hc01AssertValues(t, manager.Snapshot(), initial, keys)
			hc01AssertMetadata(t, cp, 1, 9)
			initialSnapshot := manager.Snapshot()

			changed := hc01Copy(initial)
			changed["runtime.log.level"] = tc.label
			changed["runtime.plugin.autoload"] = false
			changed["runtime.metrics.port"] = nil
			changed["hc01.limit"] = tc.changed
			delete(changed, tc.removed)
			changed[tc.added] = false
			hc01Write(t, path, changed)
			if err := manager.Reload(); err != nil {
				t.Fatal(err)
			}
			wantDiff := []config.ConfigDiff{
				{Field: "runtime.log.level", Type: config.DiffChanged, OldValue: "info", NewValue: tc.label},
				{Field: "runtime.plugin.autoload", Type: config.DiffChanged, OldValue: true, NewValue: false},
				{Field: "runtime.metrics.port", Type: config.DiffChanged, OldValue: float64(9090), NewValue: nil},
				{Field: "hc01.limit", Type: config.DiffChanged, OldValue: tc.initial, NewValue: tc.changed},
				{Field: tc.removed, Type: config.DiffRemoved, OldValue: "retained-" + tc.name},
				{Field: tc.added, Type: config.DiffAdded, NewValue: false},
			}
			hc01AssertDiff(t, hc01Dispatch(t, cp, "config.diff", nil).Payload, wantDiff)
			hc01AssertValues(t, manager.Snapshot(), changed, keys)
			hc01AssertMetadata(t, cp, 2, 8)
			hc01AssertValues(t, initialSnapshot, initial, keys)

			beforePreview := hc01State(t, manager, keys)
			noChange, ok := hc01Dispatch(t, cp, "config.preview", map[string]interface{}{
				"runtime.log.level": tc.label, "hc01.limit": tc.changed,
			}).Payload.(*config.PreviewResult)
			if !ok || noChange == nil || !noChange.Valid || len(noChange.Errors) != 0 || len(noChange.Diffs) != 0 {
				t.Fatalf("unchanged preview = %+v", noChange)
			}
			hc01AssertValues(t, noChange.Snapshot, changed, keys)

			proposed := map[string]interface{}{
				"runtime.log.level": "preview-" + tc.label,
				"hc01.limit":        tc.changed + 3,
				previewKey:          "quoted \"value\" / \u96ea",
			}
			wantPreviewDiff := []config.ConfigDiff{
				{Field: "runtime.log.level", Type: config.DiffChanged, OldValue: tc.label, NewValue: "preview-" + tc.label},
				{Field: "hc01.limit", Type: config.DiffChanged, OldValue: tc.changed, NewValue: tc.changed + 3},
				{Field: previewKey, Type: config.DiffAdded, NewValue: proposed[previewKey]},
			}
			committed := hc01Copy(changed)
			for key, value := range proposed {
				committed[key] = value
			}
			var preview *config.PreviewResult
			for attempt := 0; attempt < 2; attempt++ {
				var ok bool
				preview, ok = hc01Dispatch(t, cp, "config.preview", proposed).Payload.(*config.PreviewResult)
				if !ok || preview == nil || !preview.Valid || len(preview.Errors) != 0 {
					t.Fatalf("valid preview = %+v", preview)
				}
				hc01AssertDiff(t, preview.Diffs, wantPreviewDiff)
				hc01AssertValues(t, preview.Snapshot, committed, keys)
				if after := hc01State(t, manager, keys); after != beforePreview {
					t.Fatalf("preview mutated live state/history\nbefore %s\nafter %s", beforePreview, after)
				}
			}

			// Committing the same proposal must agree with the earlier dry run.
			hc01Write(t, path, committed)
			if err := manager.Reload(); err != nil {
				t.Fatal(err)
			}
			hc01AssertValues(t, manager.Snapshot(), committed, keys)
			hc01AssertValues(t, preview.Snapshot, committed, keys)
			hc01AssertMetadata(t, cp, 3, 8)
			// A successful response alone cannot satisfy rollback: the changed,
			// added, removed, and nil-valued fields must all be restored.
			hc01Dispatch(t, cp, "config.rollback", map[string]interface{}{"version": float64(1)})
			hc01AssertValues(t, manager.Snapshot(), initial, keys)
			hc01AssertMetadata(t, cp, 4, 9)
			hc01AssertValues(t, preview.Snapshot, committed, keys)
			hc01AssertValues(t, initialSnapshot, initial, keys)
		})
	}
}

func TestConfigHistoricalPropertiesHC01DeniedInvalidPreserveState(t *testing.T) {
	initial := hc01InitialValues(5)
	cp, manager, path := hc01Runtime(t, initial)
	changed := hc01Copy(initial)
	changed["hc01.limit"] = float64(17)
	changed["runtime.log.level"] = "changed"
	hc01Write(t, path, changed)
	if err := manager.Reload(); err != nil {
		t.Fatal(err)
	}
	keys := hc01Keys(initial, "hc01.denied")
	reader := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionRead, Resource: "config"})
	admin := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionAdminister, Resource: "*"})
	for _, fixture := range []*controlAuthorizationFixture{reader, admin} {
		fixture.server.cp.runtime = cp.runtime
		fixture.server.cp.registerBuiltinHandlers()
	}
	before := hc01State(t, manager, keys)
	for _, request := range []struct {
		name, method, route, body string
		fixture                   *controlAuthorizationFixture
		status                    int
	}{
		{"denied rollback", http.MethodPost, "/api/v1/config/rollback", `{"version":1}`, reader, http.StatusForbidden},
		{"denied set", http.MethodPost, "/api/v1/config", `{"key":"hc01.denied","value":"must not apply"}`, reader, http.StatusForbidden},
		{"missing version", http.MethodPost, "/api/v1/config/rollback", `{}`, admin, http.StatusBadRequest},
		{"zero version", http.MethodPost, "/api/v1/config/rollback", `{"version":0}`, admin, http.StatusBadRequest},
		{"negative version", http.MethodPost, "/api/v1/config/rollback", `{"version":-1}`, admin, http.StatusBadRequest},
		{"fractional version", http.MethodPost, "/api/v1/config/rollback", `{"version":1.5}`, admin, http.StatusBadRequest},
		{"string version", http.MethodPost, "/api/v1/config/rollback", `{"version":"1"}`, admin, http.StatusBadRequest},
		{"null version", http.MethodPost, "/api/v1/config/rollback", `{"version":null}`, admin, http.StatusBadRequest},
		{"boolean version", http.MethodPost, "/api/v1/config/rollback", `{"version":true}`, admin, http.StatusBadRequest},
		{"inexact version", http.MethodPost, "/api/v1/config/rollback", `{"version":9007199254740992}`, admin, http.StatusBadRequest},
		{"missing history version", http.MethodPost, "/api/v1/config/rollback", `{"version":9999}`, admin, 0},
		{"preview array", http.MethodPost, "/api/v1/config/preview", `[]`, admin, http.StatusBadRequest},
		{"preview malformed", http.MethodPost, "/api/v1/config/preview", `{"hc01.limit":`, admin, http.StatusBadRequest},
	} {
		t.Run(request.name, func(t *testing.T) {
			response := request.fixture.request(request.method, request.route, request.body)
			if request.status != 0 && response.Code != request.status || response.Code < 400 || response.Code >= 600 {
				t.Fatalf("status %d, expected rejection %d: %s", response.Code, request.status, response.Body.String())
			}
			if after := hc01State(t, manager, keys); after != before {
				t.Fatalf("rejected request mutated state/history\nbefore %s\nafter %s", before, after)
			}
			hc01AssertValues(t, manager.Snapshot(), changed, keys)
			hc01AssertMetadata(t, cp, 2, 9)
		})
	}
	for _, value := range []interface{}{float64(0), float64(-4), "not a number"} {
		body, err := json.Marshal(map[string]interface{}{"hc01.limit": value})
		if err != nil {
			t.Fatal(err)
		}
		response := reader.request(http.MethodPost, "/api/v1/config/preview", string(body))
		var envelope struct {
			Payload struct {
				Valid  bool     `json:"valid"`
				Errors []string `json:"errors"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusOK || envelope.Payload.Valid || len(envelope.Payload.Errors) == 0 {
			t.Fatalf("invalid preview accepted: %d %s", response.Code, response.Body.String())
		}
		if after := hc01State(t, manager, keys); after != before {
			t.Fatal("invalid preview mutated configuration/history")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cp.Dispatcher().Dispatch(ctx, &ManagementRequest{
		Command: "config.rollback", Payload: map[string]interface{}{"version": float64(1)},
	}); err == nil {
		t.Fatal("cancelled rollback succeeded")
	}
	invalid := hc01Copy(changed)
	invalid["hc01.limit"] = float64(-1)
	hc01Write(t, path, invalid)
	if err := manager.Reload(); err == nil {
		t.Fatal("invalid source reload succeeded")
	}
	if after := hc01State(t, manager, keys); after != before {
		t.Fatal("cancelled rollback or invalid reload mutated configuration/history")
	}
	// Rejection checks must not pass merely because no real handler is wired.
	response := admin.request(http.MethodPost, "/api/v1/config/rollback", `{"version":1}`)
	if response.Code != http.StatusOK {
		t.Fatalf("authorized rollback failed: %d %s", response.Code, response.Body.String())
	}
	hc01AssertValues(t, manager.Snapshot(), initial, keys)
	hc01AssertMetadata(t, cp, 3, 9)
}

func hc01InitialValues(limit float64) map[string]interface{} {
	return map[string]interface{}{
		"runtime.scheduler.workers":     float64(2),
		"runtime.scheduler.local_queue": float64(32),
		"runtime.shutdown.timeout":      "7s",
		"runtime.task.deadline":         "2m",
		"runtime.health.interval":       "3s",
		"runtime.metrics.port":          float64(9090),
		"runtime.log.level":             "info",
		"runtime.plugin.dir":            "hc01-plugins",
		"runtime.plugin.autoload":       true,
		"hc01.limit":                    limit,
		"hc01.keep":                     "unchanged",
	}
}

func hc01Runtime(t *testing.T, values map[string]interface{}) (*ControlPlane, *config.Manager, string) {
	t.Helper()
	// Tests deliberately run serially: inherited FABRIC overrides must not turn
	// the file fixtures into machine-dependent state. Restore every removed key.
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(key, "FABRIC") {
			continue
		}
		t.Cleanup(func() {
			if err := os.Setenv(key, value); err != nil {
				t.Errorf("restore fixture environment: %v", err)
			}
		})
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "hc01.json")
	hc01Write(t, path, values)
	fr, err := api.NewRuntimeBuilder("hc01").WithConfig(path).Build()
	if err != nil {
		t.Fatal(err)
	}
	manager := fr.Config()
	t.Cleanup(manager.Close)
	if err := manager.RegisterSchema(config.ConfigSchema{
		Component: "hc01",
		Fields: map[string]config.FieldSchema{
			"limit": {Required: true, Validation: func(value interface{}) error {
				number, ok := value.(float64)
				if !ok || number <= 0 {
					return fmt.Errorf("limit must be a positive number")
				}
				return nil
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := manager.Init(); err != nil {
		t.Fatal(err)
	}
	manager.InitHistory(32)
	cp := &ControlPlane{runtime: fr, dispatcher: NewCommandDispatcher()}
	cp.registerBuiltinHandlers()
	return cp, manager, path
}

func hc01Copy(values map[string]interface{}) map[string]interface{} {
	result := make(map[string]interface{}, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

func hc01Keys(values map[string]interface{}, extra ...string) []string {
	keys := make([]string, 0, len(values)+len(extra))
	for key := range values {
		keys = append(keys, key)
	}
	return append(keys, extra...)
}

func hc01Write(t *testing.T, path string, values map[string]interface{}) {
	t.Helper()
	data, err := json.Marshal(values)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func hc01Dispatch(t *testing.T, cp *ControlPlane, command string, payload interface{}) *ManagementResponse {
	t.Helper()
	response, err := cp.Dispatcher().Dispatch(context.Background(), &ManagementRequest{Command: command, Payload: payload})
	if err != nil || response == nil || response.Status != "ok" {
		t.Fatalf("%s: response=%+v error=%v", command, response, err)
	}
	return response
}

func hc01AssertValues(t *testing.T, snapshot *config.ConfigSnapshot, want map[string]interface{}, keys []string) {
	t.Helper()
	if snapshot == nil {
		t.Fatal("missing configuration snapshot")
	}
	for _, key := range keys {
		if got := snapshot.Get(key); !reflect.DeepEqual(got, want[key]) {
			t.Fatalf("%s = %#v, want %#v", key, got, want[key])
		}
	}
}

func hc01AssertDiff(t *testing.T, payload interface{}, want []config.ConfigDiff) {
	t.Helper()
	got, ok := payload.([]config.ConfigDiff)
	if !ok || len(got) != len(want) {
		t.Fatalf("diff = %#v, want %#v", payload, want)
	}
	byKey := make(map[string]config.ConfigDiff, len(got))
	for _, diff := range got {
		if _, duplicate := byKey[diff.Field]; duplicate {
			t.Fatalf("duplicate diff field %q", diff.Field)
		}
		byKey[diff.Field] = diff
	}
	for _, diff := range want {
		if actual, ok := byKey[diff.Field]; !ok || !reflect.DeepEqual(actual, diff) {
			t.Fatalf("diff[%s] = %#v, want %#v", diff.Field, actual, diff)
		}
	}
}

func hc01AssertMetadata(t *testing.T, cp *ControlPlane, version uint64, keys int) {
	t.Helper()
	// Preserve config.export's existing count of the nine public known keys.
	// Additional custom fixture keys are verified through snapshots and diffs.
	data, err := json.Marshal(hc01Dispatch(t, cp, "config.export", nil).Payload)
	if err != nil {
		t.Fatal(err)
	}
	var metadata struct {
		Version *uint64 `json:"version"`
		Keys    *int    `json:"keys"`
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.Version == nil || metadata.Keys == nil || *metadata.Version != version || *metadata.Keys != keys {
		t.Fatalf("export = %s, want version=%d known keys=%d", data, version, keys)
	}
	if cp.runtime.Config().Version() != version {
		t.Fatalf("manager version = %d, want %d", cp.runtime.Config().Version(), version)
	}
	valid, ok := hc01Dispatch(t, cp, "config.validate", nil).Payload.(map[string]string)
	if !ok || valid["valid"] != "true" {
		t.Fatalf("validation = %#v", valid)
	}
}

func hc01State(t *testing.T, manager *config.Manager, keys []string) string {
	t.Helper()
	read := func(snapshot *config.ConfigSnapshot) map[string]interface{} {
		values := make(map[string]interface{}, len(keys))
		for _, key := range keys {
			values[key] = snapshot.Get(key)
		}
		return values
	}
	type historicalState struct {
		Version   uint64
		Timestamp int64
		Reason    string
		Values    map[string]interface{}
	}
	var history []historicalState
	for _, entry := range manager.History().List() {
		history = append(history, historicalState{entry.Version, entry.Timestamp.UnixNano(), entry.Reason, read(entry.Snapshot)})
	}
	data, err := json.Marshal(struct {
		Version uint64
		Values  map[string]interface{}
		History []historicalState
		Count   int
	}{manager.Version(), read(manager.Snapshot()), history, manager.History().Count()})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
