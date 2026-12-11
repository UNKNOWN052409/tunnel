package observability

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

type diagnosticsHistoryPropertyRow struct {
	Values []int
	Labels map[string][]string
}

type diagnosticsHistoryPropertySource struct {
	name    string
	payload interface{}
	err     error
}

func (s *diagnosticsHistoryPropertySource) DiagnosticName() string { return s.name }

func (s *diagnosticsHistoryPropertySource) DiagnosticSnapshot(context.Context) (interface{}, error) {
	return s.payload, s.err
}

func (s *diagnosticsHistoryPropertySource) DiagnosticHealth(context.Context) DiagnosticHealth {
	return DiagnosticHealth{Status: "ok"}
}

func diagnosticsHistoryPropertyPayload() map[string]interface{} {
	return map[string]interface{}{
		"rows": []interface{}{
			map[string]interface{}{
				"values": []int{3, 5},
				"labels": map[string][]string{"zone": {"original"}},
			},
		},
		"typed":     map[string][]int{"workers": {7, 11}},
		"row":       &diagnosticsHistoryPropertyRow{Values: []int{13, 17}, Labels: map[string][]string{"id": {"original"}}},
		"array":     [1][]int{{19, 23}},
		"nil_map":   map[string][]int(nil),
		"nil_slice": []int(nil),
		"timestamp": time.Date(2026, time.December, 8, 1, 2, 3, 456, time.UTC),
	}
}

func diagnosticsHistoryPropertyMutate(payload map[string]interface{}) {
	payload["forged"] = true
	row := payload["rows"].([]interface{})[0].(map[string]interface{})
	row["values"].([]int)[0] = -1
	row["labels"].(map[string][]string)["zone"][0] = "forged"
	payload["typed"].(map[string][]int)["workers"][1] = -2
	typedRow := payload["row"].(*diagnosticsHistoryPropertyRow)
	typedRow.Values[0] = -3
	typedRow.Labels["id"][0] = "forged"
	array := payload["array"].([1][]int)
	array[0][0] = -4
}

func TestDiagnosticsHistoryPropertiesNestedOwnership(t *testing.T) {
	for _, boundary := range []string{"provider", "snapshot", "history"} {
		t.Run(boundary, func(t *testing.T) {
			payload := diagnosticsHistoryPropertyPayload()
			de := NewDiagnosticsEngine(2)
			de.RegisterSubsystem(&diagnosticsHistoryPropertySource{name: "owned", payload: payload})
			de.RegisterSubsystem(&diagnosticsHistoryPropertySource{name: "failed", err: errors.New("expected error")})
			snapshot := de.Snapshot(context.Background())
			untouched := de.RecentSnapshots(1)[0]
			switch boundary {
			case "provider":
				diagnosticsHistoryPropertyMutate(payload)
			case "snapshot":
				diagnosticsHistoryPropertyMutate(snapshot.Subsystems["owned"].(map[string]interface{}))
				snapshot.Subsystems["forged"] = true
				snapshot.Errors[0] = "forged"
			case "history":
				exported := de.RecentSnapshots(1)[0]
				diagnosticsHistoryPropertyMutate(exported.Subsystems["owned"].(map[string]interface{}))
				exported.Subsystems["forged"] = true
				exported.Errors[0] = "forged"
			}
			want := diagnosticsHistoryPropertyPayload()
			for _, retained := range []RuntimeSnapshot{untouched, de.RecentSnapshots(1)[0]} {
				if !reflect.DeepEqual(retained.Subsystems["owned"], want) || len(retained.Subsystems) != 2 ||
					!reflect.DeepEqual(retained.Errors, []string{"failed: expected error"}) {
					t.Fatalf("retained diagnostic history changed after %s mutation: %+v", boundary, retained)
				}
			}
			if boundary != "snapshot" && !reflect.DeepEqual(snapshot.Subsystems["owned"], want) {
				t.Fatalf("returned snapshot did not own its nested payload after %s mutation", boundary)
			}
			if boundary != "provider" && !reflect.DeepEqual(payload, want) {
				t.Fatalf("exported %s mutation escaped into provider data", boundary)
			}
		})
	}
}

func TestDiagnosticsHistoryPropertiesCycles(t *testing.T) {
	payload := map[string]interface{}{"value": "original"}
	payload["self"] = payload
	loop := make([]interface{}, 2)
	loop[0], loop[1] = loop, "original"
	payload["loop"] = loop
	de := NewDiagnosticsEngine(1)
	de.RegisterSubsystem(&diagnosticsHistoryPropertySource{name: "owned", payload: payload})
	snapshot := de.Snapshot(context.Background())
	payload["value"], loop[1] = "provider mutation", "provider mutation"
	exported := snapshot.Subsystems["owned"].(map[string]interface{})
	if exported["value"] != "original" || exported["loop"].([]interface{})[1] != "original" {
		t.Fatal("cyclic snapshot retained a provider-owned map or slice")
	}
	exported["self"].(map[string]interface{})["value"] = "snapshot mutation"
	exportedLoop := exported["loop"].([]interface{})
	exportedLoop[0].([]interface{})[1] = "snapshot mutation"
	if exported["value"] != "snapshot mutation" || exportedLoop[1] != "snapshot mutation" {
		t.Fatal("clone changed the cyclic payload's internal identity")
	}
	retained := de.RecentSnapshots(1)[0].Subsystems["owned"].(map[string]interface{})
	if retained["value"] != "original" || retained["loop"].([]interface{})[1] != "original" {
		t.Fatal("cyclic exported payload rewrote retained history")
	}
}

func TestDiagnosticsHistoryPropertiesConcurrentViews(t *testing.T) {
	de := NewDiagnosticsEngine(1)
	de.RegisterSubsystem(&diagnosticsHistoryPropertySource{name: "owned", payload: diagnosticsHistoryPropertyPayload()})
	de.Snapshot(context.Background())
	const readers = 4
	views := make([]RuntimeSnapshot, readers)
	for i := range views {
		views[i] = de.RecentSnapshots(1)[0]
	}
	start := make(chan struct{})
	var writers sync.WaitGroup
	for i := range views {
		writers.Add(1)
		go func(i int) {
			defer writers.Done()
			values := views[i].Subsystems["owned"].(map[string]interface{})["typed"].(map[string][]int)["workers"]
			<-start
			for j := 0; j < 64; j++ {
				values[0] = -i - j - 1
			}
		}(i)
	}
	close(start)
	writers.Wait()
	retained := de.RecentSnapshots(1)[0].Subsystems["owned"]
	if !reflect.DeepEqual(retained, diagnosticsHistoryPropertyPayload()) {
		t.Fatal("concurrent mutations of exported slices rewrote diagnostic history")
	}
}

func TestDiagnosticsHistoryPropertiesDefinedContainerAliases(t *testing.T) {
	type namedMap map[string]interface{}
	type namedSlice []interface{}
	type node struct {
		Value string
		Self  interface{}
	}
	type namedPointer *node
	type pair struct {
		First  interface{}
		Second interface{}
		Nil    interface{}
	}
	cases := []struct {
		name  string
		build func() pair
		set   func(pair, string)
		check func(*testing.T, pair, string)
	}{
		{
			name: "map",
			build: func() pair {
				value := map[string]interface{}{"value": "original"}
				value["self"] = namedMap(value)
				return pair{First: value, Second: namedMap(value), Nil: namedMap(nil)}
			},
			set: func(value pair, text string) { value.First.(map[string]interface{})["value"] = text },
			check: func(t *testing.T, value pair, want string) {
				t.Helper()
				plain, named := value.First.(map[string]interface{}), value.Second.(namedMap)
				if plain["value"] != want || named["value"] != want || plain["self"].(namedMap)["value"] != want {
					t.Fatalf("defined map views and their cycle did not share the mutation %q", want)
				}
			},
		},
		{
			name: "slice",
			build: func() pair {
				value := make([]interface{}, 2)
				value[0], value[1] = namedSlice(value), "original"
				return pair{First: value, Second: namedSlice(value), Nil: namedSlice(nil)}
			},
			set: func(value pair, text string) { value.First.([]interface{})[1] = text },
			check: func(t *testing.T, value pair, want string) {
				t.Helper()
				plain, named := value.First.([]interface{}), value.Second.(namedSlice)
				if plain[1] != want || named[1] != want || plain[0].(namedSlice)[1] != want {
					t.Fatalf("defined slice views and their cycle did not share the mutation %q", want)
				}
			},
		},
		{
			name: "pointer",
			build: func() pair {
				value := &node{Value: "original"}
				value.Self = namedPointer(value)
				return pair{First: value, Second: namedPointer(value), Nil: namedPointer(nil)}
			},
			set: func(value pair, text string) { value.First.(*node).Value = text },
			check: func(t *testing.T, value pair, want string) {
				t.Helper()
				plain, named := value.First.(*node), value.Second.(namedPointer)
				if plain.Value != want || named.Value != want || plain.Self.(namedPointer).Value != want {
					t.Fatalf("defined pointer views and their cycle did not share the mutation %q", want)
				}
			},
		},
	}
	for _, tc := range cases {
		for _, namedFirst := range []bool{false, true} {
			order := "plain_first"
			if namedFirst {
				order = "named_first"
			}
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				payload := tc.build()
				if namedFirst {
					payload.First, payload.Second = payload.Second, payload.First
				}
				normalize := func(value pair) pair {
					if namedFirst {
						value.First, value.Second = value.Second, value.First
					}
					return value
				}
				check := func(value pair, want string) {
					t.Helper()
					if reflect.TypeOf(value.First) != reflect.TypeOf(payload.First) ||
						reflect.TypeOf(value.Second) != reflect.TypeOf(payload.Second) ||
						reflect.TypeOf(value.Nil) != reflect.TypeOf(payload.Nil) || !reflect.ValueOf(value.Nil).IsNil() {
						t.Fatal("clone changed a defined container type or its typed nil")
					}
					tc.check(t, normalize(value), want)
				}
				de := NewDiagnosticsEngine(1)
				de.RegisterSubsystem(&diagnosticsHistoryPropertySource{name: "owned", payload: payload})
				snapshot := de.Snapshot(context.Background()).Subsystems["owned"].(pair)
				history := de.RecentSnapshots(1)[0].Subsystems["owned"].(pair)
				check(snapshot, "original")
				check(history, "original")
				tc.set(normalize(payload), "provider")
				check(payload, "provider")
				check(snapshot, "original")
				check(history, "original")
				tc.set(normalize(snapshot), "snapshot")
				check(snapshot, "snapshot")
				check(payload, "provider")
				check(history, "original")
				tc.set(normalize(history), "history")
				check(history, "history")
				check(snapshot, "snapshot")
				check(payload, "provider")
				check(de.RecentSnapshots(1)[0].Subsystems["owned"].(pair), "original")
			})
		}
	}
}
