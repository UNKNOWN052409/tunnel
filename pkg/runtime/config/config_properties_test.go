package config

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func FuzzConfigIntegerParsing(f *testing.F) {
	for _, v := range []string{"0", " 42 ", "-7", "+8", "12garbage", "12 34", "1.2", "9999999999999999999999999999", ""} {
		f.Add(v, 97)
	}
	f.Fuzz(func(t *testing.T, v string, fallback int) {
		want, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			want = fallback
		}
		s := &ConfigSnapshot{values: map[string]ConfigValue{"n": {Value: v}}}
		if got := s.GetInt("n", fallback); got != want {
			t.Fatalf("GetInt(%q)=%d, want %d", v, got, want)
		}
		// Invalid JSON numbers must also return the caller's fallback.
		s.values["n"] = ConfigValue{Value: json.Number(v)}
		want, err = strconv.Atoi(v)
		if err != nil {
			want = fallback
		}
		if got := s.GetInt("n", fallback); got != want {
			t.Fatalf("GetInt(json.Number(%q))=%d, want %d", v, got, want)
		}
	})
}

func FuzzConfigDiffTypedSymmetry(f *testing.F) {
	f.Add(int64(1), "alpha", "beta")
	f.Add(int64(0), "", "")
	f.Fuzz(func(t *testing.T, n int64, a, b string) {
		old := &ConfigSnapshot{values: map[string]ConfigValue{
			"typed": {Value: n}, "old": {Value: a}, "same": {Value: b},
		}}
		new := &ConfigSnapshot{values: map[string]ConfigValue{
			"typed": {Value: strconv.FormatInt(n, 10)}, "new": {Value: a}, "same": {Value: b},
		}}
		forward, backward := Diff(old, new), Diff(new, old)
		if len(Diff(old, old)) != 0 || len(forward) != 3 || len(backward) != 3 {
			t.Fatal("Diff must detect type changes and have an empty identity")
		}
		for i, d := range forward {
			r := backward[i]
			if i > 0 && forward[i-1].Field >= d.Field {
				t.Fatal("Diff must have a unique, sorted field order")
			}
			if d.Field != r.Field || !reflect.DeepEqual(d.OldValue, r.NewValue) || !reflect.DeepEqual(d.NewValue, r.OldValue) {
				t.Fatal("reversing snapshots must reverse the values")
			}
			if d.Type == DiffChanged && r.Type != DiffChanged || d.Type == DiffAdded && r.Type != DiffRemoved || d.Type == DiffRemoved && r.Type != DiffAdded {
				t.Fatal("reversing snapshots must invert the diff kind")
			}
		}
	})
}

func FuzzConfigHistoryBoundedMonotonic(f *testing.F) {
	f.Add(uint8(4), uint8(20))
	f.Add(uint8(1), uint8(255))
	f.Fuzz(func(t *testing.T, capacity, count uint8) {
		limit := int(capacity) + 1
		h := NewConfigHistory(limit)
		for i := 1; i <= int(count); i++ {
			v := h.Append(&ConfigSnapshot{}, "property")
			if v.Version != uint64(i) || h.Count() > limit {
				t.Fatal("history must be bounded and monotonically numbered")
			}
		}
		list := h.List()
		for i, v := range list {
			if v.Version != uint64(int(count)-i) {
				t.Fatal("history must retain the newest contiguous suffix")
			}
		}
		if int(count) > limit {
			if _, exists := h.Get(uint64(int(count) - limit)); exists {
				t.Fatal("evicted versions must not be accessible")
			}
		}
	})
}

var integerBenchmarkSink int

func BenchmarkConfigIntegerParsing(b *testing.B) {
	for _, method := range []string{"legacy_scan", "snapshot"} {
		b.Run(method, func(b *testing.B) {
			s := &ConfigSnapshot{values: map[string]ConfigValue{"n": {Value: "65536"}}}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if method == "legacy_scan" {
					var n int
					_, _ = fmt.Sscanf("65536", "%d", &n)
					integerBenchmarkSink = n
				} else {
					integerBenchmarkSink = s.GetInt("n", 0)
				}
			}
		})
	}
}
