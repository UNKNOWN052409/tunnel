package config

import (
	"fmt"
	"slices"
	"testing"
)

var diffBenchmarkSink []ConfigDiff

// Preview copies unchanged ConfigValue entries, retaining collection identities.
// Also measure equal collections with different backing storage.
func BenchmarkConfigUnchangedCollections(b *testing.B) {
	for _, size := range []int{1, 64, 2048} {
		values := make([]string, size)
		for i := range values {
			values[i] = fmt.Sprintf("peer-%04d", i)
		}
		for _, shared := range []bool{true, false} {
			other := values
			if !shared {
				other = slices.Clone(values)
			}
			old := &ConfigSnapshot{values: map[string]ConfigValue{"peers": {Value: values}}}
			next := &ConfigSnapshot{values: map[string]ConfigValue{"peers": {Value: other}}}
			b.Run(fmt.Sprintf("entries_%d/shared_%t", size, shared), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					diffBenchmarkSink = Diff(old, next)
				}
				if len(diffBenchmarkSink) != 0 {
					b.Fatal("equal collections must have an empty diff")
				}
			})
		}
	}
}
