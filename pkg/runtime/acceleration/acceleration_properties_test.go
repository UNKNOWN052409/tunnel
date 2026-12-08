package acceleration

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
)

type accelerationHintProbe interface {
	Accelerator
	DetectionHints() []string
}

// Positive platform hints are deliberately injected without provisioning any
// executor. They must never turn an arbitrary byte copy into hardware success.
func TestDetectionHintsCannotProvisionHardwareExecution(t *testing.T) {
	cases := []struct {
		acc   accelerationHintProbe
		hints []string
	}{
		{&SIMDVectorAccelerator{baseAccelerator: baseAccelerator{name: "simd_vector", available: true,
			fallback: &softwareVectorAccelerator{}}, vectorWidth: 512,
			hasAVX512: true, hasAVX2: true, hasAVX: true, hasSSE4: true, hasNEON: true, hasSVE: true},
			[]string{"avx", "avx2", "avx512f", "neon", "sse4", "sve"}},
		{&KernelBypassAccelerator{baseAccelerator: baseAccelerator{name: "kernel_bypass", available: true,
			fallback: &softwareSocketAccelerator{}}, hasXDP: true, hasAFXDP: true, hasDPDK: true},
			[]string{"af_xdp_kernel_hint", "dpdk_hint", "xdp_kernel_hint"}},
		{&ZeroCopyAccelerator{baseAccelerator: baseAccelerator{name: "zero_copy", available: true,
			fallback: &softwareCopyAccelerator{}}, hasSendfile: true, hasSplice: true, hasCopyFileRange: true},
			[]string{"copy_file_range_platform_hint", "sendfile_platform_hint", "splice_platform_hint"}},
		{&NICOffloadAccelerator{baseAccelerator: baseAccelerator{name: "nic_offload", available: true,
			fallback: &softwareOffloadAccelerator{}}, nicsWithOffload: 3}, []string{"tso_sysfs_hint_nics=3"}},
		{&AsyncIOAccelerator{baseAccelerator: baseAccelerator{name: "async_io", available: true,
			fallback: &goroutineAsyncIOAccelerator{}}, hasIOUring: true, hasIOCP: true, hasKqueue: true},
			[]string{"io_uring_kernel_hint", "iocp_platform_hint", "kqueue_platform_hint"}},
	}
	for _, tc := range cases {
		t.Run(tc.acc.Name(), func(t *testing.T) {
			if tc.acc.Available() {
				t.Fatal("platform hints enabled an unprovisioned executor")
			}
			hints := tc.acc.DetectionHints()
			if !reflect.DeepEqual(hints, tc.hints) {
				t.Fatalf("detector metadata was lost: got %v want %v", hints, tc.hints)
			}
			hints[0] = "caller mutation"
			if got := tc.acc.DetectionHints(); !reflect.DeepEqual(got, tc.hints) {
				t.Fatalf("caller mutated detector metadata: %v", got)
			}

			for _, input := range [][]byte{nil, {}, {0, 255, 1, 128}, bytes.Repeat([]byte{7}, 4097)} {
				before := append([]byte(nil), input...)
				for _, opts := range []map[string]interface{}{nil, {"operation": "copy"}, {"operation": "checksum"}} {
					result, err := tc.acc.Execute(input, opts)
					assertUnsupportedExecution(t, tc.acc.Name(), result, err)
					if !bytes.Equal(input, before) {
						t.Fatal("unsupported operation modified caller input")
					}
				}
			}

			am := NewAccelerationManager()
			am.Register(tc.acc)
			executor, result, err := am.Execute(tc.acc.Name(), []byte{1, 2, 3}, nil)
			if tc.acc.Name() == "zero_copy" {
				if err != nil || executor != tc.acc.Fallback() || !bytes.Equal(result, []byte{1, 2, 3}) {
					t.Fatalf("software copy attributed incorrectly: executor=%v result=%x err=%v", executor, result, err)
				}
			} else {
				assertUnsupportedExecution(t, tc.acc.Name(), result, err)
				if executor != nil || am.BestAccelerator(tc.acc.Name()) != nil {
					t.Fatal("manager selected an unimplemented execution path")
				}
			}
		})
	}
}

func assertSoftwareCopyOwnership(t *testing.T, am *AccelerationManager, input []byte) {
	t.Helper()
	input = bytes.Clone(input) // Keep fuzz corpus storage separate from mutation probes.
	before := append([]byte(nil), input...)
	executor, output, err := am.Execute("zero_copy", input, nil)
	if err != nil || executor != am.Get("zero_copy").Fallback() || !bytes.Equal(output, before) {
		t.Fatalf("copy/attribution failed: executor=%v err=%v input length=%d output length=%d", executor, err, len(input), len(output))
	}
	_, second, err := am.Execute("zero_copy", input, map[string]interface{}{})
	if err != nil || !bytes.Equal(second, before) {
		t.Fatalf("second software copy failed: %v", err)
	}
	if len(input) == 0 {
		return
	}
	output[0] ^= 0xff
	output[len(output)-1] ^= 0x55
	if !bytes.Equal(input, before) || !bytes.Equal(second, before) {
		t.Fatal("returned result aliases caller input or another result")
	}
	outputBeforeInputMutation := append([]byte(nil), output...)
	input[0] ^= 0x80
	if !bytes.Equal(output, outputBeforeInputMutation) || !bytes.Equal(second, before) {
		t.Fatal("caller input mutation changed an owned result")
	}
}

func TestSoftwareCopyFallbackOwnsResults(t *testing.T) {
	am := NewAccelerationManager()
	for seed := int64(0); seed < 5; seed++ {
		rng := rand.New(rand.NewSource(seed))
		for _, size := range []int{0, 1, 15, 1024, 4096, 65537} {
			input := make([]byte, size)
			if _, err := rng.Read(input); err != nil {
				t.Fatal(err)
			}
			assertSoftwareCopyOwnership(t, am, input)
		}
	}
	assertSoftwareCopyOwnership(t, am, nil)
}

func FuzzSoftwareCopyFallbackOwnership(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 255, 128, 1})
	f.Add(bytes.Repeat([]byte{0xaa, 0x55}, 32769))
	am := NewAccelerationManager()
	f.Fuzz(func(t *testing.T, input []byte) {
		assertSoftwareCopyOwnership(t, am, input)
	})
}

func TestSoftwareCopyFallbackRejectsUnimplementedOptions(t *testing.T) {
	am := NewAccelerationManager()
	input := []byte{0, 1, 2, 255}
	for _, opts := range []map[string]interface{}{
		{"operation": "checksum"}, {"operation": "sendfile"}, {"operation": "af_xdp"},
		{"operation": "copy"}, {"async": true}, {"unknown": nil},
	} {
		before := append([]byte(nil), input...)
		executor, output, err := am.Execute("zero_copy", input, opts)
		assertUnsupportedExecution(t, "zero_copy_fallback", output, err)
		if executor != am.Get("zero_copy").Fallback() || !bytes.Equal(input, before) {
			t.Fatalf("rejected operation changed ownership or attribution: executor=%v", executor)
		}
	}
	executions, fallbacks := am.Stats()
	if executions != 6 || fallbacks != 6 || am.FallbackStats()["zero_copy"] != 6 {
		t.Fatalf("attempt counts must include failures: %d executions, %d fallbacks", executions, fallbacks)
	}
}

func TestConcurrentSoftwareFallbackAttributionAndStats(t *testing.T) {
	const workers, calls = 8, 32
	am := NewAccelerationManager()
	fallback := am.Get("zero_copy").Fallback()
	failures := make(chan error, workers)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for call := 0; call < calls; call++ {
				input := bytes.Repeat([]byte{byte(worker), byte(call)}, 128+call)
				executor, output, err := am.Execute("zero_copy", input, nil)
				if err != nil || executor != fallback || !bytes.Equal(output, input) {
					failures <- fmt.Errorf("worker %d call %d: executor=%v err=%v", worker, call, executor, err)
					return
				}
				first := input[0]
				output[0] ^= 0xff
				if input[0] != first {
					failures <- fmt.Errorf("worker %d result aliases input", worker)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	want := int64(workers * calls)
	executions, fallbacks := am.Stats()
	if executions != want || fallbacks != want || am.FallbackStats()["zero_copy"] != want {
		t.Errorf("actual software requests counted incorrectly: executions=%d fallbacks=%d per-capability=%d want=%d",
			executions, fallbacks, am.FallbackStats()["zero_copy"], want)
	}
}

type failingAccelerationProbe struct {
	mockAccelerator
	failure error
}

func (a *failingAccelerationProbe) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return nil, a.failure
}

func TestManagerPreservesActualExecutionFailure(t *testing.T) {
	failure := errors.New("actual executor failure")
	acc := &failingAccelerationProbe{mockAccelerator: mockAccelerator{name: "failing_executor", avail: true}, failure: failure}
	am := NewAccelerationManager()
	am.Register(acc)
	executor, output, err := am.Execute(acc.Name(), []byte{1}, nil)
	if executor != acc || output != nil || !errors.Is(err, failure) || errors.Is(err, ErrUnsupported) {
		t.Fatalf("actual attempted executor/failure was replaced: executor=%v output=%x err=%v", executor, output, err)
	}
	requests, fallbacks := am.Stats()
	if requests != 1 || fallbacks != 0 {
		t.Fatalf("failed request counted as %d requests/%d fallbacks", requests, fallbacks)
	}
}
