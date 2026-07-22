package observability

import (
	"bytes"
	"fmt"
	"runtime"
	"runtime/pprof"
	"runtime/metrics"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Profile Types
// ──────────────────────────────────────────────

// ProfileKind identifies the type of profile.
type ProfileKind int8

const (
	ProfileCPU         ProfileKind = iota // CPU profile (pprof)
	ProfileMemory                         // Heap memory profile
	ProfileAllocation                     // Allocation profile (pprof allocs)
	ProfileBlock                          // Blocking profile
	ProfileMutex                          // Mutex contention profile
	ProfileGoroutine                      // Goroutine profile
	ProfileThread                         // Thread creation profile
)

func (k ProfileKind) String() string {
	switch k {
	case ProfileCPU:
		return "cpu"
	case ProfileMemory:
		return "memory"
	case ProfileAllocation:
		return "allocation"
	case ProfileBlock:
		return "block"
	case ProfileMutex:
		return "mutex"
	case ProfileGoroutine:
		return "goroutine"
	case ProfileThread:
		return "thread"
	default:
		return "unknown"
	}
}

// ProfileMetadata describes a captured profile.
type ProfileMetadata struct {
	Kind      ProfileKind `json:"kind"`
	StartTime time.Time   `json:"start_time"`
	Duration  time.Duration `json:"duration"`
	Size      int         `json:"size_bytes"`
	Label     string      `json:"label,omitempty"`
}

// ProfileData holds a captured profile with metadata.
type ProfileData struct {
	Metadata ProfileMetadata `json:"metadata"`
	Data     []byte          `json:"data,omitempty"` // pprof-encoded binary data
}

// ──────────────────────────────────────────────
// Profile Store (ring buffer)
// ──────────────────────────────────────────────

// ProfileStore maintains a ring buffer of captured profiles.
type ProfileStore struct {
	mu       sync.RWMutex
	profiles []ProfileData
	maxSize  int
	nextIdx  int
	count    int
	emitted  atomic.Int64
	dropped  atomic.Int64
}

// NewProfileStore creates a profile store with the given max capacity.
func NewProfileStore(maxSize int) *ProfileStore {
	if maxSize <= 0 {
		maxSize = 50 // profiles are large, keep small by default
	}
	return &ProfileStore{
		profiles: make([]ProfileData, maxSize),
		maxSize:  maxSize,
	}
}

// Record stores a profile in the ring buffer.
func (ps *ProfileStore) Record(p ProfileData) {
	ps.mu.Lock()
	ps.profiles[ps.nextIdx] = p
	ps.nextIdx = (ps.nextIdx + 1) % ps.maxSize
	if ps.count < ps.maxSize {
		ps.count++
	}
	ps.emitted.Add(1)
	ps.mu.Unlock()
}

// List returns profile metadata for all stored profiles.
func (ps *ProfileStore) List() []ProfileMetadata {
	ps.mu.RLock()
	defer ps.mu.RUnlock()

	result := make([]ProfileMetadata, 0, ps.count)
	for i := 0; i < ps.count; i++ {
		idx := (ps.nextIdx - 1 - i + ps.maxSize) % ps.maxSize
		result = append(result, ps.profiles[idx].Metadata)
	}
	return result
}

// Get returns a profile by its index in the list (0 = most recent).
func (ps *ProfileStore) Get(index int) (ProfileData, bool) {
	ps.mu.RLock()
	defer ps.mu.RUnlock()

	if index < 0 || index >= ps.count {
		return ProfileData{}, false
	}
	idx := (ps.nextIdx - 1 - index + ps.maxSize) % ps.maxSize
	return ps.profiles[idx], true
}

// Stats returns store statistics.
func (ps *ProfileStore) Stats() (stored, emitted, dropped int64) {
	ps.mu.RLock()
	stored = int64(ps.count)
	ps.mu.RUnlock()
	return stored, ps.emitted.Load(), ps.dropped.Load()
}

// ──────────────────────────────────────────────
// CPU Profiler
// ──────────────────────────────────────────────

// CPUProfiler captures CPU profiles on demand.
type CPUProfiler struct {
	store     *ProfileStore
	running   atomic.Bool
	stop      chan struct{}
	mu        sync.Mutex
}

// NewCPUProfiler creates a CPU profiler backed by the given store.
func NewCPUProfiler(store *ProfileStore) *CPUProfiler {
	return &CPUProfiler{
		store: store,
		stop:  make(chan struct{}),
	}
}

// ProfileOnce captures a single CPU profile of the given duration.
// Returns the profile data without storing it (caller can store manually).
func (cp *CPUProfiler) ProfileOnce(dur time.Duration) (ProfileData, error) {
	if dur <= 0 {
		dur = 5 * time.Second
	}
	if dur > 60*time.Second {
		dur = 60 * time.Second
	}

	var buf bytes.Buffer
	if err := pprof.StartCPUProfile(&buf); err != nil {
		return ProfileData{}, fmt.Errorf("cpu profile start: %w", err)
	}
	time.Sleep(dur)
	pprof.StopCPUProfile()

	return ProfileData{
		Metadata: ProfileMetadata{
			Kind:      ProfileCPU,
			StartTime: time.Now().Add(-dur),
			Duration:  dur,
			Size:      buf.Len(),
		},
		Data: buf.Bytes(),
	}, nil
}

// Start begins continuous CPU profiling with the given interval.
// Each interval produces one profile snapshot stored in the ring buffer.
func (cp *CPUProfiler) Start(interval time.Duration) {
	if cp.running.Load() {
		return
	}
	cp.running.Store(true)
	cp.stop = make(chan struct{})
	go cp.run(interval)
}

// Stop terminates continuous profiling.
func (cp *CPUProfiler) Stop() {
	if !cp.running.Load() {
		return
	}
	cp.running.Store(false)
	close(cp.stop)
}

func (cp *CPUProfiler) run(interval time.Duration) {
	if interval <= 0 {
		interval = 60 * time.Second
	}
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}

	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		select {
		case <-cp.stop:
			return
		case <-timer.C:
			// Profile for a fraction of the interval
			dur := interval / 4
			if dur > 10*time.Second {
				dur = 10 * time.Second
			}
			if dur < time.Second {
				dur = time.Second
			}
			pd, err := cp.ProfileOnce(dur)
			if err == nil {
				cp.store.Record(pd)
			}
			timer.Reset(interval)
		}
	}
}

// ──────────────────────────────────────────────
// Memory Profiler
// ──────────────────────────────────────────────

// MemoryProfiler captures heap profiles on demand.
type MemoryProfiler struct {
	store *ProfileStore
}

// NewMemoryProfiler creates a memory profiler.
func NewMemoryProfiler(store *ProfileStore) *MemoryProfiler {
	return &MemoryProfiler{store: store}
}

// ProfileHeap captures a heap profile.
func (mp *MemoryProfiler) ProfileHeap() (ProfileData, error) {
	return mp.capture("heap", ProfileMemory)
}

// ProfileAllocs captures an allocation profile.
func (mp *MemoryProfiler) ProfileAllocs() (ProfileData, error) {
	return mp.capture("allocs", ProfileAllocation)
}

func (mp *MemoryProfiler) capture(profileType string, kind ProfileKind) (ProfileData, error) {
	var buf bytes.Buffer
	if err := pprof.Lookup(profileType).WriteTo(&buf, 0); err != nil {
		return ProfileData{}, fmt.Errorf("%s profile: %w", profileType, err)
	}
	return ProfileData{
		Metadata: ProfileMetadata{
			Kind:      kind,
			StartTime: time.Now(),
			Size:      buf.Len(),
		},
		Data: buf.Bytes(),
	}, nil
}

// CaptureAndStore captures a heap profile and stores it.
func (mp *MemoryProfiler) CaptureAndStore() error {
	pd, err := mp.ProfileHeap()
	if err != nil {
		return err
	}
	mp.store.Record(pd)
	return nil
}

// ──────────────────────────────────────────────
// Block & Mutex Profiler
// ──────────────────────────────────────────────

// ContentionProfiler manages block and mutex profiling rates.
type ContentionProfiler struct {
	store      *ProfileStore
	blockRate  int
	mutexRate  int
}

// NewContentionProfiler creates a contention profiler.
// blockRate: sample every N nanoseconds of blocking (0 = off).
// mutexRate: sample every N mutex unlocks (0 = off).
// Defaults: blockRate=10000 (10µs), mutexRate=1000.
func NewContentionProfiler(store *ProfileStore, blockRate, mutexRate int) *ContentionProfiler {
	if blockRate <= 0 {
		blockRate = 10000
	}
	if mutexRate <= 0 {
		mutexRate = 1000
	}
	return &ContentionProfiler{
		store:     store,
		blockRate: blockRate,
		mutexRate: mutexRate,
	}
}

// Start enables block and mutex profiling at configured rates.
func (cp *ContentionProfiler) Start() {
	runtime.SetBlockProfileRate(cp.blockRate)
	runtime.SetMutexProfileFraction(cp.mutexRate)
}

// Stop disables contention profiling.
func (cp *ContentionProfiler) Stop() {
	runtime.SetBlockProfileRate(0)
	runtime.SetMutexProfileFraction(0)
}

// ProfileBlock captures a block profile.
func (cp *ContentionProfiler) ProfileBlock() (ProfileData, error) {
	var buf bytes.Buffer
	if err := pprof.Lookup("block").WriteTo(&buf, 0); err != nil {
		return ProfileData{}, fmt.Errorf("block profile: %w", err)
	}
	return ProfileData{
		Metadata: ProfileMetadata{
			Kind:      ProfileBlock,
			StartTime: time.Now(),
			Size:      buf.Len(),
		},
		Data: buf.Bytes(),
	}, nil
}

// ProfileMutex captures a mutex profile.
func (cp *ContentionProfiler) ProfileMutex() (ProfileData, error) {
	var buf bytes.Buffer
	if err := pprof.Lookup("mutex").WriteTo(&buf, 0); err != nil {
		return ProfileData{}, fmt.Errorf("mutex profile: %w", err)
	}
	return ProfileData{
		Metadata: ProfileMetadata{
			Kind:      ProfileMutex,
			StartTime: time.Now(),
			Size:      buf.Len(),
		},
		Data: buf.Bytes(),
	}, nil
}

// CaptureAndStore captures both block and mutex profiles and stores them.
func (cp *ContentionProfiler) CaptureAndStore() error {
	block, err := cp.ProfileBlock()
	if err != nil {
		return err
	}
	cp.store.Record(block)

	mutex, err := cp.ProfileMutex()
	if err != nil {
		return err
	}
	cp.store.Record(mutex)
	return nil
}

// ──────────────────────────────────────────────
// Goroutine Profiler
// ──────────────────────────────────────────────

// GoroutineProfiler captures goroutine profiles.
type GoroutineProfiler struct {
	store *ProfileStore
}

// NewGoroutineProfiler creates a goroutine profiler.
func NewGoroutineProfiler(store *ProfileStore) *GoroutineProfiler {
	return &GoroutineProfiler{store: store}
}

// Profile captures a full goroutine profile with stack traces.
func (gp *GoroutineProfiler) Profile() (ProfileData, error) {
	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 0); err != nil {
		return ProfileData{}, fmt.Errorf("goroutine profile: %w", err)
	}
	return ProfileData{
		Metadata: ProfileMetadata{
			Kind:      ProfileGoroutine,
			StartTime: time.Now(),
			Size:      buf.Len(),
		},
		Data: buf.Bytes(),
	}, nil
}

// GoroutineCount returns the current number of goroutines.
func GoroutineCount() int {
	return runtime.NumGoroutine()
}

// CaptureAndStore captures a goroutine profile and stores it.
func (gp *GoroutineProfiler) CaptureAndStore() error {
	pd, err := gp.Profile()
	if err != nil {
		return err
	}
	gp.store.Record(pd)
	return nil
}

// ──────────────────────────────────────────────
// Full Profiler (manages all profile types)
// ──────────────────────────────────────────────

// Profiler is the top-level profiling manager that coordinates all
// profile types, stores, and periodic collection.
type Profiler struct {
	Store      *ProfileStore
	CPU        *CPUProfiler
	Memory     *MemoryProfiler
	Contention *ContentionProfiler
	Goroutines *GoroutineProfiler

	// Metrics-based collection
	metricsValues map[string]atomic.Int64
	started       atomic.Bool
	stopCh        chan struct{}
	mu            sync.Mutex
}

// NewProfiler creates a full profiler with default settings.
func NewProfiler(maxProfileCount int) *Profiler {
	if maxProfileCount <= 0 {
		maxProfileCount = 50
	}
	store := NewProfileStore(maxProfileCount)
	return &Profiler{
		Store:         store,
		CPU:           NewCPUProfiler(store),
		Memory:        NewMemoryProfiler(store),
		Contention:    NewContentionProfiler(store, 10000, 1000),
		Goroutines:    NewGoroutineProfiler(store),
		metricsValues: make(map[string]atomic.Int64),
		stopCh:        make(chan struct{}),
	}
}

// Start begins contention profiling. CPU profiling is started separately
// via CPU.Start() if continuous profiling is desired.
func (p *Profiler) Start() {
	if p.started.Load() {
		return
	}
	p.started.Store(true)
	p.Contention.Start()
	p.stopCh = make(chan struct{})
}

// Stop terminates all profiling.
func (p *Profiler) Stop() {
	if !p.started.Load() {
		return
	}
	p.started.Store(false)
	p.CPU.Stop()
	p.Contention.Stop()
	close(p.stopCh)
}

// CaptureAll captures a snapshot of all profile types and stores them.
func (p *Profiler) CaptureAll() error {
	// CPU (short 1s sample)
	cpu, err := p.CPU.ProfileOnce(time.Second)
	if err == nil {
		p.Store.Record(cpu)
	}

	// Memory
	if memPd, err := p.Memory.ProfileHeap(); err == nil {
		p.Store.Record(memPd)
	}

	// Goroutines
	if grPd, err := p.Goroutines.Profile(); err == nil {
		p.Store.Record(grPd)
	}

	// Block + mutex
	if err := p.Contention.CaptureAndStore(); err != nil {
		return err
	}

	return nil
}

// ──────────────────────────────────────────────
// Runtime Metrics Snapshot
// ──────────────────────────────────────────────

// RuntimeMetricsSnapshot captures current runtime metrics using runtime/metrics.
type RuntimeMetricsSnapshot struct {
	Goroutines   uint64  `json:"num_goroutine"`
	CPUs         int     `json:"num_cpu"`
	AllocBytes   uint64  `json:"alloc_bytes"`
	TotalAlloc   uint64  `json:"total_alloc_bytes"`
	SysBytes     uint64  `json:"sys_bytes"`
	Lookups      uint64  `json:"lookups"`
	Mallocs      uint64  `json:"mallocs"`
	Frees        uint64  `json:"frees"`
	HeapAlloc    uint64  `json:"heap_alloc_bytes"`
	HeapSys      uint64  `json:"heap_sys_bytes"`
	HeapIdle     uint64  `json:"heap_idle_bytes"`
	HeapInuse    uint64  `json:"heap_inuse_bytes"`
	HeapReleased uint64  `json:"heap_released_bytes"`
	HeapObjects  uint64  `json:"heap_objects"`
	GCCPUFraction float64 `json:"gc_cpu_fraction"`
	NumGC        uint32  `json:"num_gc"`
	PauseTotalNs uint64  `json:"gc_pause_total_ns"`
	LastGC       string  `json:"last_gc,omitempty"`
}

// CollectRuntimeMetrics returns a snapshot of runtime metrics.
func CollectRuntimeMetrics() RuntimeMetricsSnapshot {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return RuntimeMetricsSnapshot{
		Goroutines:    uint64(runtime.NumGoroutine()),
		CPUs:          runtime.NumCPU(),
		AllocBytes:    m.Alloc,
		TotalAlloc:    m.TotalAlloc,
		SysBytes:      m.Sys,
		Lookups:       m.Lookups,
		Mallocs:       m.Mallocs,
		Frees:         m.Frees,
		HeapAlloc:     m.HeapAlloc,
		HeapSys:       m.HeapSys,
		HeapIdle:      m.HeapIdle,
		HeapInuse:     m.HeapInuse,
		HeapReleased:  m.HeapReleased,
		HeapObjects:   m.HeapObjects,
		GCCPUFraction: m.GCCPUFraction,
		NumGC:         m.NumGC,
		PauseTotalNs:  m.PauseTotalNs,
		LastGC:        time.Unix(0, int64(m.LastGC)).Format(time.RFC3339Nano),
	}
}

// ReadRuntimeMetric reads a single named runtime metric by its key.
// Uses runtime/metrics for stable, low-latency metric access.
// Returns 0 if the metric is not available.
func ReadRuntimeMetric(name string) int64 {
	samples := []metrics.Sample{
		{Name: name},
	}
	metrics.Read(samples)
	if samples[0].Value.Kind() == metrics.KindBad {
		return 0
	}
	return int64(samples[0].Value.Uint64())
}

// ──────────────────────────────────────────────
// Profile Trigger (on-demand signalled via channel)
// ──────────────────────────────────────────────

// ProfileTrigger allows triggering profile captures via a channel.
// Useful for integrating with the alerting system or control plane.
type ProfileTrigger struct {
	profiler *Profiler
	requests chan ProfileKind
	done     chan struct{}
	running  atomic.Bool
}

// NewProfileTrigger creates a profile trigger.
func NewProfileTrigger(profiler *Profiler, bufferSize int) *ProfileTrigger {
	if bufferSize <= 0 {
		bufferSize = 10
	}
	return &ProfileTrigger{
		profiler: profiler,
		requests: make(chan ProfileKind, bufferSize),
		done:     make(chan struct{}),
	}
}

// Start begins processing trigger requests.
func (pt *ProfileTrigger) Start() {
	if pt.running.Load() {
		return
	}
	pt.running.Store(true)
	pt.done = make(chan struct{})
	go pt.run()
}

// Stop terminates trigger processing.
func (pt *ProfileTrigger) Stop() {
	if !pt.running.Load() {
		return
	}
	pt.running.Store(false)
	close(pt.done)
}

// Trigger requests a profile of the given kind to be captured asynchronously.
func (pt *ProfileTrigger) Trigger(kind ProfileKind) {
	select {
	case pt.requests <- kind:
	default:
		// Drop if buffer full — don't block
	}
}

func (pt *ProfileTrigger) run() {
	for {
		select {
		case kind := <-pt.requests:
			pt.capture(kind)
		case <-pt.done:
			return
		}
	}
}

func (pt *ProfileTrigger) capture(kind ProfileKind) {
	switch kind {
	case ProfileCPU:
		pd, err := pt.profiler.CPU.ProfileOnce(5 * time.Second)
		if err == nil {
			pt.profiler.Store.Record(pd)
		}
	case ProfileMemory, ProfileAllocation:
		_ = pt.profiler.Memory.CaptureAndStore()
	case ProfileGoroutine:
		_ = pt.profiler.Goroutines.CaptureAndStore()
	case ProfileBlock, ProfileMutex:
		_ = pt.profiler.Contention.CaptureAndStore()
	}
}

// Ensure all imports used across files.
var _ = sort.Strings
var _ = strings.Builder{}
