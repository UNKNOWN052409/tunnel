package observability

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Data Type Identifiers
// ──────────────────────────────────────────────

// DataType identifies the type of data subject to retention policies.
type DataType int8

const (
	DataTypeLogs        DataType = 0
	DataTypeMetrics     DataType = 1
	DataTypeTraces      DataType = 2
	DataTypeProfiles    DataType = 3
	DataTypeEvents      DataType = 4
	DataTypeSnapshots   DataType = 5
	DataTypePerformance DataType = 6
	DataTypeAlerts      DataType = 7
)

func (d DataType) String() string {
	switch d {
	case DataTypeLogs:
		return "logs"
	case DataTypeMetrics:
		return "metrics"
	case DataTypeTraces:
		return "traces"
	case DataTypeProfiles:
		return "profiles"
	case DataTypeEvents:
		return "events"
	case DataTypeSnapshots:
		return "snapshots"
	case DataTypePerformance:
		return "performance"
	case DataTypeAlerts:
		return "alerts"
	default:
		return "unknown"
	}
}

// ──────────────────────────────────────────────
// Retention Policy
// ──────────────────────────────────────────────

// RetentionPolicy defines how long and how much of a data type to keep.
type RetentionPolicy struct {
	DataType        DataType      `json:"data_type"`
	MaxAge          time.Duration `json:"max_age"`          // entries older than this are purged
	MaxCount        int           `json:"max_count"`         // max entries to retain (0 = unlimited)
	CompressAfter   time.Duration `json:"compress_after"`    // compress entries older than this
	Compression     bool          `json:"compression"`       // enable gzip compression for archived data
	ArchiveOnPurge  bool          `json:"archive_on_purge"`  // compress before purging (lossless)
}

// DefaultRetentionPolicies returns sensible default retention policies.
func DefaultRetentionPolicies() []RetentionPolicy {
	return []RetentionPolicy{
		{DataType: DataTypeLogs, MaxAge: 1 * time.Hour, MaxCount: 10000, CompressAfter: 30 * time.Minute, Compression: true, ArchiveOnPurge: false},
		{DataType: DataTypeMetrics, MaxAge: 1 * time.Hour, MaxCount: 100000, Compression: false, ArchiveOnPurge: false},
		{DataType: DataTypeTraces, MaxAge: 30 * time.Minute, MaxCount: 5000, Compression: true, ArchiveOnPurge: true},
		{DataType: DataTypeProfiles, MaxAge: 1 * time.Hour, MaxCount: 100, Compression: true, ArchiveOnPurge: true},
		{DataType: DataTypeEvents, MaxAge: 30 * time.Minute, MaxCount: 10000, CompressAfter: 15 * time.Minute, Compression: true, ArchiveOnPurge: false},
		{DataType: DataTypeSnapshots, MaxAge: 2 * time.Hour, MaxCount: 100, Compression: true, ArchiveOnPurge: true},
		{DataType: DataTypePerformance, MaxAge: 1 * time.Hour, MaxCount: 10000, Compression: true, ArchiveOnPurge: true},
		{DataType: DataTypeAlerts, MaxAge: 24 * time.Hour, MaxCount: 10000, Compression: true, ArchiveOnPurge: true},
	}
}

// ──────────────────────────────────────────────
// Compressor
// ──────────────────────────────────────────────

// Compressor provides gzip compression for archived observability data.
type Compressor struct{}

// NewCompressor creates a compressor.
func NewCompressor() *Compressor { return &Compressor{} }

// Compress compresses data using gzip.
func (c *Compressor) Compress(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		return nil, fmt.Errorf("compress: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("compress close: %w", err)
	}
	return buf.Bytes(), nil
}

// Decompress decompresses gzip-compressed data.
func (c *Compressor) Decompress(data []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("decompress reader: %w", err)
	}
	defer r.Close()

	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		return nil, fmt.Errorf("decompress: %w", err)
	}
	return buf.Bytes(), nil
}

// ──────────────────────────────────────────────
// Archive Entry
// ──────────────────────────────────────────────

// ArchivedData holds compressed observability data with metadata.
type ArchivedData struct {
	DataType   DataType      `json:"data_type"`
	ArchivedAt time.Time     `json:"archived_at"`
	OriginalSize int         `json:"original_size"`
	CompressedSize int       `json:"compressed_size"`
	Data        []byte       `json:"data,omitempty"`
	Compressed  bool         `json:"compressed"`
}

// ──────────────────────────────────────────────
// Retention Manager
// ──────────────────────────────────────────────

// RetentionManager manages data retention policies, compression, archiving,
// and periodic cleanup of observability data.
type RetentionManager struct {
	mu          sync.RWMutex
	policies    map[DataType]RetentionPolicy
	archives    []ArchivedData
	maxArchives int
	compressor  *Compressor

	// Hooks for data cleanup — called by Purge
	cleanupHooks map[DataType][]func(RetentionPolicy) int

	running     atomic.Bool
	stopCh      chan struct{}
	interval    time.Duration
	purgeCount  atomic.Int64
	archiveSize atomic.Int64
}

// NewRetentionManager creates a retention manager with default policies.
func NewRetentionManager(cleanupInterval time.Duration, maxArchives int) *RetentionManager {
	if cleanupInterval <= 0 {
		cleanupInterval = 5 * time.Minute
	}
	if maxArchives <= 0 {
		maxArchives = 100
	}
	rm := &RetentionManager{
		policies:    make(map[DataType]RetentionPolicy),
		archives:    make([]ArchivedData, 0, maxArchives),
		maxArchives: maxArchives,
		compressor:  NewCompressor(),
		cleanupHooks: make(map[DataType][]func(RetentionPolicy) int),
		stopCh:      make(chan struct{}),
		interval:    cleanupInterval,
	}

	// Apply defaults
	for _, p := range DefaultRetentionPolicies() {
		rm.policies[p.DataType] = p
	}

	return rm
}

// SetPolicy sets a retention policy for a data type.
func (rm *RetentionManager) SetPolicy(policy RetentionPolicy) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.policies[policy.DataType] = policy
}

// GetPolicy returns the policy for a data type.
func (rm *RetentionManager) GetPolicy(dataType DataType) (RetentionPolicy, bool) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	p, ok := rm.policies[dataType]
	return p, ok
}

// ListPolicies returns all retention policies.
func (rm *RetentionManager) ListPolicies() []RetentionPolicy {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	result := make([]RetentionPolicy, 0, len(rm.policies))
	for _, p := range rm.policies {
		result = append(result, p)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].DataType < result[j].DataType
	})
	return result
}

// RegisterCleanupHook registers a function to be called during purge
// for a specific data type. The function receives the current policy and
// should return the number of items purged.
func (rm *RetentionManager) RegisterCleanupHook(dataType DataType, hook func(RetentionPolicy) int) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.cleanupHooks[dataType] = append(rm.cleanupHooks[dataType], hook)
}

// Start begins periodic cleanup.
func (rm *RetentionManager) Start() {
	if rm.running.Load() {
		return
	}
	rm.running.Store(true)
	rm.stopCh = make(chan struct{})
	go rm.run()
}

// Stop terminates periodic cleanup.
func (rm *RetentionManager) Stop() {
	if !rm.running.Load() {
		return
	}
	rm.running.Store(false)
	close(rm.stopCh)
}

// PurgeNow runs an immediate cleanup of all data types per their policies.
// Returns total number of items purged across all hooks.
func (rm *RetentionManager) PurgeNow() int {
	rm.mu.RLock()
	types := make([]DataType, 0, len(rm.cleanupHooks))
	for dt := range rm.cleanupHooks {
		types = append(types, dt)
	}
	policies := make(map[DataType]RetentionPolicy, len(rm.policies))
	for k, v := range rm.policies {
		policies[k] = v
	}
	hooks := make(map[DataType][]func(RetentionPolicy) int, len(rm.cleanupHooks))
	for k, v := range rm.cleanupHooks {
		hooks[k] = v
	}
	rm.mu.RUnlock()

	total := 0
	for _, dt := range types {
		policy, ok := policies[dt]
		if !ok {
			continue
		}
		for _, hook := range hooks[dt] {
			total += hook(policy)
		}
	}
	rm.purgeCount.Add(int64(total))
	return total
}

func (rm *RetentionManager) run() {
	ticker := time.NewTicker(rm.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			rm.PurgeNow()
		case <-rm.stopCh:
			return
		}
	}
}

// Archive compresses and stores data for long-term retention.
func (rm *RetentionManager) Archive(dataType DataType, data []byte) error {
	originalSize := len(data)

	var archived []byte
	var compressed bool

	policy, ok := rm.GetPolicy(dataType)
	if ok && policy.Compression {
		compressedData, err := rm.compressor.Compress(data)
		if err != nil {
			return fmt.Errorf("archive compress: %w", err)
		}
		archived = compressedData
		compressed = true
	} else {
		archived = make([]byte, len(data))
		copy(archived, data)
	}

	entry := ArchivedData{
		DataType:      dataType,
		ArchivedAt:    time.Now(),
		OriginalSize:  originalSize,
		CompressedSize: len(archived),
		Data:          archived,
		Compressed:    compressed,
	}

	rm.mu.Lock()
	rm.archives = append(rm.archives, entry)
	rm.archiveSize.Add(int64(len(archived)))
	if len(rm.archives) > rm.maxArchives {
		rm.archives = rm.archives[1:]
	}
	rm.mu.Unlock()

	return nil
}

// ListArchives returns metadata for all archives.
func (rm *RetentionManager) ListArchives(dataType DataType) []ArchivedData {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	result := make([]ArchivedData, 0)
	for _, a := range rm.archives {
		if dataType < 0 || a.DataType == dataType {
			// Return copy without data for listing
			result = append(result, ArchivedData{
				DataType:      a.DataType,
				ArchivedAt:    a.ArchivedAt,
				OriginalSize:  a.OriginalSize,
				CompressedSize: a.CompressedSize,
				Compressed:    a.Compressed,
			})
		}
	}
	return result
}

// ExportJSON serializes archives to JSON format for external consumption.
func (rm *RetentionManager) ExportJSON(dataType DataType) ([]byte, error) {
	archives := rm.ListArchives(dataType)
	return json.Marshal(archives)
}

// ImportJSON deserializes archived data from JSON.
func (rm *RetentionManager) ImportJSON(data []byte) error {
	var archives []ArchivedData
	if err := json.Unmarshal(data, &archives); err != nil {
		return fmt.Errorf("import json: %w", err)
	}

	rm.mu.Lock()
	rm.archives = append(rm.archives, archives...)
	if len(rm.archives) > rm.maxArchives {
		rm.archives = rm.archives[len(rm.archives)-rm.maxArchives:]
	}
	rm.mu.Unlock()
	return nil
}

// Stats returns retention manager statistics.
func (rm *RetentionManager) Stats() (purged int64, archivedBytes int64, archiveCount int) {
	rm.mu.RLock()
	archiveCount = len(rm.archives)
	rm.mu.RUnlock()
	return rm.purgeCount.Load(), rm.archiveSize.Load(), archiveCount
}

// Ensure no unused imports.
var _ = fmt.Sprintf
