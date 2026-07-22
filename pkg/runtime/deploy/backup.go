package deploy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Backup Data Types
// ──────────────────────────────────────────────

// BackupDataType categorizes what is being backed up.
type BackupDataType int8

const (
	BackupConfig    BackupDataType = iota
	BackupPolicies
	BackupKnowledge
	BackupPlugins
	BackupCertificates
	BackupKeys
	BackupRuntimeState
	BackupAuditData
)

func (t BackupDataType) String() string {
	switch t {
	case BackupConfig:
		return "config"
	case BackupPolicies:
		return "policies"
	case BackupKnowledge:
		return "knowledge"
	case BackupPlugins:
		return "plugins"
	case BackupCertificates:
		return "certificates"
	case BackupKeys:
		return "keys"
	case BackupRuntimeState:
		return "runtime-state"
	case BackupAuditData:
		return "audit-data"
	default:
		return "unknown"
	}
}

// ──────────────────────────────────────────────
// Backup Entry
// ──────────────────────────────────────────────

// BackupEntry is a single item within a backup.
type BackupEntry struct {
	DataType  BackupDataType `json:"data_type"`
	Key       string         `json:"key"`
	Data      []byte         `json:"data"`
	Timestamp time.Time      `json:"timestamp"`
	Checksum  string         `json:"checksum,omitempty"`
}

// ──────────────────────────────────────────────
// Backup
// ──────────────────────────────────────────────

// Backup represents a complete backup at a point in time.
type Backup struct {
	ID          string         `json:"id"`
	Version     Version        `json:"version"`
	CreatedAt   time.Time      `json:"created_at"`
	Entries     []BackupEntry  `json:"entries"`
	Compressed  bool           `json:"compressed"`
	Description string         `json:"description,omitempty"`
}

// ──────────────────────────────────────────────
// BackupManager
// ──────────────────────────────────────────────

// BackupManager handles backup creation, restore, versioning, and pruning.
type BackupManager struct {
	mu        sync.RWMutex
	backups   map[string]*Backup
	maxBackups int
	compressor *Compressor
}

// NewBackupManager creates a backup manager.
func NewBackupManager(maxBackups int) *BackupManager {
	if maxBackups <= 0 {
		maxBackups = 10
	}
	return &BackupManager{
		backups:     make(map[string]*Backup),
		maxBackups:  maxBackups,
		compressor:  &Compressor{},
	}
}

// CreateBackup captures a snapshot of the given data and creates a backup.
func (bm *BackupManager) CreateBackup(ctx context.Context, id string, description string, entries []BackupEntry) (*Backup, error) {
	if id == "" {
		id = fmt.Sprintf("backup-%d", time.Now().UnixNano())
	}

	backup := &Backup{
		ID:          id,
		CreatedAt:   time.Now(),
		Entries:     make([]BackupEntry, len(entries)),
		Description: description,
	}

	for i, entry := range entries {
		// Compress large entries
		if len(entry.Data) > 1024 {
			compressed, err := bm.compressor.Compress(entry.Data)
			if err == nil {
				backup.Entries[i] = BackupEntry{
					DataType:  entry.DataType,
					Key:       entry.Key,
					Data:      compressed,
					Timestamp: entry.Timestamp,
				}
				backup.Compressed = true
				continue
			}
		}
		backup.Entries[i] = entry
	}

	bm.mu.Lock()
	bm.backups[id] = backup

	// Evict oldest if over limit
	if len(bm.backups) > bm.maxBackups {
		ids := make([]string, 0, len(bm.backups))
		for bid := range bm.backups {
			ids = append(ids, bid)
		}
		sort.Strings(ids)
		delete(bm.backups, ids[0])
	}
	bm.mu.Unlock()

	return backup, nil
}

// RestoreBackup restores data from a backup, with optional validation.
func (bm *BackupManager) RestoreBackup(ctx context.Context, id string, dataTypes ...BackupDataType) ([]BackupEntry, error) {
	bm.mu.RLock()
	backup, exists := bm.backups[id]
	bm.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("backup %s not found", id)
	}

	// Validate backup integrity
	if err := bm.ValidateBackup(id); err != nil {
		return nil, fmt.Errorf("backup validation failed: %w", err)
	}

	// Filter by data type if specified
	if len(dataTypes) > 0 {
		typeSet := make(map[BackupDataType]bool)
		for _, dt := range dataTypes {
			typeSet[dt] = true
		}
		filtered := make([]BackupEntry, 0)
		for _, entry := range backup.Entries {
			if typeSet[entry.DataType] {
				filtered = append(filtered, entry)
			}
		}

		// Decompress if needed
		if backup.Compressed {
			for i := range filtered {
				decompressed, err := bm.compressor.Decompress(filtered[i].Data)
				if err == nil {
					filtered[i].Data = decompressed
				}
			}
		}

		return filtered, nil
	}

	// Return all entries
	entries := make([]BackupEntry, len(backup.Entries))
	copy(entries, backup.Entries)

	if backup.Compressed {
		for i := range entries {
			decompressed, err := bm.compressor.Decompress(entries[i].Data)
			if err == nil {
				entries[i].Data = decompressed
			}
		}
	}

	return entries, nil
}

// ListBackups returns all stored backups sorted by creation time (newest first).
func (bm *BackupManager) ListBackups() []*Backup {
	bm.mu.RLock()
	defer bm.mu.RUnlock()

	result := make([]*Backup, 0, len(bm.backups))
	for _, b := range bm.backups {
		result = append(result, b)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].CreatedAt.After(result[j].CreatedAt)
	})
	return result
}

// PruneBackups removes backups older than the given duration.
func (bm *BackupManager) PruneBackups(ctx context.Context, olderThan time.Duration) int {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	cutoff := time.Now().Add(-olderThan)
	removed := 0
	for id, b := range bm.backups {
		if b.CreatedAt.Before(cutoff) {
			delete(bm.backups, id)
			removed++
		}
	}
	return removed
}

// ValidateBackup checks the integrity of a stored backup.
func (bm *BackupManager) ValidateBackup(id string) error {
	bm.mu.RLock()
	backup, exists := bm.backups[id]
	bm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("backup %s not found", id)
	}
	if len(backup.Entries) == 0 {
		return fmt.Errorf("backup %s has no entries", id)
	}
	return nil
}

// ExportBackup serializes a backup to JSON.
func (bm *BackupManager) ExportBackup(id string) ([]byte, error) {
	bm.mu.RLock()
	backup, exists := bm.backups[id]
	bm.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("backup %s not found", id)
	}

	return json.MarshalIndent(backup, "", "  ")
}

// ImportBackup loads a backup from JSON bytes.
func (bm *BackupManager) ImportBackup(data []byte) (*Backup, error) {
	var backup Backup
	if err := json.Unmarshal(data, &backup); err != nil {
		return nil, fmt.Errorf("cannot parse backup JSON: %w", err)
	}
	if backup.ID == "" {
		return nil, fmt.Errorf("backup ID is empty")
	}

	bm.mu.Lock()
	bm.backups[backup.ID] = &backup
	bm.mu.Unlock()

	return &backup, nil
}

// ──────────────────────────────────────────────
// Compressor (gzip)
// ──────────────────────────────────────────────

// Compressor provides gzip compression/decompression for backup data.
type Compressor struct{}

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

	result, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("decompress read: %w", err)
	}
	return result, nil
}
