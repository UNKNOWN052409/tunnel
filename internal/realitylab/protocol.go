// Package realitylab contains executable networking hypotheses, not production transports.
package realitylab

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"time"
)

const (
	ProtocolVersion        = 1
	DefaultMaxObject int64 = 64 << 20
	HardMaxObject    int64 = 1 << 30
	DefaultChunkSize int64 = 256 << 10
	MaxChunks              = 4096
	MaxEndpoints           = 32
	MaxConcurrency         = 32
	MaxAttempts            = 8
	MaxJSONBytes     int64 = 2 << 20
)

var ErrCheckpoint = errors.New("prototype stopped at a verified chunk checkpoint")

type Manifest struct {
	Version      int      `json:"version"`
	ObjectSHA256 string   `json:"object_sha256"`
	ETag         string   `json:"etag"`
	Size         int64    `json:"size"`
	ChunkSize    int64    `json:"chunk_size"`
	ChunkSHA256  []string `json:"chunk_sha256"`
}

func validDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	b, err := hex.DecodeString(s)
	return err == nil && hex.EncodeToString(b) == s
}

func (m Manifest) Validate(maxObject int64) error {
	if maxObject <= 0 || maxObject > HardMaxObject {
		return errors.New("invalid object limit")
	}
	if m.Version != ProtocolVersion || !validDigest(m.ObjectSHA256) || m.ETag != `"`+m.ObjectSHA256+`"` {
		return errors.New("invalid object identity or protocol")
	}
	if m.Size < 0 || m.Size > maxObject || m.ChunkSize < 4096 || m.ChunkSize > 4<<20 {
		return errors.New("object or chunk size exceeds bounds")
	}
	n := (m.Size + m.ChunkSize - 1) / m.ChunkSize
	if n > MaxChunks || int64(len(m.ChunkSHA256)) != n {
		return errors.New("invalid chunk count")
	}
	for _, d := range m.ChunkSHA256 {
		if !validDigest(d) {
			return errors.New("invalid chunk digest")
		}
	}
	return nil
}

func (m Manifest) chunkLength(i int) int64 {
	if i < 0 || i >= len(m.ChunkSHA256) {
		return 0
	}
	n := m.Size - int64(i)*m.ChunkSize
	if n > m.ChunkSize {
		n = m.ChunkSize
	}
	return n
}

func sameObject(a, b Manifest) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

type Plan struct {
	Version      int    `json:"version"`
	Operation    string `json:"operation"`
	ObjectSHA256 string `json:"object_sha256"`
	MinByte      uint8  `json:"min_byte"`
	MaxByte      uint8  `json:"max_byte"`
}

func (p Plan) Validate(m Manifest) error {
	if p.Version != ProtocolVersion || p.ObjectSHA256 != m.ObjectSHA256 {
		return errors.New("plan is fenced to a different object or protocol")
	}
	if p.Operation != "byte-stats" && p.Operation != "full" {
		return errors.New("unsupported typed plan")
	}
	if p.MinByte > p.MaxByte {
		return errors.New("invalid inclusive byte filter")
	}
	return nil
}

func digestJSON(v any) string {
	b, _ := json.Marshal(v)
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}

// The digest covers this fixed field order, integer JSON encoding, and no timing data.
type QueryValue struct {
	Version        int    `json:"version"`
	ObjectSHA256   string `json:"object_sha256"`
	PlanSHA256     string `json:"plan_sha256"`
	TotalBytes     int64  `json:"total_bytes"`
	MatchedBytes   int64  `json:"matched_bytes"`
	Sum            uint64 `json:"sum"`
	SelectedSHA256 string `json:"selected_sha256"`
}

type QueryResult struct {
	Value  QueryValue `json:"value"`
	Digest string     `json:"digest"`
}

func (q QueryResult) Validate(m Manifest, p Plan) error {
	if err := p.Validate(m); err != nil {
		return err
	}
	v := q.Value
	if p.Operation != "byte-stats" || v.Version != ProtocolVersion || v.ObjectSHA256 != m.ObjectSHA256 || v.PlanSHA256 != digestJSON(p) || v.TotalBytes != m.Size || v.MatchedBytes < 0 || v.MatchedBytes > m.Size || v.Sum > uint64(v.MatchedBytes)*255 || !validDigest(v.SelectedSHA256) || q.Digest != digestJSON(v) {
		return errors.New("invalid canonical query result")
	}
	return nil
}

func Evaluate(ctx context.Context, src io.Reader, m Manifest, p Plan) (QueryResult, error) {
	if err := p.Validate(m); err != nil {
		return QueryResult{}, err
	}
	if p.Operation != "byte-stats" {
		return QueryResult{}, errors.New("full plans must transfer the object")
	}
	full, selected := sha256.New(), sha256.New()
	buf := make([]byte, 64<<10)
	filtered := make([]byte, len(buf))
	value := QueryValue{Version: ProtocolVersion, ObjectSHA256: m.ObjectSHA256, PlanSHA256: digestJSON(p)}
	for {
		if err := ctx.Err(); err != nil {
			return QueryResult{}, err
		}
		n, err := src.Read(buf)
		if n > 0 {
			value.TotalBytes += int64(n)
			if value.TotalBytes > m.Size {
				return QueryResult{}, errors.New("query source exceeds object size")
			}
			full.Write(buf[:n])
			used := 0
			for _, b := range buf[:n] {
				if b >= p.MinByte && b <= p.MaxByte {
					filtered[used] = b
					used++
					value.Sum += uint64(b)
				}
			}
			value.MatchedBytes += int64(used)
			selected.Write(filtered[:used])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return QueryResult{}, err
		}
		if n == 0 {
			return QueryResult{}, io.ErrNoProgress
		}
	}
	if value.TotalBytes != m.Size || hex.EncodeToString(full.Sum(nil)) != m.ObjectSHA256 {
		return QueryResult{}, errors.New("query source object integrity mismatch")
	}
	value.SelectedSHA256 = hex.EncodeToString(selected.Sum(nil))
	return QueryResult{Value: value, Digest: digestJSON(value)}, nil
}

func decodeJSON(r io.Reader, limit int64, dst any) error {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return err
	}
	if int64(len(b)) > limit {
		return errors.New("JSON exceeds limit")
	}
	dec := json.NewDecoder(bytesReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return errors.New("trailing JSON data")
	}
	return nil
}

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }

func waitContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
