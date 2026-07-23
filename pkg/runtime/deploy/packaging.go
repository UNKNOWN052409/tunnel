package deploy

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Release Channels
// ──────────────────────────────────────────────

// ReleaseChannel represents a software release track.
type ReleaseChannel int8

const (
	ChannelDev ReleaseChannel = iota
	ChannelTest
	ChannelBeta
	ChannelStable
	ChannelLTS
)

func (c ReleaseChannel) String() string {
	switch c {
	case ChannelDev:
		return "development"
	case ChannelTest:
		return "testing"
	case ChannelBeta:
		return "beta"
	case ChannelStable:
		return "stable"
	case ChannelLTS:
		return "lts"
	default:
		return "unknown"
	}
}

// ParseReleaseChannel parses a channel name string.
func ParseReleaseChannel(s string) (ReleaseChannel, bool) {
	switch strings.ToLower(s) {
	case "development", "dev":
		return ChannelDev, true
	case "testing", "test":
		return ChannelTest, true
	case "beta":
		return ChannelBeta, true
	case "stable":
		return ChannelStable, true
	case "lts":
		return ChannelLTS, true
	default:
		return ChannelDev, false
	}
}

// ChannelSafety holds safety checks for channel transitions.
type ChannelSafety struct {
	From           ReleaseChannel `json:"from"`
	To             ReleaseChannel `json:"to"`
	RequireBackup  bool           `json:"require_backup"`
	RequireDryRun  bool           `json:"require_dry_run"`
	RequireConfirm bool           `json:"require_confirm"`
}

// ChannelTransitionAllowed checks whether a channel switch is safe.
func ChannelTransitionAllowed(from, to ReleaseChannel) *ChannelSafety {
	// Upgrades along the channel track are safer than downgrades
	if to >= from {
		return &ChannelSafety{
			From: from, To: to,
			RequireBackup:  false,
			RequireDryRun:  false,
			RequireConfirm: false,
		}
	}

	// Downgrades require more caution
	return &ChannelSafety{
		From: from, To: to,
		RequireBackup:  true,
		RequireDryRun:  true,
		RequireConfirm: true,
	}
}

// ──────────────────────────────────────────────
// Version
// ──────────────────────────────────────────────

// Version represents a semantic version (major.minor.patch).
type Version struct {
	Major      int    `json:"major"`
	Minor      int    `json:"minor"`
	Patch      int    `json:"patch"`
	Prerelease string `json:"prerelease,omitempty"`
	Metadata   string `json:"metadata,omitempty"`
}

// ParseVersion parses a semver string ("1.2.3", "1.2.3-beta.1").
func ParseVersion(s string) (Version, bool) {
	v := Version{}

	// Strip metadata after +
	if idx := strings.Index(s, "+"); idx >= 0 {
		v.Metadata = s[idx+1:]
		s = s[:idx]
	}

	// Strip prerelease after -
	if idx := strings.Index(s, "-"); idx >= 0 {
		v.Prerelease = s[idx+1:]
		s = s[:idx]
	}

	parts := strings.SplitN(s, ".", 4)
	if len(parts) < 3 {
		return v, false
	}

	_, err := fmt.Sscanf(parts[0], "%d", &v.Major)
	if err != nil {
		return v, false
	}
	_, err = fmt.Sscanf(parts[1], "%d", &v.Minor)
	if err != nil {
		return v, false
	}
	_, err = fmt.Sscanf(parts[2], "%d", &v.Patch)
	if err != nil {
		return v, false
	}

	return v, true
}

// String returns the semver string representation.
func (v Version) String() string {
	s := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	if v.Prerelease != "" {
		s += "-" + v.Prerelease
	}
	if v.Metadata != "" {
		s += "+" + v.Metadata
	}
	return s
}

// Compare returns -1 if v < other, 0 if equal, 1 if v > other.
func (v Version) Compare(other Version) int {
	switch {
	case v.Major != other.Major:
		if v.Major > other.Major {
			return 1
		}
		return -1
	case v.Minor != other.Minor:
		if v.Minor > other.Minor {
			return 1
		}
		return -1
	case v.Patch != other.Patch:
		if v.Patch > other.Patch {
			return 1
		}
		return -1
	case v.Prerelease != other.Prerelease:
		// Pre-release versions are lower than release
		if v.Prerelease == "" {
			return 1
		}
		if other.Prerelease == "" {
			return -1
		}
		if v.Prerelease > other.Prerelease {
			return 1
		}
		return -1
	}
	return 0
}

// ──────────────────────────────────────────────
// Package Manifest
// ──────────────────────────────────────────────

// PackageManifest describes a single software release artifact.
type PackageManifest struct {
	Name           string              `json:"name"`
	Version        Version             `json:"version"`
	Channel        ReleaseChannel      `json:"channel"`
	Platform       string              `json:"platform"` // e.g., "linux/amd64"
	BuildTime      time.Time           `json:"build_time"`
	ChecksumSHA256 string              `json:"checksum_sha256"`
	Size           int64               `json:"size"`
	Dependencies   []PackageDependency `json:"dependencies,omitempty"`
	Metadata       map[string]string   `json:"metadata,omitempty"`
}

// PackageDependency defines a dependency on another package.
type PackageDependency struct {
	Name     string  `json:"name"`
	Version  Version `json:"version"`
	Optional bool    `json:"optional,omitempty"`
}

// ──────────────────────────────────────────────
// Package Manager
// ──────────────────────────────────────────────

// PackageManager manages binary releases, version metadata, and release channels.
type PackageManager struct {
	mu        sync.RWMutex
	packages  map[string]*PackageManifest // name -> manifest
	channel   ReleaseChannel
	buildInfo BuildInfo
}

// BuildInfo contains metadata about the current build.
type BuildInfo struct {
	Version   Version        `json:"version"`
	Channel   ReleaseChannel `json:"channel"`
	Commit    string         `json:"commit,omitempty"`
	BuildTime time.Time      `json:"build_time,omitempty"`
	GoVersion string         `json:"go_version,omitempty"`
}

// NewPackageManager creates a package manager.
func NewPackageManager(version Version, channel ReleaseChannel) *PackageManager {
	return &PackageManager{
		packages: make(map[string]*PackageManifest),
		channel:  channel,
		buildInfo: BuildInfo{
			Version: version,
			Channel: channel,
		},
	}
}

// SetBuildInfo updates the build metadata.
func (pm *PackageManager) SetBuildInfo(info BuildInfo) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.buildInfo = info
}

// BuildInfo returns the current build metadata.
func (pm *PackageManager) BuildInfo() BuildInfo {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.buildInfo
}

// RegisterPackage adds a package to the manager's index.
func (pm *PackageManager) RegisterPackage(pkg *PackageManifest) error {
	if pkg == nil {
		return fmt.Errorf("package manifest cannot be nil")
	}
	if pkg.Name == "" {
		return fmt.Errorf("package name cannot be empty")
	}

	pm.mu.Lock()
	defer pm.mu.Unlock()

	key := pm.packageKey(pkg.Name, pkg.Version, pkg.Platform)
	if _, exists := pm.packages[key]; exists {
		return fmt.Errorf("package %s already registered", key)
	}
	pm.packages[key] = pkg
	return nil
}

// FindPackage looks up a package by name and optional version.
func (pm *PackageManager) FindPackage(name string, version *Version) *PackageManifest {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	if version != nil {
		key := pm.packageKey(name, *version, "")
		if pkg, ok := pm.packages[key]; ok {
			return pkg
		}
		// Try with platform suffix too
		key = pm.packageKey(name, *version, fmt.Sprintf("%s/%s", runtimeOS, runtimeArch))
		if pkg, ok := pm.packages[key]; ok {
			return pkg
		}
		return nil
	}

	// No version specified — return latest
	var latest *PackageManifest
	for _, pkg := range pm.packages {
		if pkg.Name != name {
			continue
		}
		if latest == nil || pkg.Version.Compare(latest.Version) > 0 {
			cp := *pkg
			latest = &cp
		}
	}
	return latest
}

// ListPackages returns all registered package manifests sorted by name then version.
func (pm *PackageManager) ListPackages() []*PackageManifest {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	result := make([]*PackageManifest, 0, len(pm.packages))
	for _, pkg := range pm.packages {
		result = append(result, pkg)
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].Name != result[j].Name {
			return result[i].Name < result[j].Name
		}
		return result[i].Version.Compare(result[j].Version) > 0
	})

	return result
}

// Channel returns the active release channel.
func (pm *PackageManager) Channel() ReleaseChannel {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.channel
}

// SetChannel changes the active release channel.
func (pm *PackageManager) SetChannel(ch ReleaseChannel) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.channel = ch
	pm.buildInfo.Channel = ch
}

// VerifyChecksum checks a file against the expected SHA-256.
func VerifyChecksum(path, expectedHex string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false, err
	}

	actual := fmt.Sprintf("%x", h.Sum(nil))
	return actual == expectedHex, nil
}

// GenerateChecksum computes the SHA-256 of a file.
func GenerateChecksum(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}

	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

// ──────────────────────────────────────────────
// Release Archive Builder
// ──────────────────────────────────────────────

// ArchiveEntry represents a single file in a release archive.
type ArchiveEntry struct {
	Path     string      `json:"path"`
	Content  []byte      `json:"-"`
	Mode     os.FileMode `json:"mode"`
	Checksum string      `json:"checksum,omitempty"`
}

// BuildReleaseArchive constructs a release package from entries.
func BuildReleaseArchive(name string, version Version, channel ReleaseChannel, entries []ArchiveEntry) (*PackageManifest, error) {
	totalSize := int64(0)
	for i := range entries {
		totalSize += int64(len(entries[i].Content))
		// Compute checksum for each entry
		h := sha256.Sum256(entries[i].Content)
		entries[i].Checksum = fmt.Sprintf("%x", h)
	}

	manifest := &PackageManifest{
		Name:           name,
		Version:        version,
		Channel:        channel,
		Platform:       fmt.Sprintf("%s/%s", runtimeOS, runtimeArch),
		BuildTime:      time.Now(),
		Size:           totalSize,
		ChecksumSHA256: "", // computed after archive serialization
		Dependencies:   make([]PackageDependency, 0),
		Metadata:       make(map[string]string),
	}

	return manifest, nil
}

// ──────────────────────────────────────────────
// Platform detection helpers (runtime overrides for testing)
// ──────────────────────────────────────────────

var (
	runtimeOS   = detectOSForPackage()
	runtimeArch = detectArchForPackage()
)

func detectOSForPackage() string {
	return strings.ToLower(os.Getenv("GOOS"))
}

func detectArchForPackage() string {
	return strings.ToLower(os.Getenv("GOARCH"))
}

func (pm *PackageManager) packageKey(name string, version Version, platform string) string {
	if platform == "" {
		platform = fmt.Sprintf("%s/%s", runtimeOS, runtimeArch)
	}
	return fmt.Sprintf("%s@%s/%s", name, version.String(), platform)
}

// ──────────────────────────────────────────────
// Version Registry
// ──────────────────────────────────────────────

// VersionRegistry tracks version metadata for upgrades and compatibility.
type VersionRegistry struct {
	mu       sync.RWMutex
	versions map[string][]Version // module name -> sorted versions
}

// NewVersionRegistry creates a version registry.
func NewVersionRegistry() *VersionRegistry {
	return &VersionRegistry{
		versions: make(map[string][]Version),
	}
}

// RegisterVersion adds a version for a module.
func (vr *VersionRegistry) RegisterVersion(module string, v Version) {
	vr.mu.Lock()
	defer vr.mu.Unlock()
	vr.versions[module] = append(vr.versions[module], v)
	sort.Slice(vr.versions[module], func(i, j int) bool {
		return vr.versions[module][i].Compare(vr.versions[module][j]) > 0
	})
}

// LatestVersion returns the newest version for a module.
func (vr *VersionRegistry) LatestVersion(module string) (Version, bool) {
	vr.mu.RLock()
	defer vr.mu.RUnlock()
	versions := vr.versions[module]
	if len(versions) == 0 {
		return Version{}, false
	}
	return versions[0], true
}

// Versions returns all registered versions for a module (newest first).
func (vr *VersionRegistry) Versions(module string) []Version {
	vr.mu.RLock()
	defer vr.mu.RUnlock()
	cp := make([]Version, len(vr.versions[module]))
	copy(cp, vr.versions[module])
	return cp
}

// ──────────────────────────────────────────────
// JSON serialization helpers
// ──────────────────────────────────────────────

// PackageManifestJSON writes a package manifest as JSON.
func PackageManifestJSON(pm *PackageManifest) ([]byte, error) {
	return json.MarshalIndent(pm, "", "  ")
}
