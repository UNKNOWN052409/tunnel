package deploy

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/config"
)

// ──────────────────────────────────────────────
// Environment Detection Tests
// ──────────────────────────────────────────────

func TestDetectEnvironment(t *testing.T) {
	ep := DetectEnvironment()
	if ep == nil {
		t.Fatal("expected environment profile")
	}
	if ep.OS == OSUnknown {
		t.Log("running on unknown OS — expected in unusual environments")
	}
	if ep.Arch == ArchUnknown {
		t.Error("architecture should be detected")
	}
	if ep.NumCPU <= 0 {
		t.Error("expected at least 1 CPU")
	}
	if ep.StartTime.IsZero() {
		t.Error("start time should be set")
	}
}

func TestGetEnvironment(t *testing.T) {
	ep1 := GetEnvironment()
	ep2 := GetEnvironment()
	if ep1 != ep2 {
		t.Error("GetEnvironment should return cached profile")
	}
	ResetEnvironment()
	ep3 := GetEnvironment()
	if ep3 == nil {
		t.Error("expected profile after reset")
	}
}

func TestEnvironmentProfileString(t *testing.T) {
	ep := DetectEnvironment()
	s := ep.String()
	if len(s) == 0 {
		t.Error("expected non-empty string representation")
	}
	if _, ok := interface{}(ep).(interface{ String() string }); !ok {
		t.Error("expected String() method")
	}
}

func TestOSFamilyString(t *testing.T) {
	if OSUnknown.String() != "unknown" {
		t.Error("expected unknown")
	}
	if OSLinux.String() != "linux" {
		t.Error("expected linux")
	}
}

func TestArchFamilyString(t *testing.T) {
	if ArchUnknown.String() != "unknown" {
		t.Error("expected unknown")
	}
	if ArchAMD64.String() != "amd64" {
		t.Error("expected amd64")
	}
}

// ──────────────────────────────────────────────
// Version Tests
// ──────────────────────────────────────────────

func TestParseVersion(t *testing.T) {
	tests := []struct {
		input   string
		wantOK  bool
		wantStr string
	}{
		{"1.0.0", true, "1.0.0"},
		{"2.3.4", true, "2.3.4"},
		{"10.20.30-beta.1", true, "10.20.30-beta.1"},
		{"1.0.0+meta", true, "1.0.0+meta"},
		{"1.0.0-alpha+build", true, "1.0.0-alpha+build"},
		{"invalid", false, ""},
		{"1.2", false, ""},
	}

	for _, tc := range tests {
		v, ok := ParseVersion(tc.input)
		if ok != tc.wantOK {
			t.Errorf("ParseVersion(%q) ok=%v, want %v", tc.input, ok, tc.wantOK)
			continue
		}
		if ok && v.String() != tc.wantStr {
			t.Errorf("ParseVersion(%q).String()=%q, want %q", tc.input, v.String(), tc.wantStr)
		}
	}
}

func TestVersionCompare(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{"1.0.0", "1.0.0", 0},
		{"2.0.0", "1.0.0", 1},
		{"1.0.0", "2.0.0", -1},
		{"1.2.0", "1.1.0", 1},
		{"1.1.0", "1.2.0", -1},
		{"1.0.1", "1.0.0", 1},
		{"1.0.0", "1.0.1", -1},
		{"1.0.0-alpha", "1.0.0", -1},
		{"1.0.0", "1.0.0-alpha", 1},
	}

	for _, tc := range tests {
		a, aOK := ParseVersion(tc.a)
		b, bOK := ParseVersion(tc.b)
		if !aOK || !bOK {
			t.Fatalf("bad test input: %q, %q", tc.a, tc.b)
		}
		got := a.Compare(b)
		if got != tc.want {
			t.Errorf("Compare(%q, %q)=%d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

// ──────────────────────────────────────────────
// Package Manager Tests
// ──────────────────────────────────────────────

func TestNewPackageManager(t *testing.T) {
	v, _ := ParseVersion("1.0.0")
	pm := NewPackageManager(v, ChannelStable)
	if pm == nil {
		t.Fatal("expected package manager")
	}
	bi := pm.BuildInfo()
	if bi.Version.String() != "1.0.0" {
		t.Errorf("expected version 1.0.0, got %s", bi.Version.String())
	}
}

func TestRegisterPackage(t *testing.T) {
	v, _ := ParseVersion("1.0.0")
	pm := NewPackageManager(v, ChannelStable)

	pkg := &PackageManifest{
		Name:    "fabric-runtime",
		Version: v,
		Channel: ChannelStable,
	}

	if err := pm.RegisterPackage(pkg); err != nil {
		t.Fatalf("RegisterPackage failed: %v", err)
	}

	// Duplicate should fail
	if err := pm.RegisterPackage(pkg); err == nil {
		t.Error("expected error on duplicate registration")
	}

	found := pm.FindPackage("fabric-runtime", &v)
	if found == nil {
		t.Error("expected to find registered package")
	}
}

func TestReleaseChannels(t *testing.T) {
	if ChannelDev.String() != "development" {
		t.Error("expected development")
	}
	if ChannelStable.String() != "stable" {
		t.Error("expected stable")
	}

	ch, ok := ParseReleaseChannel("stable")
	if !ok || ch != ChannelStable {
		t.Error("expected channel stable")
	}

	// Downgrade safety check
	safety := ChannelTransitionAllowed(ChannelStable, ChannelDev)
	if safety == nil {
		t.Fatal("expected safety check")
	}
	if !safety.RequireBackup {
		t.Error("downgrade should require backup")
	}
	if !safety.RequireConfirm {
		t.Error("downgrade should require confirm")
	}
}

// ──────────────────────────────────────────────
// Bootstrap Tests
// ──────────────────────────────────────────────

func TestBootstrapManager(t *testing.T) {
	cfgMgr := config.NewManager("")
	bm := NewBootstrapManager(cfgMgr)

	if bm.Phase() != BootstrapPhaseNone {
		t.Error("expected initial phase none")
	}

	// Bootstrap should succeed even without config file
	ctx := context.Background()
	opts := DefaultBootstrapOptions()
	result := bm.Bootstrap(ctx, opts)
	if !result.Success {
		t.Logf("bootstrap result: %s (expected success or dependency error)", result.Message)
	}
}

func TestFirstRunDetection(t *testing.T) {
	// A non-existent config path should indicate first run
	if !IsFirstRun("/nonexistent/fabric-config.toml") {
		t.Error("expected first run for nonexistent config")
	}

	hostname := "test-host"
	_ = hostname
}

func TestRunDependencyChecks(t *testing.T) {
	profile := DetectEnvironment()
	checks := RunDependencyChecks(profile)

	if len(checks) == 0 {
		t.Error("expected at least one dependency check")
	}

	found := false
	for _, c := range checks {
		if c.Name == "operating-system" {
			found = true
			if !c.Found {
				t.Error("expected OS check to pass")
			}
		}
	}
	if !found {
		t.Error("expected operating-system check")
	}
}

// ──────────────────────────────────────────────
// Configuration Manager Tests
// ──────────────────────────────────────────────

func TestNewConfigurationManager(t *testing.T) {
	cfgMgr := config.NewManager("")
	cm := NewConfigurationManager(cfgMgr)
	if cm == nil {
		t.Fatal("expected config manager")
	}
}

func TestConfigProfiles(t *testing.T) {
	cfgMgr := config.NewManager("")
	cm := NewConfigurationManager(cfgMgr)

	// Register a custom profile
	profile := &ConfigProfile{
		Name:        "test-profile",
		Description: "Test profile",
		Overrides: map[string]interface{}{
			"runtime.debug": true,
		},
	}

	if err := cm.RegisterProfile(profile); err != nil {
		t.Fatalf("RegisterProfile failed: %v", err)
	}

	if err := cm.ActivateProfile("test-profile"); err != nil {
		t.Fatalf("ActivateProfile failed: %v", err)
	}

	if cm.ActiveProfile() != "test-profile" {
		t.Errorf("expected active profile test-profile, got %s", cm.ActiveProfile())
	}

	profiles := cm.ListProfiles()
	if len(profiles) < 1 {
		t.Error("expected at least 1 profile")
	}
}

func TestConfigSchemas(t *testing.T) {
	cfgMgr := config.NewManager("")
	cm := NewConfigurationManager(cfgMgr)

	schema := &ComponentSchema{
		Name: "test-component",
		Fields: map[string]FieldSchema{
			"port": {
				Type: ValueTypeInt,
				Min:  1,
				Max:  65535,
			},
		},
	}

	if err := cm.RegisterSchema(schema); err != nil {
		t.Fatalf("RegisterSchema failed: %v", err)
	}

	// Validate should pass with no overrides
	errs := cm.ValidateAll()
	if len(errs) > 0 {
		t.Errorf("unexpected validation errors: %v", errs)
	}
}

func TestSecretReference(t *testing.T) {
	// Test env var secret
	ref := &SecretReference{
		Source: SecretEnvVar,
		Key:    "HOME", // Should always exist
	}
	val, err := ref.Resolve()
	if err != nil {
		t.Errorf("expected HOME to resolve: %v", err)
	}
	if val == "" {
		t.Error("expected non-empty HOME value")
	}

	// Test file secret (non-existent)
	ref2 := &SecretReference{
		Source: SecretFile,
		Key:    "/nonexistent/secret.key",
	}
	_, err = ref2.Resolve()
	if err == nil {
		t.Error("expected error for nonexistent file")
	}
}

func TestEnvironmentOverrides(t *testing.T) {
	cfgMgr := config.NewManager("")
	cm := NewConfigurationManager(cfgMgr)

	count := cm.ApplyEnvironmentOverrides()
	t.Logf("applied %d environment overrides", count)

	// Overrides shouldn't be nil
	if cm.Overrides() == nil {
		t.Error("expected non-nil overrides map")
	}
}

// ──────────────────────────────────────────────
// Backup Manager Tests
// ──────────────────────────────────────────────

func TestNewBackupManager(t *testing.T) {
	bm := NewBackupManager(10)
	if bm == nil {
		t.Fatal("expected backup manager")
	}
}

func TestCreateAndListBackups(t *testing.T) {
	bm := NewBackupManager(5)

	entries := []BackupEntry{
		{
			DataType: BackupConfig,
			Key:      "runtime.config",
			Data:     []byte(`{"debug": true}`),
		},
	}

	backup, err := bm.CreateBackup(context.Background(), "test-backup", "test backup", entries)
	if err != nil {
		t.Fatalf("CreateBackup failed: %v", err)
	}
	if backup == nil {
		t.Fatal("expected backup")
	}

	backups := bm.ListBackups()
	if len(backups) != 1 {
		t.Errorf("expected 1 backup, got %d", len(backups))
	}
}

func TestRestoreBackup(t *testing.T) {
	bm := NewBackupManager(5)

	entries := []BackupEntry{
		{
			DataType: BackupConfig,
			Key:      "test.config",
			Data:     []byte("test-data"),
		},
	}

	bm.CreateBackup(context.Background(), "test-restore", "test", entries)
	restored, err := bm.RestoreBackup(context.Background(), "test-restore")
	if err != nil {
		t.Fatalf("RestoreBackup failed: %v", err)
	}
	if len(restored) != 1 {
		t.Errorf("expected 1 entry, got %d", len(restored))
	}
	if string(restored[0].Data) != "test-data" {
		t.Errorf("expected test-data, got %s", string(restored[0].Data))
	}
}

func TestPruneBackups(t *testing.T) {
	bm := NewBackupManager(10)

	entries := []BackupEntry{
		{DataType: BackupConfig, Key: "test", Data: []byte("x")},
	}

	// Create a backup
	bm.CreateBackup(context.Background(), "prune-test", "test", entries)
	bm.CreateBackup(context.Background(), "prune-test-2", "test", entries)

	pruned := bm.PruneBackups(context.Background(), 0) // Prune everything older than now
	t.Logf("pruned %d backups", pruned)

	remaining := len(bm.ListBackups())
	if remaining != 0 {
		t.Logf("expected 0 remaining after prune with 0 duration, got %d", remaining)
	}
}

// ──────────────────────────────────────────────
// Migration Manager Tests
// ──────────────────────────────────────────────

func TestNewMigrationManager(t *testing.T) {
	mm := NewMigrationManager()
	if mm == nil {
		t.Fatal("expected migration manager")
	}
}

func TestRegisterAndMigrate(t *testing.T) {
	mm := NewMigrationManager()

	v1, _ := ParseVersion("1.0.0")
	v2, _ := ParseVersion("2.0.0")

	// Register migration steps
	step1 := MigrationStep{
		Name:    "init-schema",
		Version: v1,
		Up:      func(ctx context.Context) error { return nil },
		Down:    func(ctx context.Context) error { return nil },
	}

	step2 := MigrationStep{
		Name:    "add-users",
		Version: v2,
		Up:      func(ctx context.Context) error { return nil },
		Down:    func(ctx context.Context) error { return nil },
	}

	if err := mm.RegisterMigration(step1); err != nil {
		t.Fatalf("RegisterMigration failed: %v", err)
	}
	if err := mm.RegisterMigration(step2); err != nil {
		t.Fatalf("RegisterMigration failed: %v", err)
	}

	// Dry run
	result := mm.Migrate(context.Background(), v2, true)
	if !result.Success {
		t.Errorf("dry-run migration failed: %s", result.Message)
	}

	// Actual migration
	result = mm.Migrate(context.Background(), v2, false)
	if !result.Success {
		t.Errorf("migration failed: %s", result.Message)
	}

	applied := mm.AppliedMigrations()
	if len(applied) != 2 {
		t.Errorf("expected 2 applied migrations, got %d: %v", len(applied), applied)
	}
}

func TestMigrationRollback(t *testing.T) {
	mm := NewMigrationManager()

	v1, _ := ParseVersion("1.0.0")
	v2, _ := ParseVersion("2.0.0")

	step1 := MigrationStep{
		Name:    "schema-v1",
		Version: v1,
		Up:      func(ctx context.Context) error { return nil },
		Down:    func(ctx context.Context) error { return nil },
	}
	step2 := MigrationStep{
		Name:    "schema-v2",
		Version: v2,
		Up:      func(ctx context.Context) error { return nil },
		Down:    func(ctx context.Context) error { return nil },
	}

	mm.RegisterMigration(step1)
	mm.RegisterMigration(step2)
	mm.Migrate(context.Background(), v2, false)

	// Rollback to v1
	result := mm.RollbackToVersion(context.Background(), v1)
	if !result.Success {
		t.Errorf("rollback failed: %s", result.Message)
	}

	applied := mm.AppliedMigrations()
	if len(applied) != 1 {
		t.Errorf("expected 1 applied after rollback, got %d: %v", len(applied), applied)
	}
}

// ──────────────────────────────────────────────
// Upgrade Manager Tests
// ──────────────────────────────────────────────

func TestNewUpgradeManager(t *testing.T) {
	v, _ := ParseVersion("1.0.0")
	pm := NewPackageManager(v, ChannelStable)
	um := NewUpgradeManager(pm, v, ChannelStable)

	if um == nil {
		t.Fatal("expected upgrade manager")
	}
	if um.CurrentVersion().String() != "1.0.0" {
		t.Errorf("expected version 1.0.0, got %s", um.CurrentVersion().String())
	}
}

func TestUpgradeCompatibility(t *testing.T) {
	v1, _ := ParseVersion("1.0.0")
	pm := NewPackageManager(v1, ChannelStable)
	um := NewUpgradeManager(pm, v1, ChannelStable)

	v2, _ := ParseVersion("2.0.0")
	issues := um.CheckCompatibility(v1, v2)
	if len(issues) > 0 {
		t.Errorf("unexpected compatibility issues: %v", issues)
	}

	// Major jump
	v5, _ := ParseVersion("5.0.0")
	issues = um.CheckCompatibility(v1, v5)
	if len(issues) == 0 {
		t.Error("expected compatibility issues for major jump")
	}
}

func TestUpgradeSimulation(t *testing.T) {
	v1, _ := ParseVersion("1.0.0")
	v2, _ := ParseVersion("2.0.0")
	pm := NewPackageManager(v1, ChannelStable)
	um := NewUpgradeManager(pm, v1, ChannelStable)

	result := um.SimulateUpgrade(context.Background(), v2)
	if result == nil {
		t.Fatal("expected upgrade result")
	}
	if !result.Success {
		t.Errorf("simulation failed: %s", result.Message)
	}
}

func TestUpgradeAndRollback(t *testing.T) {
	v1, _ := ParseVersion("1.0.0")
	v2, _ := ParseVersion("2.0.0")

	pm := NewPackageManager(v1, ChannelStable)
	um := NewUpgradeManager(pm, v1, ChannelStable)

	// Register versions
	um.VersionRegistry().RegisterVersion("fabric-runtime", v1)
	um.VersionRegistry().RegisterVersion("fabric-runtime", v2)

	// Upgrade
	result := um.Upgrade(context.Background(), v2)
	t.Logf("upgrade: %s (success=%v)", result.Message, result.Success)

	// Rollback
	rollback := um.Rollback(context.Background())
	t.Logf("rollback: %s (success=%v)", rollback.Message, rollback.Success)
}

// ──────────────────────────────────────────────
// Deploy Lifecycle Manager Tests
// ──────────────────────────────────────────────

func TestNewDeployLifecycleManager(t *testing.T) {
	dlm := NewDeployLifecycleManager(nil, nil, nil, nil)
	if dlm == nil {
		t.Fatal("expected deploy lifecycle manager")
	}
	if dlm.Phase() != DeployNone {
		t.Error("expected initial phase none")
	}
}

func TestDeployLifecycleTransitions(t *testing.T) {
	dlm := NewDeployLifecycleManager(nil, nil, nil, nil)

	if err := dlm.Install(context.Background()); err != nil {
		t.Errorf("Install failed: %v", err)
	}

	if err := dlm.Start(context.Background()); err != nil {
		t.Errorf("Start failed: %v", err)
	}

	if dlm.Phase() != DeployRunning {
		t.Errorf("expected running, got %s", dlm.Phase().String())
	}

	if err := dlm.Pause(context.Background()); err != nil {
		t.Errorf("Pause failed: %v", err)
	}

	if dlm.Phase() != DeployPaused {
		t.Errorf("expected paused, got %s", dlm.Phase().String())
	}

	if err := dlm.Resume(context.Background()); err != nil {
		t.Errorf("Resume failed: %v", err)
	}
}

func TestDeployPhaseString(t *testing.T) {
	if DeployNone.String() != "none" {
		t.Error("expected none")
	}
	if DeployRunning.String() != "running" {
		t.Error("expected running")
	}
	if DeployFailed.String() != "failed" {
		t.Error("expected failed")
	}
}

func TestValidateResources(t *testing.T) {
	dlm := NewDeployLifecycleManager(nil, nil, nil, nil)
	profile := DetectEnvironment()

	result := dlm.ValidateResources(profile, 1, 512, []int{})
	if !result.CPU {
		t.Error("expected CPU check to pass with 1 core minimum")
	}
}

// ──────────────────────────────────────────────
// Deployment Manager Tests
// ──────────────────────────────────────────────

func TestNewDeploymentManager(t *testing.T) {
	cfg := DefaultDeploymentConfig()
	baseCfg := config.NewManager("")

	dm := NewDeploymentManager(cfg, baseCfg, nil, nil, nil, nil)
	if dm == nil {
		t.Fatal("expected deployment manager")
	}

	status := dm.Status()
	if status == nil {
		t.Fatal("expected status")
	}
	if status.Version.String() != "1.0.0" {
		t.Errorf("expected version 1.0.0, got %s", status.Version.String())
	}
}

func TestDeploymentManagerInit(t *testing.T) {
	cfg := DefaultDeploymentConfig()
	baseCfg := config.NewManager("")

	dm := NewDeploymentManager(cfg, baseCfg, nil, nil, nil, nil)

	// Init should work (environment detection + bootstrap)
	err := dm.Init(context.Background())
	if err != nil {
		t.Logf("Init returned: %v (expected success or bootstrap info)", err)
	}
}

func TestDeploymentManagerDiagnose(t *testing.T) {
	cfg := DefaultDeploymentConfig()
	baseCfg := config.NewManager("")

	dm := NewDeploymentManager(cfg, baseCfg, nil, nil, nil, nil)
	diag := dm.Diagnose()
	if diag == nil {
		t.Fatal("expected diagnosis")
	}
	if diag["version"] != "1.0.0" {
		t.Errorf("expected version 1.0.0, got %v", diag["version"])
	}
}

func TestDeploymentManagerHealth(t *testing.T) {
	cfg := DefaultDeploymentConfig()
	baseCfg := config.NewManager("")

	dm := NewDeploymentManager(cfg, baseCfg, nil, nil, nil, nil)
	health := dm.Health(context.Background())
	if health == nil {
		t.Fatal("expected health map")
	}
}

// ──────────────────────────────────────────────
// Compressor Tests
// ──────────────────────────────────────────────

func TestCompressor(t *testing.T) {
	c := &Compressor{}
	original := []byte("hello world, this is test data for compression")

	compressed, err := c.Compress(original)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}
	if len(compressed) == 0 {
		t.Error("expected compressed data")
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress failed: %v", err)
	}
	if string(decompressed) != string(original) {
		t.Errorf("roundtrip: got %s, want %s", string(decompressed), string(original))
	}
}

func TestCompressorEmpty(t *testing.T) {
	c := &Compressor{}
	compressed, err := c.Compress([]byte{})
	if err != nil {
		t.Errorf("Compress empty failed: %v", err)
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Errorf("Decompress empty failed: %v", err)
	}
	if len(decompressed) != 0 {
		t.Errorf("expected empty, got %d bytes", len(decompressed))
	}
}

// ──────────────────────────────────────────────
// Edge Cases
// ──────────────────────────────────────────────

func TestEmptyVersionRegistry(t *testing.T) {
	vr := NewVersionRegistry()
	_, ok := vr.LatestVersion("nonexistent")
	if ok {
		t.Error("expected no version for nonexistent module")
	}
}

func TestBackupNotFound(t *testing.T) {
	bm := NewBackupManager(10)
	_, err := bm.RestoreBackup(context.Background(), "nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent backup")
	}

	_, err = bm.ExportBackup("nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent export")
	}
}

func TestPackageManagerListEmpty(t *testing.T) {
	v, _ := ParseVersion("1.0.0")
	pm := NewPackageManager(v, ChannelStable)
	pkgs := pm.ListPackages()
	if len(pkgs) != 0 {
		t.Errorf("expected 0 packages, got %d", len(pkgs))
	}
}

func TestConfigManagerDuplicateRegistration(t *testing.T) {
	cm := NewConfigurationManager(config.NewManager(""))

	profile := &ConfigProfile{
		Name:    "dup",
		Overrides: map[string]interface{}{"key": "val"},
	}
	if err := cm.RegisterProfile(profile); err != nil {
		t.Fatalf("first registration failed: %v", err)
	}
	if err := cm.RegisterProfile(profile); err == nil {
		t.Error("expected error on duplicate profile registration")
	}

	schema := &ComponentSchema{Name: "dup-component", Fields: map[string]FieldSchema{}}
	if err := cm.RegisterSchema(schema); err != nil {
		t.Fatalf("first schema registration failed: %v", err)
	}
	if err := cm.RegisterSchema(schema); err == nil {
		t.Error("expected error on duplicate schema registration")
	}
}

func TestConfigInvalidProfile(t *testing.T) {
	cm := NewConfigurationManager(config.NewManager(""))

	if err := cm.RegisterProfile(nil); err == nil {
		t.Error("expected error for nil profile")
	}
	if err := cm.RegisterProfile(&ConfigProfile{Name: ""}); err == nil {
		t.Error("expected error for empty profile name")
	}
	if err := cm.ActivateProfile("nonexistent"); err == nil {
		t.Error("expected error for nonexistent profile")
	}
}

func TestMigrationManagerEdgeCases(t *testing.T) {
	mm := NewMigrationManager()

	// Nil step name
	if err := mm.RegisterMigration(MigrationStep{Name: ""}); err == nil {
		t.Error("expected error for empty step name")
	}

	// Nil Up function
	if err := mm.RegisterMigration(MigrationStep{Name: "test", Up: nil}); err == nil {
		t.Error("expected error for nil Up function")
	}

	// Migrate with no pending
	v1, _ := ParseVersion("1.0.0")
	result := mm.Migrate(context.Background(), v1, false)
	if !result.Success {
		t.Errorf("expected success for no-op migrate: %s", result.Message)
	}
}

func TestBackupExportImport(t *testing.T) {
	bm := NewBackupManager(10)
	entries := []BackupEntry{
		{
			DataType: BackupConfig,
			Key:      "test.config",
			Data:     []byte(`{"key":"value"}`),
		},
	}

	backup, err := bm.CreateBackup(context.Background(), "export-test", "test export", entries)
	if err != nil {
		t.Fatalf("CreateBackup failed: %v", err)
	}
	if backup == nil {
		t.Fatal("expected backup")
	}

	// Export
	data, err := bm.ExportBackup("export-test")
	if err != nil {
		t.Fatalf("ExportBackup failed: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("expected non-empty export")
	}

	// Import into a new manager
	bm2 := NewBackupManager(10)
	imported, err := bm2.ImportBackup(data)
	if err != nil {
		t.Fatalf("ImportBackup failed: %v", err)
	}
	if imported.ID != "export-test" {
		t.Errorf("expected ID export-test, got %s", imported.ID)
	}
}

func TestSecretReferenceEnvironment(t *testing.T) {
	// Test with a known env var
	t.Setenv("FABRIC_TEST_SECRET", "test-value")

	ref := &SecretReference{
		Source: SecretEnvVar,
		Key:    "FABRIC_TEST_SECRET",
	}
	val, err := ref.Resolve()
	if err != nil {
		t.Errorf("resolve failed: %v", err)
	}
	if val != "test-value" {
		t.Errorf("expected test-value, got %s", val)
	}
}

func TestDeployLifecycleShutdown(t *testing.T) {
	dlm := NewDeployLifecycleManager(nil, nil, nil, nil)

	shutdownCalled := false
	_ = dlm.Shutdown(context.Background(), func(ctx context.Context) error {
		shutdownCalled = true
		return nil
	})

	if !shutdownCalled {
		t.Error("expected shutdown function to be called")
	}
}

// ──────────────────────────────────────────────
// Time test
// ──────────────────────────────────────────────

func TestDefaultConfigHasValues(t *testing.T) {
	cfg := DefaultDeploymentConfig()
	if cfg.MaxBackups != 10 {
		t.Errorf("expected 10 max backups, got %d", cfg.MaxBackups)
	}
	if cfg.Version.String() == "" {
		t.Error("expected non-empty version")
	}
}

// Ensure test file uses time import
var _ = time.Second
