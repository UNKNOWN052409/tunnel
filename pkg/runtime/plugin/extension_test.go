package plugin

import (
	"context"
	"testing"
)

type testExtension struct {
	name    string
	extType ExtensionType
}

func (e *testExtension) Type() ExtensionType           { return e.extType }
func (e *testExtension) Name() string                  { return e.name }
func (e *testExtension) Description() string           { return "test extension" }
func (e *testExtension) Init(ctx context.Context, host Host) error { return nil }
func (e *testExtension) Start(ctx context.Context) error          { return nil }
func (e *testExtension) Stop(ctx context.Context) error           { return nil }

func TestExtensionRegistryRegister(t *testing.T) {
	er := NewExtensionRegistry()
	ext := &testExtension{name: "test.ext", extType: ExtCLI}

	if err := er.Register(ext); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
}

func TestExtensionRegistryLookup(t *testing.T) {
	er := NewExtensionRegistry()
	er.Register(&testExtension{name: "my.ext", extType: ExtManagement})

	got, ok := er.Lookup("my.ext")
	if !ok {
		t.Fatal("expected extension to exist")
	}
	if got.Name() != "my.ext" {
		t.Fatalf("expected name my.ext, got %s", got.Name())
	}
}

func TestExtensionRegistryLookupMissing(t *testing.T) {
	er := NewExtensionRegistry()
	_, ok := er.Lookup("missing")
	if ok {
		t.Fatal("expected missing extension to return false")
	}
}

func TestExtensionRegistryDuplicate(t *testing.T) {
	er := NewExtensionRegistry()
	er.Register(&testExtension{name: "dup", extType: ExtCLI})
	err := er.Register(&testExtension{name: "dup", extType: ExtCLI})
	if err == nil {
		t.Fatal("expected error on duplicate registration")
	}
}

func TestExtensionRegistryListByType(t *testing.T) {
	er := NewExtensionRegistry()
	er.Register(&testExtension{name: "cli", extType: ExtCLI})
	er.Register(&testExtension{name: "auth", extType: ExtAuthProvider})

	cli := er.ListByType(ExtCLI)
	if len(cli) != 1 {
		t.Fatalf("expected 1 CLI extension, got %d", len(cli))
	}

	all := er.ListAll()
	if len(all) != 2 {
		t.Fatalf("expected 2 total extensions, got %d", len(all))
	}
}

func TestExtensionRegistryUnregister(t *testing.T) {
	er := NewExtensionRegistry()
	er.Register(&testExtension{name: "removable", extType: ExtProtocol})
	er.Unregister("removable")

	_, ok := er.Lookup("removable")
	if ok {
		t.Fatal("expected extension to be removed")
	}
}

func TestExtensionRegistryEmptyList(t *testing.T) {
	er := NewExtensionRegistry()
	all := er.ListAll()
	if len(all) != 0 {
		t.Fatalf("expected 0 extensions, got %d", len(all))
	}

	byType := er.ListByType(ExtCLI)
	if len(byType) != 0 {
		t.Fatalf("expected 0 CLI extensions, got %d", len(byType))
	}
}

func TestExtensionRegistryLifecycle(t *testing.T) {
	er := NewExtensionRegistry()
	ext := &testExtension{name: "lifecycle", extType: ExtRouting}
	er.Register(ext)

	ctx := context.Background()
	if err := er.InitAll(ctx, nil); err != nil {
		t.Fatalf("InitAll failed: %v", err)
	}

	if err := er.StartAll(ctx); err != nil {
		t.Fatalf("StartAll failed: %v", err)
	}

	if err := er.StopAll(ctx); err != nil {
		t.Fatalf("StopAll failed: %v", err)
	}
}

func TestExtensionTypeString(t *testing.T) {
	cases := []struct {
		et   ExtensionType
		want string
	}{
		{ExtCLI, "CLI"},
		{ExtManagement, "MANAGEMENT"},
		{ExtProtocol, "PROTOCOL"},
		{ExtTelemetryBackend, "TELEMETRY"},
		{ExtStorageBackend, "STORAGE"},
		{ExtAuthProvider, "AUTH"},
		{ExtTransport, "TRANSPORT"},
		{ExtTunnel, "TUNNEL"},
		{ExtRouting, "ROUTING"},
		{ExtSecurity, "SECURITY"},
		{ExtKnowledge, "KNOWLEDGE"},
		{ExtOptimization, "OPTIMIZATION"},
	}

	for _, c := range cases {
		if c.et.String() != c.want {
			t.Errorf("ExtensionType(%d).String() = %s, want %s", c.et, c.et.String(), c.want)
		}
	}
}

func TestExtensionRegistryNil(t *testing.T) {
	er := NewExtensionRegistry()
	err := er.Register(nil)
	if err == nil {
		t.Fatal("expected error registering nil extension")
	}
}

func TestExtensionRegistryEmptyName(t *testing.T) {
	er := NewExtensionRegistry()
	err := er.Register(&testExtension{name: "", extType: ExtCLI})
	if err == nil {
		t.Fatal("expected error for empty name")
	}
}

// CLICommands test
type cliExt struct {
	testExtension
	commands []CLICommand
}

func (c *cliExt) Commands() []CLICommand { return c.commands }

func TestExtractCLICommands(t *testing.T) {
	er := NewExtensionRegistry()

	cli := &cliExt{
		testExtension: testExtension{name: "cli-helper", extType: ExtCLI},
		commands: []CLICommand{
			{Name: "hello", Description: "says hello"},
		},
	}
	er.Register(cli)

	cmds := er.ExtractCLICommands()
	if len(cmds) != 1 {
		t.Fatalf("expected 1 CLI command, got %d", len(cmds))
	}
	if cmds[0].Name != "hello" {
		t.Fatalf("expected hello, got %s", cmds[0].Name)
	}
}

func TestExtractCLICommandsNone(t *testing.T) {
	er := NewExtensionRegistry()
	cmds := er.ExtractCLICommands()
	if len(cmds) != 0 {
		t.Fatalf("expected 0 commands, got %d", len(cmds))
	}
}

// Ensure not-used imports compile
var _ = context.Background
