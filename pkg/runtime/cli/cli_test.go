package cli

import (
	"bytes"
	"strings"
	"testing"
)

func TestNewCLI(t *testing.T) {
	c := New("test", "1.0.0")
	if c.Name != "test" {
		t.Fatalf("expected name test, got %s", c.Name)
	}
	if c.Version != "1.0.0" {
		t.Fatalf("expected version 1.0.0, got %s", c.Version)
	}
}

func TestCLIAddCommand(t *testing.T) {
	c := New("test", "1.0.0")
	called := false

	c.AddCommand(&Command{
		Name: "hello",
		Run: func(ctx *Context) error {
			called = true
			return nil
		},
	})

	err := c.Run([]string{"hello"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("command was not executed")
	}
}

func TestCLIUnknownCommand(t *testing.T) {
	c := New("test", "1.0.0")
	err := c.Run([]string{"nonexistent"})
	if err == nil {
		t.Fatal("expected error for unknown command")
	}
	if !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("expected 'unknown command' error, got %v", err)
	}
}

func TestCLIVersion(t *testing.T) {
	var buf bytes.Buffer
	c := New("test", "2.0.0")
	c.SetOutput(&buf)

	err := c.Run([]string{"--version"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), "2.0.0") {
		t.Fatalf("expected version in output, got %s", buf.String())
	}
}

func TestCLIHelp(t *testing.T) {
	var buf bytes.Buffer
	c := New("test", "1.0.0")
	c.SetOutput(&buf)
	c.AddCommand(&Command{Name: "status", Usage: "Show status"})

	err := c.Run([]string{"--help"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), "status") {
		t.Fatalf("expected 'status' in help output, got %s", buf.String())
	}
}

func TestCommandWithFlags(t *testing.T) {
	c := New("test", "1.0.0")
	var name string

	c.AddCommand(&Command{
		Name: "greet",
		Flags: []Flag{
			{Name: "name", Short: "n", Usage: "Name to greet", Required: true},
		},
		Run: func(ctx *Context) error {
			name = ctx.Flag("name")
			return nil
		},
	})

	err := c.Run([]string{"greet", "--name", "World"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if name != "World" {
		t.Fatalf("expected name=World, got %s", name)
	}
}

func TestCommandWithFlags_ShortForm(t *testing.T) {
	c := New("test", "1.0.0")
	var name string

	c.AddCommand(&Command{
		Name: "greet",
		Flags: []Flag{
			{Name: "name", Short: "n", Usage: "Name to greet", Required: true},
		},
		Run: func(ctx *Context) error {
			name = ctx.Flag("n")
			return nil
		},
	})

	err := c.Run([]string{"greet", "-n", "World"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if name != "World" {
		t.Fatalf("expected name=World, got %s", name)
	}
}

func TestCommandWithFlags_Equals(t *testing.T) {
	c := New("test", "1.0.0")
	var val string

	c.AddCommand(&Command{
		Name: "test",
		Flags: []Flag{
			{Name: "value", Usage: "Test value"},
		},
		Run: func(ctx *Context) error {
			val = ctx.Flag("value")
			return nil
		},
	})

	err := c.Run([]string{"test", "--value=hello"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "hello" {
		t.Fatalf("expected val=hello, got %s", val)
	}
}

func TestCommandWithRequiredFlagMissing(t *testing.T) {
	c := New("test", "1.0.0")
	c.AddCommand(&Command{
		Name: "test",
		Flags: []Flag{
			{Name: "required", Usage: "Required flag", Required: true},
		},
		Run: func(ctx *Context) error {
			return nil
		},
	})

	err := c.Run([]string{"test"})
	if err == nil {
		t.Fatal("expected error for missing required flag")
	}
}

func TestSubcommands(t *testing.T) {
	c := New("test", "1.0.0")
	var called bool

	parent := &Command{
		Name: "parent",
		Subcommands: map[string]*Command{
			"child": {
				Name: "child",
				Run: func(ctx *Context) error {
					called = true
					return nil
				},
			},
		},
	}
	c.AddCommand(parent)

	err := c.Run([]string{"parent", "child"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("subcommand was not executed")
	}
}

func TestFormatOutput_JSON(t *testing.T) {
	data := map[string]interface{}{"name": "test", "value": 42}
	output := FormatOutput(data, OutputFormatJSON)
	if !strings.Contains(output, `"name"`) {
		t.Fatalf("expected JSON with name field, got %s", output)
	}
	if !strings.Contains(output, `"test"`) {
		t.Fatalf("expected JSON with test value, got %s", output)
	}
}

func TestFormatOutput_YAML(t *testing.T) {
	data := map[string]interface{}{"name": "test", "value": 42}
	output := FormatOutput(data, OutputFormatYAML)
	if !strings.Contains(output, "name: test") {
		t.Fatalf("expected YAML with name: test, got %s", output)
	}
}

func TestFormatOutput_Text(t *testing.T) {
	output := FormatOutput("hello world", OutputFormatText)
	if output != "hello world" {
		t.Fatalf("expected 'hello world', got %s", output)
	}
}

func TestParseOutputFormat(t *testing.T) {
	if ParseOutputFormat("json") != OutputFormatJSON {
		t.Fatal("expected JSON format")
	}
	if ParseOutputFormat("yaml") != OutputFormatYAML {
		t.Fatal("expected YAML format")
	}
	if ParseOutputFormat("text") != OutputFormatText {
		t.Fatal("expected Text format")
	}
	if ParseOutputFormat("unknown") != OutputFormatText {
		t.Fatal("expected default Text format")
	}
}

func TestContext_Println(t *testing.T) {
	var buf bytes.Buffer
	ctx := &Context{Stdout: &buf}
	ctx.Println("hello")
	if !strings.Contains(buf.String(), "hello") {
		t.Fatalf("expected 'hello' in output, got %s", buf.String())
	}
}

func TestFlagParsing_Defaults(t *testing.T) {
	flags := []Flag{
		{Name: "timeout", Default: "30s"},
		{Name: "verbose", Default: "false"},
	}
	result, _, err := parseFlags([]string{}, flags)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["timeout"] != "30s" {
		t.Fatalf("expected timeout=30s, got %s", result["timeout"])
	}
}

func TestCommandHelpOutput(t *testing.T) {
	var buf bytes.Buffer
	cmd := &Command{
		Name:      "test",
		Usage:     "Test command",
		ShortHelp: "A test command for testing",
		Flags: []Flag{
			{Name: "flag1", Usage: "First flag"},
		},
	}
	cmd.printHelp(&buf, "app")
	output := buf.String()
	if !strings.Contains(output, "test") {
		t.Fatalf("expected test command name in help output, got %s", output)
	}
}

func TestBashCompletion(t *testing.T) {
	var buf bytes.Buffer
	c := New("fabric", "1.0.0")
	c.AddCommand(&Command{Name: "status", Usage: "Show status"})
	c.AddCommand(&Command{Name: "config", Usage: "Manage config"})

	PrintBashCompletion(c, &buf)
	output := buf.String()
	if !strings.Contains(output, "fabric") {
		t.Fatalf("expected fabric in completion, got %s", output)
	}
	if !strings.Contains(output, "status") {
		t.Fatalf("expected status in completion, got %s", output)
	}
	if !strings.Contains(output, "config") {
		t.Fatalf("expected config in completion, got %s", output)
	}
}

func TestZshCompletion(t *testing.T) {
	var buf bytes.Buffer
	c := New("fabric", "1.0.0")
	c.AddCommand(&Command{Name: "status"})

	PrintZshCompletion(c, &buf)
	output := buf.String()
	if !strings.Contains(output, "fabric") {
		t.Fatalf("expected fabric in completion, got %s", output)
	}
}

func TestLevenshteinDistance(t *testing.T) {
	if levenshtein("hello", "hello") != 0 {
		t.Fatal("expected 0 for identical strings")
	}
	if levenshtein("hello", "hallo") != 1 {
		t.Fatal("expected 1 distance")
	}
	if levenshtein("hello", "") != 5 {
		t.Fatal("expected full length for empty string")
	}
}

func TestSuggestions(t *testing.T) {
	c := New("test", "1.0.0")
	c.AddCommand(&Command{Name: "status"})
	c.AddCommand(&Command{Name: "start"})
	c.AddCommand(&Command{Name: "stop"})

	suggestions := c.suggestions("statu")
	if len(suggestions) == 0 {
		t.Fatal("expected at least 1 suggestion")
	}
}

func TestNestedJSONOutput(t *testing.T) {
	data := map[string]interface{}{
		"name": "test",
		"nested": map[string]interface{}{
			"key": "value",
		},
		"list": []interface{}{1, 2, 3},
	}

	json := FormatOutput(data, OutputFormatJSON)
	if !strings.Contains(json, "nested") {
		t.Fatalf("expected nested key in JSON output, got %s", json)
	}
}
