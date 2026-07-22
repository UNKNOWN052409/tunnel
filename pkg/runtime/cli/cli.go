// Package cli implements the Fabric Runtime CLI Framework.
//
// The CLI is a reusable library that cmd/fabricd imports. It supports
// interactive, script, and automation modes with JSON/YAML/text output.
//
// Usage:
//
//	cli := cli.New("fabric", "1.0.0")
//	cli.AddCommand(&cli.Command{
//	    Name: "status",
//	    Run: func(ctx *cli.Context) error {
//	        ctx.Println("runtime is running")
//	        return nil
//	    },
//	})
//	cli.Run(os.Args[1:])
package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"
)

// ──────────────────────────────────────────────
// CLI
// ──────────────────────────────────────────────

// CLI is the top-level command-line application.
type CLI struct {
	Name        string
	Version     string
	Commands    map[string]*Command
	GlobalFlags []Flag
	writer      io.Writer
	errWriter   io.Writer
}

// New creates a new CLI application.
func New(name, version string) *CLI {
	return &CLI{
		Name:      name,
		Version:   version,
		Commands:  make(map[string]*Command),
		writer:    os.Stdout,
		errWriter: os.Stderr,
	}
}

// SetOutput sets the output writer (for testing).
func (c *CLI) SetOutput(w io.Writer) { c.writer = w }

// SetErrorOutput sets the error output writer.
func (c *CLI) SetErrorOutput(w io.Writer) { c.errWriter = w }

// AddCommand registers a top-level command.
func (c *CLI) AddCommand(cmd *Command) {
	if cmd == nil {
		return
	}
	c.Commands[cmd.Name] = cmd
	if cmd.Aliases != nil {
		for _, alias := range cmd.Aliases {
			c.Commands[alias] = cmd
		}
	}
}

// AddCommands registers multiple commands.
func (c *CLI) AddCommands(cmds []*Command) {
	for _, cmd := range cmds {
		c.AddCommand(cmd)
	}
}

// Run parses args and executes the matching command.
func (c *CLI) Run(args []string) error {
	if len(args) == 0 {
		c.printHelp()
		return nil
	}

	// Handle global flags
	remaining := args
	for len(remaining) > 0 {
		switch remaining[0] {
		case "--help", "-h":
			c.printHelp()
			return nil
		case "--version", "-v":
			fmt.Fprintf(c.writer, "%s version %s\n", c.Name, c.Version)
			return nil
		default:
			goto parseCommand
		}
	}
	parseCommand:

	cmdName := remaining[0]
	cmdArgs := remaining[1:]

	cmd, exists := c.Commands[cmdName]
	if !exists {
		// Check for similar commands
		suggestions := c.suggestions(cmdName)
		if len(suggestions) > 0 {
			return fmt.Errorf("unknown command: %s\nDid you mean: %s?", cmdName, strings.Join(suggestions, ", "))
		}
		return fmt.Errorf("unknown command: %s\nRun '%s --help' for usage", cmdName, c.Name)
	}

	ctx := &Context{
		CLI:          c,
		Command:      cmd,
		Args:         cmdArgs,
		OutputFormat: OutputFormatText,
		Stdout:       c.writer,
		Stderr:       c.errWriter,
	}

	return c.executeCommand(ctx, cmd, cmdArgs)
}

// executeCommand runs a command with flag parsing.
func (c *CLI) executeCommand(ctx *Context, cmd *Command, args []string) error {
	// Parse flags
	flags, remaining, err := parseFlags(args, cmd.Flags)
	if err != nil {
		return err
	}
	ctx.Flags = flags

	// Check for subcommand
	if len(remaining) > 0 && cmd.Subcommands != nil {
		subName := remaining[0]
		if sub, ok := cmd.Subcommands[subName]; ok {
			ctx.Command = sub
			return c.executeCommand(ctx, sub, remaining[1:])
		}
	}

	// Check for --help on command
	if ctx.HasFlag("help") {
		cmd.printHelp(c.writer, c.Name)
		return nil
	}

	// Validate required flags
	for _, f := range cmd.Flags {
		if f.Required {
			if _, ok := flags[f.Name]; !ok {
				if f.Short != "" {
					if _, ok := flags[f.Short]; !ok {
						return fmt.Errorf("required flag --%s/-%s not set", f.Name, f.Short)
					}
				} else {
					return fmt.Errorf("required flag --%s not set", f.Name)
				}
			}
		}
	}

	// Set remaining args
	ctx.Args = remaining

	if cmd.Run == nil {
		return fmt.Errorf("command %s has no handler", cmd.Name)
	}

	return cmd.Run(ctx)
}

// printHelp prints global help.
func (c *CLI) printHelp() {
	fmt.Fprintf(c.writer, "Usage: %s [global-flags] <command> [args]\n\n", c.Name)
	fmt.Fprintf(c.writer, "Global Flags:\n")
	fmt.Fprintf(c.writer, "  --help, -h       Show help\n")
	fmt.Fprintf(c.writer, "  --version, -v    Show version\n\n")

	fmt.Fprintf(c.writer, "Commands:\n")
	// Sort commands by name
	names := make([]string, 0, len(c.Commands))
	seen := make(map[string]bool)
	for _, cmd := range c.Commands {
		if !seen[cmd.Name] {
			names = append(names, cmd.Name)
			seen[cmd.Name] = true
		}
	}
	sort.Strings(names)

	w := tabwriter.NewWriter(c.writer, 0, 8, 2, ' ', 0)
	for _, name := range names {
		cmd := c.Commands[name]
		usage := cmd.Usage
		if usage == "" {
			usage = cmd.ShortHelp
		}
		if usage == "" {
			usage = "No description"
		}
		fmt.Fprintf(w, "  %s\t%s\n", name, usage)
	}
	w.Flush()
}

// suggestions returns similar command names.
func (c *CLI) suggestions(name string) []string {
	result := make([]string, 0)
	for cmdName := range c.Commands {
		if strings.HasPrefix(cmdName, name) || levenshtein(cmdName, name) <= 2 {
			result = append(result, cmdName)
		}
	}
	sort.Strings(result)
	if len(result) > 3 {
		result = result[:3]
	}
	return result
}

// ──────────────────────────────────────────────
// Command
// ──────────────────────────────────────────────

// Command defines a single CLI command.
type Command struct {
	Name        string
	Aliases     []string
	Usage       string
	ShortHelp   string
	LongHelp    string
	Flags       []Flag
	Run         func(ctx *Context) error
	Subcommands map[string]*Command
}

// AddSubcommand adds a subcommand to this command.
func (cmd *Command) AddSubcommand(sub *Command) {
	if cmd.Subcommands == nil {
		cmd.Subcommands = make(map[string]*Command)
	}
	cmd.Subcommands[sub.Name] = sub
	for _, alias := range sub.Aliases {
		cmd.Subcommands[alias] = sub
	}
}

// printHelp prints command-specific help.
func (cmd *Command) printHelp(w io.Writer, appName string) {
	fmt.Fprintf(w, "Usage: %s %s [flags] [args]\n\n", appName, cmd.Name)
	if cmd.ShortHelp != "" {
		fmt.Fprintf(w, "%s\n\n", cmd.ShortHelp)
	}
	if cmd.LongHelp != "" {
		fmt.Fprintf(w, "%s\n\n", cmd.LongHelp)
	}
	if len(cmd.Flags) > 0 {
		fmt.Fprintf(w, "Flags:\n")
		tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
		for _, f := range cmd.Flags {
			short := ""
			if f.Short != "" {
				short = fmt.Sprintf("-%s", f.Short)
			}
			required := ""
			if f.Required {
				required = " (required)"
			}
			defaultStr := ""
			if f.Default != nil {
				defaultStr = fmt.Sprintf(" (default: %v)", f.Default)
			}
			fmt.Fprintf(tw, "  --%s, %s\t%s%s%s\n", f.Name, short, f.Usage, required, defaultStr)
		}
		tw.Flush()
	}
	if cmd.Subcommands != nil && len(cmd.Subcommands) > 0 {
		fmt.Fprintf(w, "\nSubcommands:\n")
		names := make([]string, 0, len(cmd.Subcommands))
		seen := make(map[string]bool)
		for _, sub := range cmd.Subcommands {
			if !seen[sub.Name] {
				names = append(names, sub.Name)
				seen[sub.Name] = true
			}
		}
		sort.Strings(names)
		tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
		for _, name := range names {
			sub := cmd.Subcommands[name]
			usage := sub.Usage
			if usage == "" {
				usage = sub.ShortHelp
			}
			fmt.Fprintf(tw, "  %s\t%s\n", name, usage)
		}
		tw.Flush()
	}
}

// ──────────────────────────────────────────────
// Flag
// ──────────────────────────────────────────────

// Flag defines a command-line flag.
type Flag struct {
	Name     string
	Short    string
	Usage    string
	Type     FlagType
	Default  interface{}
	Required bool
}

// FlagType enumerates flag value types.
type FlagType int8

const (
	FlagString FlagType = iota
	FlagInt
	FlagBool
	FlagDuration
)

// ──────────────────────────────────────────────
// Context
// ──────────────────────────────────────────────

// OutputFormat controls how command output is rendered.
type OutputFormat int8

const (
	OutputFormatText OutputFormat = iota
	OutputFormatJSON
	OutputFormatYAML
)

func (f OutputFormat) String() string {
	switch f {
	case OutputFormatText:
		return "text"
	case OutputFormatJSON:
		return "json"
	case OutputFormatYAML:
		return "yaml"
	default:
		return "text"
	}
}

// ParseOutputFormat parses a format string.
func ParseOutputFormat(s string) OutputFormat {
	switch strings.ToLower(s) {
	case "json":
		return OutputFormatJSON
	case "yaml", "yml":
		return OutputFormatYAML
	default:
		return OutputFormatText
	}
}

// Context provides command execution context.
type Context struct {
	CLI          *CLI
	Command      *Command
	Args         []string
	Flags        map[string]string
	OutputFormat OutputFormat
	Stdout       io.Writer
	Stderr       io.Writer
}

// HasFlag checks if a flag was set.
func (ctx *Context) HasFlag(name string) bool {
	if ctx.Flags == nil {
		return false
	}
	_, ok := ctx.Flags[name]
	return ok
}

// Flag returns the value of a flag.
func (ctx *Context) Flag(name string) string {
	if ctx.Flags == nil {
		return ""
	}
	return ctx.Flags[name]
}

// Println writes a line to stdout.
func (ctx *Context) Println(args ...interface{}) {
	fmt.Fprintln(ctx.Stdout, args...)
}

// Printf writes formatted output to stdout.
func (ctx *Context) Printf(format string, args ...interface{}) {
	fmt.Fprintf(ctx.Stdout, format, args...)
}

// PrintError writes a line to stderr.
func (ctx *Context) PrintError(args ...interface{}) {
	fmt.Fprintln(ctx.Stderr, args...)
}

// ──────────────────────────────────────────────
// Output formatting
// ──────────────────────────────────────────────

// FormatOutput converts data to the requested output format.
func FormatOutput(data interface{}, format OutputFormat) string {
	switch format {
	case OutputFormatJSON:
		return formatJSON(data)
	case OutputFormatYAML:
		return formatYAML(data)
	default:
		return formatText(data)
	}
}

func formatJSON(data interface{}) string {
	b, err := encodeJSON(data)
	if err != nil {
		return fmt.Sprintf("error: %v", err)
	}
	return string(b)
}

func formatYAML(data interface{}) string {
	b := yamlEncode(data)
	return string(b)
}

func formatText(data interface{}) string {
	switch v := data.(type) {
	case string:
		return v
	case error:
		return v.Error()
	default:
		b, err := encodeJSON(data)
		if err != nil {
			return fmt.Sprintf("%v", data)
		}
		return string(b)
	}
}

// ──────────────────────────────────────────────
// Flag parsing
// ──────────────────────────────────────────────

func parseFlags(args []string, flags []Flag) (map[string]string, []string, error) {
	result := make(map[string]string)
	remaining := make([]string, 0)

	// Set defaults
	for _, f := range flags {
		if f.Default != nil {
			result[f.Name] = fmt.Sprintf("%v", f.Default)
			if f.Short != "" {
				result[f.Short] = fmt.Sprintf("%v", f.Default)
			}
		}
	}

	for i := 0; i < len(args); i++ {
		arg := args[i]

		if !strings.HasPrefix(arg, "-") {
			remaining = append(remaining, arg)
			continue
		}

		// --flag=value
		if strings.HasPrefix(arg, "--") {
			name, value, hasEquals := splitFlag(arg)
			if hasEquals {
				result[name] = value
				continue
			}
			// --flag value
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				result[name] = args[i+1]
				i++
			} else {
				result[name] = "true" // boolean flag
			}
			continue
		}

		// -f value
		if strings.HasPrefix(arg, "-") && len(arg) == 2 {
			shortName := string(arg[1])
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				result[shortName] = args[i+1]
				i++
			} else {
				result[shortName] = "true"
			}
			continue
		}

		remaining = append(remaining, arg)
	}

	return result, remaining, nil
}

func splitFlag(arg string) (string, string, bool) {
	eqIdx := strings.IndexByte(arg, '=')
	if eqIdx < 0 {
		return strings.TrimPrefix(arg, "--"), "", false
	}
	return strings.TrimPrefix(arg[:eqIdx], "--"), arg[eqIdx+1:], true
}

// ──────────────────────────────────────────────
// Shell completion
// ──────────────────────────────────────────────

// PrintBashCompletion generates bash completion script.
func PrintBashCompletion(cli *CLI, w io.Writer) {
	fmt.Fprintf(w, `#!/bin/bash
_%[1]s_completions() {
    local cur="${COMP_WORDS[COMP_CWORD]}"
    local prev="${COMP_WORDS[COMP_CWORD-1]}"
    local commands="`, cli.Name)
	first := true
	seen := make(map[string]bool)
	for _, cmd := range cli.Commands {
		if !seen[cmd.Name] {
			if !first {
				fmt.Fprintf(w, " ")
			}
			fmt.Fprintf(w, "%s", cmd.Name)
			seen[cmd.Name] = true
			first = false
		}
	}
	fmt.Fprintf(w, `"
    COMPREPLY=( $(compgen -W "${commands}" -- "${cur}") )
}
complete -F _%[1]s_completions %[1]s
`, cli.Name)
}

// PrintZshCompletion generates zsh completion script.
func PrintZshCompletion(cli *CLI, w io.Writer) {
	fmt.Fprintf(w, `#compdef %[1]s

_%[1]s() {
    local -a commands
    commands=(`, cli.Name)
	seen := make(map[string]bool)
	for _, cmd := range cli.Commands {
		if !seen[cmd.Name] {
			fmt.Fprintf(w, "\n        '%s:%s'", cmd.Name, cmd.ShortHelp)
			seen[cmd.Name] = true
		}
	}
	fmt.Fprintf(w, `
    )
    _describe '%[1]s' commands
}
_%[1]s "$@"
`, cli.Name)
}

// ──────────────────────────────────────────────
// JSON / YAML encoding
// ──────────────────────────────────────────────

func encodeJSON(v interface{}) ([]byte, error) {
	return json.Marshal(v)
}

func yamlEncode(v interface{}) []byte {
	// Simple YAML-like encoding for supported types
	switch val := v.(type) {
	case map[string]interface{}:
		return yamlEncodeMap(val, 0)
	case []interface{}:
		return yamlEncodeSlice(val, 0)
	case string:
		return []byte(val + "\n")
	default:
		return []byte(fmt.Sprintf("%v\n", v))
	}
}

func yamlEncodeMap(m map[string]interface{}, indent int) []byte {
	prefix := strings.Repeat("  ", indent)
	var result []byte
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := m[k]
		switch val := v.(type) {
		case map[string]interface{}:
			result = append(result, []byte(fmt.Sprintf("%s%s:\n", prefix, k))...)
			result = append(result, yamlEncodeMap(val, indent+1)...)
		case []interface{}:
			result = append(result, []byte(fmt.Sprintf("%s%s:\n", prefix, k))...)
			result = append(result, yamlEncodeSlice(val, indent+1)...)
		default:
			result = append(result, []byte(fmt.Sprintf("%s%s: %v\n", prefix, k, val))...)
		}
	}
	return result
}

func yamlEncodeSlice(s []interface{}, indent int) []byte {
	prefix := strings.Repeat("  ", indent)
	var result []byte
	for _, v := range s {
		switch val := v.(type) {
		case map[string]interface{}:
			result = append(result, []byte(fmt.Sprintf("%s- ", prefix))...)
			result = append(result, yamlEncodeMap(val, indent+1)...)
		default:
			result = append(result, []byte(fmt.Sprintf("%s- %v\n", prefix, val))...)
		}
	}
	return result
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func levenshtein(a, b string) int {
	if len(a) == 0 {
		return len(b)
	}
	if len(b) == 0 {
		return len(a)
	}
	matrix := make([][]int, len(a)+1)
	for i := range matrix {
		matrix[i] = make([]int, len(b)+1)
		matrix[i][0] = i
	}
	for j := 0; j <= len(b); j++ {
		matrix[0][j] = j
	}
	for i := 1; i <= len(a); i++ {
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			matrix[i][j] = min3(matrix[i-1][j]+1, matrix[i][j-1]+1, matrix[i-1][j-1]+cost)
		}
	}
	return matrix[len(a)][len(b)]
}

func min3(a, b, c int) int {
	if a < b {
		if a < c {
			return a
		}
		return c
	}
	if b < c {
		return b
	}
	return c
}

// Ensure time import is used
var _ = time.Second
