package cli

import (
	"strings"
)

// ──────────────────────────────────────────────
// Built-in Command Builder
// ──────────────────────────────────────────────

// AddCommonCommands adds common management commands to a CLI.
// These commands work with a FabricRuntime via a command dispatch function.
func AddCommonCommands(cli *CLI, dispatch func(command string, args map[string]interface{}) (interface{}, error)) {
	cli.AddCommand(buildRuntimeCommand(dispatch))
	cli.AddCommand(buildConfigCommand(dispatch))
	cli.AddCommand(buildPluginCommand(dispatch))
	cli.AddCommand(buildSecurityCommand(dispatch))
	cli.AddCommand(buildHealthCommand(dispatch))
	cli.AddCommand(buildMetricsCommand(dispatch))
	cli.AddCommand(buildCompletionCommand(cli))
}

// ──────────────────────────────────────────────
// Runtime command
// ──────────────────────────────────────────────

func buildRuntimeCommand(dispatch func(string, map[string]interface{}) (interface{}, error)) *Command {
	return &Command{
		Name:      "runtime",
		Usage:     "Manage the runtime lifecycle",
		ShortHelp: "View status, info, and manage runtime lifecycle",
		Subcommands: map[string]*Command{
			"status": {
				Name:    "status",
				Usage:   "Show runtime status",
				Run: func(ctx *Context) error {
					data, err := dispatch("system.status", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"info": {
				Name:  "info",
				Usage: "Show runtime system information",
				Flags: []Flag{
					{Name: "format", Usage: "Output format (text|json|yaml)", Default: "text"},
				},
				Run: func(ctx *Context) error {
					ctx.OutputFormat = ParseOutputFormat(ctx.Flag("format"))
					data, err := dispatch("system.info", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"version": {
				Name:  "version",
				Usage: "Show runtime version",
				Run: func(ctx *Context) error {
					data, err := dispatch("system.version", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Config command
// ──────────────────────────────────────────────

func buildConfigCommand(dispatch func(string, map[string]interface{}) (interface{}, error)) *Command {
	return &Command{
		Name:      "config",
		Usage:     "Manage runtime configuration",
		ShortHelp: "View, set, validate, diff, and rollback configuration",
		Flags: []Flag{
			{Name: "format", Short: "f", Usage: "Output format (text|json|yaml)", Default: "text"},
		},
		Subcommands: map[string]*Command{
			"get": {
				Name:  "get",
				Usage: "Get configuration value(s)",
				Flags: []Flag{
					{Name: "key", Short: "k", Usage: "Config key (dot-separated path)"},
				},
				Run: func(ctx *Context) error {
					ctx.OutputFormat = ParseOutputFormat(ctx.Flag("format"))
					payload := map[string]interface{}{}
					if k := ctx.Flag("key"); k != "" {
						payload["key"] = k
					}
					data, err := dispatch("config.get", payload)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"set": {
				Name:  "set",
				Usage: "Set configuration value",
				Flags: []Flag{
					{Name: "key", Short: "k", Usage: "Config key", Required: true},
					{Name: "value", Short: "v", Usage: "Config value", Required: true},
				},
				Run: func(ctx *Context) error {
					payload := map[string]interface{}{
						"key":   ctx.Flag("key"),
						"value": ctx.Flag("value"),
					}
					data, err := dispatch("config.set", payload)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"list": {
				Name:  "list",
				Usage: "List all configuration keys",
				Run: func(ctx *Context) error {
					data, err := dispatch("config.list", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"validate": {
				Name:  "validate",
				Usage: "Validate current configuration",
				Run: func(ctx *Context) error {
					data, err := dispatch("config.validate", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"diff": {
				Name:  "diff",
				Usage: "Show config differences between versions",
				Run: func(ctx *Context) error {
					data, err := dispatch("config.diff", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"rollback": {
				Name:  "rollback",
				Usage: "Rollback configuration to a previous version",
				Flags: []Flag{
					{Name: "version", Usage: "Target version number", Required: true},
				},
				Run: func(ctx *Context) error {
					payload := map[string]interface{}{
						"version": ctx.Flag("version"),
					}
					data, err := dispatch("config.rollback", payload)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Plugin command
// ──────────────────────────────────────────────

func buildPluginCommand(dispatch func(string, map[string]interface{}) (interface{}, error)) *Command {
	return &Command{
		Name:      "plugin",
		Usage:     "Manage plugins",
		ShortHelp: "List, start, stop, and reload plugins",
		Subcommands: map[string]*Command{
			"list": {
				Name:  "list",
				Usage: "List registered plugins",
				Run: func(ctx *Context) error {
					data, err := dispatch("plugin.list", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"status": {
				Name:  "status",
				Usage: "Show plugin status",
				Flags: []Flag{
					{Name: "name", Short: "n", Usage: "Plugin name"},
				},
				Run: func(ctx *Context) error {
					data, err := dispatch("plugin.status", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"start": {
				Name:  "start",
				Usage: "Start a plugin",
				Flags: []Flag{
					{Name: "name", Short: "n", Usage: "Plugin name", Required: true},
				},
				Run: func(ctx *Context) error {
					data, err := dispatch("plugin.start", map[string]interface{}{
						"name": ctx.Flag("name"),
					})
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"stop": {
				Name:  "stop",
				Usage: "Stop a plugin",
				Flags: []Flag{
					{Name: "name", Short: "n", Usage: "Plugin name", Required: true},
				},
				Run: func(ctx *Context) error {
					data, err := dispatch("plugin.stop", map[string]interface{}{
						"name": ctx.Flag("name"),
					})
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"reload": {
				Name:  "reload",
				Usage: "Reload a plugin",
				Flags: []Flag{
					{Name: "name", Short: "n", Usage: "Plugin name", Required: true},
				},
				Run: func(ctx *Context) error {
					data, err := dispatch("plugin.reload", map[string]interface{}{
						"name": ctx.Flag("name"),
					})
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Security command
// ──────────────────────────────────────────────

func buildSecurityCommand(dispatch func(string, map[string]interface{}) (interface{}, error)) *Command {
	return &Command{
		Name:      "security",
		Usage:     "Manage security",
		ShortHelp: "View identities, roles, and permissions",
		Subcommands: map[string]*Command{
			"identities": {
				Name:  "identities",
				Usage: "List security identities",
				Run: func(ctx *Context) error {
					data, err := dispatch("security.identities", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"roles": {
				Name:  "roles",
				Usage: "List RBAC roles",
				Run: func(ctx *Context) error {
					data, err := dispatch("security.roles", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Health command
// ──────────────────────────────────────────────

func buildHealthCommand(dispatch func(string, map[string]interface{}) (interface{}, error)) *Command {
	return &Command{
		Name:      "health",
		Usage:     "View runtime health",
		ShortHelp: "Check runtime and component health status",
		Flags: []Flag{
			{Name: "details", Short: "d", Usage: "Show detailed health information"},
		},
		Subcommands: map[string]*Command{
			"status": {
				Name:  "status",
				Usage: "Show aggregate health",
				Run: func(ctx *Context) error {
					data, err := dispatch("health.status", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
			"details": {
				Name:  "details",
				Usage: "Show per-component health details",
				Run: func(ctx *Context) error {
					data, err := dispatch("health.details", nil)
					if err != nil {
						return err
					}
					ctx.Println(FormatOutput(data, ctx.OutputFormat))
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Metrics command
// ──────────────────────────────────────────────

func buildMetricsCommand(dispatch func(string, map[string]interface{}) (interface{}, error)) *Command {
	return &Command{
		Name:      "metrics",
		Usage:     "View runtime metrics",
		ShortHelp: "Access metrics snapshots and collector data",
		Subcommands: map[string]*Command{
			"snapshot": {
				Name:  "snapshot",
				Usage: "Show metrics snapshot",
				Run: func(ctx *Context) error {
					data, err := dispatch("metrics.snapshot", nil)
					if err != nil {
						return err
					}
					// Metrics come as a string, display directly
					if s, ok := data.(string); ok {
						ctx.Println(s)
					} else {
						ctx.Println(FormatOutput(data, ctx.OutputFormat))
					}
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Completion command
// ──────────────────────────────────────────────

func buildCompletionCommand(cli *CLI) *Command {
	return &Command{
		Name:      "completion",
		Usage:     "Generate shell completion scripts",
		ShortHelp: "Output bash or zsh completion script",
		Subcommands: map[string]*Command{
			"bash": {
				Name:  "bash",
				Usage: "Generate bash completion script",
				Run: func(ctx *Context) error {
					PrintBashCompletion(cli, ctx.Stdout)
					return nil
				},
			},
			"zsh": {
				Name:  "zsh",
				Usage: "Generate zsh completion script",
				Run: func(ctx *Context) error {
					PrintZshCompletion(cli, ctx.Stdout)
					return nil
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Dispatcher adapter
// ──────────────────────────────────────────────

// NewDispatchFunc creates a dispatch function that calls the control plane.
// This is a convenience wrapper for creating the dispatch function.
func NewDispatchFunc(bridge func(command string, payload map[string]interface{}) (interface{}, error)) func(string, map[string]interface{}) (interface{}, error) {
	return bridge
}

// Ensure strings import is used
var _ = strings.TrimSpace
