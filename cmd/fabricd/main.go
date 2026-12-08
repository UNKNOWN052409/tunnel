// fabricd is the Fabric Cognitive Transport Runtime daemon.
// It initializes the runtime, starts subsystems, loads plugins,
// and handles graceful shutdown.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/control"
	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

func main() {
	// Parse flags
	configPath := ""
	debug := false
	optimizeEnabled := false
	apiEnabled := false
	routerEnabled := false
	resilienceEnabled := false
	transportEnabled := false
	tunnelEnabled := false

	for i := 1; i < len(os.Args); i++ {
		switch os.Args[i] {
		case "-c", "--config":
			if i+1 < len(os.Args) {
				configPath = os.Args[i+1]
				i++
			}
		case "-d", "--debug":
			debug = true
		case "-o", "--optimize":
			optimizeEnabled = true
		case "-a", "--api":
			apiEnabled = true
		case "-r", "--router":
			routerEnabled = true
		case "-s", "--resilience":
			resilienceEnabled = true
		case "-t", "--transport":
			transportEnabled = true
		case "-u", "--tunnel":
			tunnelEnabled = true
		case "-h", "--help":
			fmt.Println("Usage: fabricd [options]")
			fmt.Println("Options:")
			fmt.Println("  -c, --config <path>   Config file path")
			fmt.Println("  -d, --debug           Enable debug logging")
			fmt.Println("  -o, --optimize        Enable performance optimization engine")
			fmt.Println("  -a, --api             Enable REST API server")
			fmt.Println("  -r, --router          Enable routing engine")
			fmt.Println("  -s, --resilience      Enable resilience engine")
			fmt.Println("  -t, --transport       Enable transport layer")
			fmt.Println("  -u, --tunnel          Enable tunnel manager (requires -t)")
			fmt.Println("  -h, --help            Show this help")
			os.Exit(0)
		}
	}

	// Build runtime
	builder := api.NewRuntimeBuilder("fabricd").
		WithConfig(configPath).
		WithDebug(debug)

	if optimizeEnabled {
		builder = builder.WithOptimizer(optimize.DefaultConfig())
	}
	if routerEnabled {
		builder = builder.WithRouter(true)
	}
	if resilienceEnabled {
		builder = builder.WithResilience(true)
	}
	if transportEnabled {
		builder = builder.WithTransport(true)
	}
	if tunnelEnabled {
		builder = builder.WithTunnel(true)
	}

	runtime, err := builder.Build()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to build runtime: %v\n", err)
		os.Exit(1)
	}

	// Bound startup only. Runtime owns worker lifetime until Shutdown.
	if err := initializeRuntime(context.Background(), runtime); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize runtime: %v\n", err)
		os.Exit(1)
	}

	runtime.Logger().Info("fabricd started")

	// Optionally start the Control Plane REST API
	if apiEnabled {
		identities := security.NewIdentityProvider()
		tokens := security.NewTokenManager()
		apiKeys := security.NewAPIKeyManager()
		rbac := security.NewRBACEngine()
		abac := security.NewABACEngine()
		accessCtrl := security.NewAccessController(rbac, abac)
		auditLog := security.NewAuditLog(500)

		ztCfg := security.DefaultZTEngineConfig()
		ztCfg.CacheMaxEntries = 1000
		ztCfg.CacheTTL = 5 * time.Minute
		ztEngine := security.NewZTEngine(ztCfg, identities, tokens, apiKeys, accessCtrl, auditLog)
		ztEngine.SetMetricsCollector(runtime.MetricsCollector())

		cpCfg := control.DefaultConfig()
		cp := control.NewControlPlane(runtime, cpCfg, ztEngine, auditLog)
		if err := cp.Start(); err != nil {
			runtime.Logger().Error("Failed to start control plane", err)
			os.Exit(1)
		}

		apiServer := control.NewAPIServer(cp, cpCfg, ztEngine, auditLog)
		if err := apiServer.Start(); err != nil {
			runtime.Logger().Error("Failed to start API server", err)
			os.Exit(1)
		}
		runtime.Logger().Info("REST API server started", "addr", apiServer.Addr())
		defer func() {
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutdownCancel()
			_ = apiServer.Stop(shutdownCtx)
		}()
	}

	// Wait for signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh

	runtime.Logger().Info("received signal, shutting down", "signal", sig.String())

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := runtime.Shutdown(shutdownCtx); err != nil {
		runtime.Logger().Error("shutdown error", err)
		os.Exit(1)
	}

	runtime.Logger().Info("fabricd stopped")
}

func initializeRuntime(ctx context.Context, runtime *api.FabricRuntime) error {
	initCtx, initCancel := context.WithTimeout(ctx, 10*time.Second)
	defer initCancel()
	return runtime.Init(initCtx)
}
