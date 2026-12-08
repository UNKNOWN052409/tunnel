package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/forward"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	result := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	os.Exit(result)
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "Usage: fabric serve [flags] | fabric forward [flags]")
	fmt.Fprintln(w, "Both modes require --ca, --cert, --key, --identity, and --secret-file.")
	fmt.Fprintln(w, "serve connects every accepted channel to its configured --upstream.")
	fmt.Fprintln(w, "forward accepts local TCP streams and authenticates to --server.")
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	if args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		usage(stdout)
		return 0
	}
	mode := args[0]
	if mode != "serve" && mode != "forward" {
		fmt.Fprintln(stderr, "fabric: unknown command")
		usage(stderr)
		return 2
	}
	flags := flag.NewFlagSet("fabric "+mode, flag.ContinueOnError)
	flags.SetOutput(stderr)
	files := forward.TLSFiles{}
	var listen, upstream, server, identity, secretFile string
	limits := forward.Limits{}
	interval := 5 * time.Second
	defaultListen := forward.DefaultClientListen
	if mode == "serve" {
		defaultListen = forward.DefaultServerListen
	}
	flags.StringVar(&listen, "listen", defaultListen, "TCP host:port to listen on")
	if mode == "serve" {
		flags.StringVar(&upstream, "upstream", "", "fixed TCP destination host:port (required)")
		flags.IntVar(&limits.MaxSessions, "max-sessions", 16, "maximum admitted authenticated sessions (1-128)")
	} else {
		flags.StringVar(&server, "server", "", "TLS tunnel server host:port (required)")
		flags.StringVar(&files.ServerName, "server-name", "", "certificate name to verify; default is the --server host")
	}
	flags.StringVar(&files.CA, "ca", "", "trusted CA PEM file (required)")
	flags.StringVar(&files.Certificate, "cert", "", "local certificate PEM file for mutual TLS (required)")
	flags.StringVar(&files.Key, "key", "", "local private key PEM file (required)")
	flags.StringVar(&identity, "identity", "", "local peer identity (required)")
	flags.StringVar(&secretFile, "secret-file", "", "bounded file containing the shared secret (required)")
	flags.IntVar(&limits.MaxStreams, "max-streams", 32, "maximum active streams (1-64)")
	flags.DurationVar(&limits.DialTimeout, "dial-timeout", 10*time.Second, "timeout for connecting, authenticating, and upstream status")
	flags.DurationVar(&limits.StreamTimeout, "stream-timeout", forward.DefaultStreamTimeout, "maximum lifetime of each TCP stream")
	flags.DurationVar(&interval, "stats-interval", 5*time.Second, "interval between actual JSON telemetry snapshots")
	flags.Usage = func() { fmt.Fprintln(stderr, "Usage: fabric "+mode+" [flags]"); flags.PrintDefaults() }
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "fabric: unexpected positional arguments")
		flags.Usage()
		return 2
	}
	if files.CA == "" || files.Certificate == "" || files.Key == "" || identity == "" || secretFile == "" || mode == "serve" && upstream == "" || mode == "forward" && server == "" {
		fmt.Fprintln(stderr, "fabric: required flags are missing")
		flags.Usage()
		return 2
	}
	if limits.MaxStreams < 1 || limits.MaxStreams > 64 || mode == "serve" && (limits.MaxSessions < 1 || limits.MaxSessions > 128) || limits.DialTimeout <= 0 || limits.DialTimeout > time.Minute || limits.StreamTimeout <= 0 || limits.StreamTimeout > 24*time.Hour {
		fmt.Fprintln(stderr, "fabric: invalid stream/session limits or timeouts")
		return 2
	}
	if interval < 100*time.Millisecond || interval > time.Hour {
		fmt.Fprintln(stderr, "fabric: --stats-interval must be between 100ms and 1h")
		return 2
	}
	if err := forward.ValidateEndpoint(listen, true); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	target := server
	if mode == "serve" {
		target = upstream
	}
	if err := forward.ValidateEndpoint(target, false); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	secret, err := forward.ReadSecretFile(secretFile)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	var service forward.Service
	if mode == "serve" {
		config, err := forward.LoadServerTLS(files)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		service, err = forward.NewServer(forward.ServerConfig{Listen: listen, Upstream: upstream, Identity: identity, Secret: secret, TLSConfig: config, Limits: limits})
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	} else {
		config, err := forward.LoadClientTLS(files)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		service, err = forward.NewClient(forward.ClientConfig{Listen: listen, Server: server, Identity: identity, Secret: secret, TLSConfig: config, Limits: limits})
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	return reportService(ctx, service, interval, stdout, stderr)
}

type event struct {
	Event string           `json:"event"`
	Stats forward.Snapshot `json:"stats"`
}

func reportService(parent context.Context, service forward.Service, interval time.Duration, stdout, stderr io.Writer) int {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- service.Serve(ctx) }()
	encoder := json.NewEncoder(stdout)
	emit := func(kind string) error { return encoder.Encode(event{Event: kind, Stats: service.Stats()}) }
	finish := func(err error) int {
		if writeErr := emit("stopped"); writeErr != nil {
			fmt.Fprintln(stderr, "fabric: write telemetry:", writeErr)
			return 1
		}
		if err != nil && !(parent.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))) {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	select {
	case <-service.Ready():
		if err := emit("ready"); err != nil {
			cancel()
			_ = service.Close()
			<-done
			fmt.Fprintln(stderr, "fabric: write telemetry:", err)
			return 1
		}
	case err := <-done:
		return finish(err)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			return finish(err)
		case <-ticker.C:
			if err := emit("snapshot"); err != nil {
				cancel()
				_ = service.Close()
				<-done
				fmt.Fprintln(stderr, "fabric: write telemetry:", err)
				return 1
			}
		}
	}
}
