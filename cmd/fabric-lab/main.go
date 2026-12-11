// fabric-lab runs isolated executable architecture hypotheses. It is not a production tunnel.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/fabric/fabric-runtime/internal/realitylab"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := execute(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		json.NewEncoder(os.Stdout).Encode(map[string]any{"event": "fatal", "mode": "prototype", "error": err.Error()})
		os.Exit(1)
	}
}
func execute(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: fabric-lab serve|run --help")
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:])
	case "run":
		return run(ctx, args[1:])
	default:
		return errors.New("command must be serve or run")
	}
}

func serve(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("fabric-lab serve", flag.ContinueOnError)
	dataset := f.String("dataset", "", "fixed read-only regular dataset file")
	listen := f.String("listen", "127.0.0.1:8443", "operator-selected TCP listen address")
	cert := f.String("cert", "", "server certificate PEM")
	key := f.String("key", "", "server private key PEM")
	secret := f.String("secret-file", "", "32 to 4096 byte header secret file; required unless client-ca is provided")
	clientCA := f.String("client-ca", "", "trusted client CA PEM; enables required mTLS")
	maxObject := f.Int64("max-object-bytes", realitylab.DefaultMaxObject, "object limit; hard maximum 1 GiB")
	chunk := f.Int64("chunk-bytes", realitylab.DefaultChunkSize, "manifest chunk size, 4096 to 4194304 bytes")
	concurrency := f.Int("max-concurrent", 8, "maximum active authenticated handlers")
	delay := f.Duration("fault-delay-before-body", 0, "controlled data response delay")
	perWrite := f.Duration("fault-delay-per-write", 0, "controlled delay before every at most 64 KiB write")
	dropBytes := f.Int64("fault-drop-after-bytes", 0, "controlled close after this many bytes in selected data responses")
	dropFirst := f.Int64("fault-drop-first", 0, "number of initial data responses to drop; requires drop-after-bytes")
	corrupt := f.Int("fault-corrupt-chunk", -1, "controlled chunk corruption index; -1 disables")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected positional serve argument")
	}
	if *dataset == "" || *cert == "" || *key == "" {
		return errors.New("dataset, cert and key are required")
	}
	data, err := realitylab.OpenDataset(ctx, *dataset, *chunk, *maxObject)
	if err != nil {
		return err
	}
	defer data.Close()
	tlsConfig, err := realitylab.ServerTLSConfig(*cert, *key, *clientCA)
	if err != nil {
		return err
	}
	faults := realitylab.Faults{DelayBeforeBody: *delay, DelayPerWrite: *perWrite, DropAfterBytes: *dropBytes, DropFirstRequests: *dropFirst}
	if *corrupt >= 0 {
		v := *corrupt
		faults.CorruptChunk = &v
	} else if *corrupt != -1 {
		return errors.New("invalid corruption index")
	}
	handler, err := realitylab.NewServer(data, realitylab.ServerConfig{SecretFile: *secret, RequireMTLS: *clientCA != "", MaxConcurrent: *concurrency, Faults: faults})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := realitylab.ServerHTTP(handler, tlsConfig)
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Shutdown(shutdown); err != nil {
				server.Close()
			}
		case <-done:
		}
	}()
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"event": "listening", "mode": "prototype", "listen": listener.Addr().String(), "manifest": data.Manifest(), "tls_minimum": "1.3", "mtls": *clientCA != "", "header_auth": *secret != "", "controlled_faults": faults, "pid": os.Getpid(), "observed_at": time.Now().UTC()}); err != nil {
		return err
	}
	err = server.ServeTLS(listener, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func run(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("fabric-lab run", flag.ContinueOnError)
	endpoints := f.String("endpoints", "", "comma-separated operator-authorized HTTPS origins; no path, redirect or proxy")
	var serverNames []string
	f.Func("server-names", "explicit loopback/SSH-forward TLS identities: comma-separated canonical Tailscale IPs, exactly one per endpoint in the same order; CA/hostname verification stays enabled", func(value string) error {
		if serverNames != nil {
			return errors.New("server-names may be supplied only once")
		}
		serverNames = strings.Split(value, ",")
		return nil
	})
	ca := f.String("ca", "", "trusted server CA PEM; hostname verification is mandatory")
	secret := f.String("secret-file", "", "header secret file, or supply an mTLS cert and key")
	cert := f.String("cert", "", "optional mTLS client certificate PEM")
	key := f.String("key", "", "optional mTLS client private key PEM")
	hypothesis := f.String("hypothesis", "all", "H1, H2, H3 or all")
	workload := f.String("workload", "full", "full or query")
	expected := f.String("expected-sha256", "", "independently supplied expected object SHA256, or use reference-file")
	expectedQuery := f.String("expected-query-digest", "", "independently established exact canonical query digest")
	reference := f.String("reference-file", "", "optional local reference file; establishes object and exact query digests before timed runs")
	minByte := f.Int("min-byte", 0, "inclusive typed query byte filter minimum")
	maxByte := f.Int("max-byte", 255, "inclusive typed query byte filter maximum")
	reps := f.Int("reps", 5, "replicates; use reps=1 and one hypothesis for independent-process orchestration")
	seed := f.Int64("seed", 1, "recorded reproducible random execution order seed")
	timeout := f.Duration("request-timeout", 15*time.Second, "data dial, TLS handshake and response-header timeout; also discovery unless setup-timeout is set")
	setupTimeout := f.Duration("setup-timeout", 0, "manifest discovery TLS and metadata timeout; zero inherits request-timeout")
	chunkTimeout := f.Duration("chunk-timeout", 15*time.Second, "H2 total timeout per chunk attempt, including connection setup and response body; not an idle-progress timeout; zero uses the 15s default; shorter body/caller deadlines win")
	runTimeout := f.Duration("run-timeout", 3*time.Minute, "deadline per timed hypothesis")
	concurrency := f.Int("concurrency", 4, "H2 maximum simultaneous chunk requests")
	attempts := f.Int("attempts", 3, "H2 maximum attempts per idempotent chunk")
	maxObject := f.Int64("max-object-bytes", realitylab.DefaultMaxObject, "maximum accepted object size")
	memory := f.Int64("chunk-memory-bytes", 64<<20, "explicit budget for chunk buffers; runtime/HTTP memory is additional")
	cacheRoot := f.String("cache-dir", "", "H2 private cache root; required for H2/all; unique run subdirectories unless resume is set")
	resume := f.Bool("resume", false, "resume exactly cache-dir; requires H2 and reps=1")
	checkpoint := f.Int("checkpoint-after-chunks", 0, "stop after this many new verified H2 chunks; requires H2 and reps=1")
	outputDir := f.String("output-dir", "", "optional existing directory for full-object results; existing files are never replaced")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected positional run argument")
	}
	if *reps < 1 || *reps > 100 || *runTimeout <= 0 || *runTimeout > time.Hour {
		return errors.New("replicate count or run timeout is outside bounds")
	}
	if *minByte < 0 || *minByte > 255 || *maxByte < 0 || *maxByte > 255 || *minByte > *maxByte {
		return errors.New("invalid inclusive byte filter")
	}
	if *workload != "full" && *workload != "query" {
		return errors.New("workload must be full or query")
	}
	hypotheses := []string{"H1", "H2", "H3"}
	if *hypothesis != "all" {
		if *hypothesis != "H1" && *hypothesis != "H2" && *hypothesis != "H3" {
			return errors.New("invalid hypothesis")
		}
		hypotheses = []string{*hypothesis}
	}
	hasH2 := *hypothesis == "H2" || *hypothesis == "all"
	if hasH2 && *cacheRoot == "" {
		return errors.New("H2 requires cache-dir")
	}
	if (*resume || *checkpoint != 0) && (*hypothesis != "H2" || *reps != 1) {
		return errors.New("resume/checkpoint require one H2 replicate")
	}
	if *checkpoint < 0 {
		return errors.New("checkpoint count must not be negative")
	}
	if *outputDir != "" {
		info, err := os.Stat(*outputDir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("output-dir is not a directory")
		}
	}
	plan := realitylab.Plan{Version: realitylab.ProtocolVersion, Operation: "byte-stats", MinByte: uint8(*minByte), MaxByte: uint8(*maxByte)}
	enc := json.NewEncoder(os.Stdout)
	if *reference != "" {
		start := time.Now()
		data, err := realitylab.OpenDataset(ctx, *reference, realitylab.DefaultChunkSize, *maxObject)
		if err != nil {
			return err
		}
		manifest := data.Manifest()
		data.Close()
		if *expected != "" && *expected != manifest.ObjectSHA256 {
			return errors.New("local reference differs from expected SHA256")
		}
		*expected = manifest.ObjectSHA256
		plan.ObjectSHA256 = *expected
		var query *realitylab.QueryResult
		if *workload == "query" {
			file, err := os.Open(*reference)
			if err != nil {
				return err
			}
			q, err := realitylab.Evaluate(ctx, file, manifest, plan)
			file.Close()
			if err != nil {
				return err
			}
			if *expectedQuery != "" && *expectedQuery != q.Digest {
				return errors.New("local exact query differs from expected query digest")
			}
			*expectedQuery = q.Digest
			query = &q
		}
		if err := enc.Encode(map[string]any{"event": "independent_local_reference", "object_sha256": *expected, "query": query, "elapsed_ns": time.Since(start).Nanoseconds(), "included_in_hypothesis_timing": false}); err != nil {
			return err
		}
	}
	if *expected == "" {
		return errors.New("expected-sha256 or reference-file is required")
	}
	if *workload == "query" && *expectedQuery == "" {
		return errors.New("query comparison requires reference-file or an independently established expected-query-digest")
	}
	origins := []string{}
	for _, e := range strings.Split(*endpoints, ",") {
		if serverNames != nil && (e == "" || e != strings.TrimSpace(e)) {
			return errors.New("explicit server-names mapping requires non-empty endpoint entries without surrounding whitespace")
		}
		e = strings.TrimSpace(e)
		if e != "" {
			origins = append(origins, e)
		}
	}
	if hasH2 && len(origins) < 2 {
		return errors.New("the H2 architecture comparison requires at least two distinct configured HTTPS origins")
	}
	client, err := realitylab.NewClient(realitylab.ClientConfig{Endpoints: origins, ServerNames: serverNames, CAFile: *ca, SecretFile: *secret, CertFile: *cert, KeyFile: *key, RequestTimeout: *timeout, SetupTimeout: *setupTimeout, ChunkTimeout: *chunkTimeout, MaxObject: *maxObject, Concurrency: *concurrency, Attempts: *attempts, MaxMemoryBytes: *memory})
	if err != nil {
		return err
	}
	defer client.Close()
	plan.ObjectSHA256 = *expected
	random := rand.New(rand.NewSource(*seed))
	failed := false
	ordinal := 0
	for replicate := 0; replicate < *reps; replicate++ {
		order := append([]string{}, hypotheses...)
		random.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		for _, h := range order {
			if err := ctx.Err(); err != nil {
				return err
			}
			cfg := realitylab.RunConfig{Hypothesis: h, Workload: *workload, ExpectedSHA256: *expected, ExpectedQueryDigest: *expectedQuery, Plan: plan, Resume: *resume, CheckpointAfterChunks: *checkpoint}
			if h == "H2" {
				if *resume || *checkpoint > 0 {
					cfg.CacheDir = *cacheRoot
				} else {
					if err := os.MkdirAll(*cacheRoot, 0700); err != nil {
						return err
					}
					dir, err := os.MkdirTemp(*cacheRoot, fmt.Sprintf("r%03d-H2-", replicate+1))
					if err != nil {
						return err
					}
					cfg.CacheDir = dir
				}
			}
			if *outputDir != "" && *workload == "full" {
				cfg.OutputPath = filepath.Join(*outputDir, fmt.Sprintf("r%03d-%s.bin", replicate+1, h))
			}
			runCtx, cancel := context.WithTimeout(ctx, *runTimeout)
			result, runErr := client.Run(runCtx, cfg)
			cancel()
			ordinal++
			if err := enc.Encode(map[string]any{"event": "run", "mode": "prototype", "replicate": replicate + 1, "ordinal": ordinal, "randomized_order": order, "seed": *seed, "pid": os.Getpid(), "runtime": runtime.Version(), "os": runtime.GOOS, "architecture": runtime.GOARCH, "process_isolation": "one process per CLI invocation; use one hypothesis and reps=1 for independent processes", "cache_dir": cfg.CacheDir, "result": result}); err != nil {
				return err
			}
			if runErr != nil || !result.Correct {
				failed = true
			}
		}
	}
	if failed {
		return errors.New("one or more hypotheses failed correctness, deadline or checkpoint completion; inspect raw run results")
	}
	return nil
}
