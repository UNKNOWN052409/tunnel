package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	cryptotls "crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/tcp"
	transporttls "github.com/fabric/fabric-runtime/pkg/runtime/transport/tls"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/udp"
)

func realityTransportRuntime(t *testing.T) *FabricRuntime {
	t.Helper()
	rt, err := NewRuntimeBuilder(t.Name()).WithTransport(true).Build()
	if err != nil {
		t.Fatalf("Build with transport: %v", err)
	}
	if rt.TransportManager() == nil {
		t.Fatal("WithTransport(true) did not create a manager")
	}
	t.Cleanup(func() {
		if err := rt.TransportManager().Shutdown(); err != nil {
			t.Errorf("transport shutdown: %v", err)
		}
	})
	return rt
}

func TestRealityDefaultTransportRegistry(t *testing.T) {
	rt := realityTransportRuntime(t)
	registry := rt.TransportManager().Registry()
	if got := registry.List(); len(got) != 3 {
		t.Fatalf("default transports = %v, want exactly TCP, UDP, TLS", got)
	}
	for _, test := range []struct {
		name      string
		prototype transport.Transport
		caps      transport.TransportCapabilities
	}{
		{"tcp", (*tcp.Transport)(nil), transport.TransportCapabilities{
			Ordered: true, Reliable: true, FlowControl: true, Congestion: true,
		}},
		{"udp", (*udp.Transport)(nil), transport.TransportCapabilities{
			Multiplex: false, Datagram: true,
		}},
		{"tls", (*transporttls.Transport)(nil), transport.TransportCapabilities{
			Encryption: true, Ordered: true, Reliable: true, FlowControl: true, Congestion: true,
		}},
	} {
		implementation, ok := registry.Lookup(test.name)
		if !ok {
			t.Fatalf("default %s transport is missing", test.name)
		}
		if reflect.TypeOf(implementation) != reflect.TypeOf(test.prototype) {
			t.Errorf("%s implementation = %T, want %T", test.name, implementation, test.prototype)
		}
		if got := implementation.Capabilities(); got != test.caps {
			t.Errorf("%s capabilities = %+v, want %+v", test.name, got, test.caps)
		}
	}
	for _, test := range []struct {
		name string
		caps transport.TransportCapabilities
		want string
	}{
		{"reliable stream", transport.TransportCapabilities{Reliable: true, Ordered: true}, "tcp"},
		{"datagram", transport.TransportCapabilities{Datagram: true}, "udp"},
		{"encrypted stream", transport.TransportCapabilities{
			Encryption: true, Reliable: true, Ordered: true, FlowControl: true, Congestion: true,
		}, "tls"},
	} {
		t.Run(test.name, func(t *testing.T) {
			selected, err := registry.SelectByCapability(test.caps)
			if err != nil {
				t.Fatalf("select required capabilities: %v", err)
			}
			if got := selected.Info().Name; got != test.want {
				t.Fatalf("selected %q, want %q", got, test.want)
			}
		})
	}
	if _, err := registry.SelectByCapability(transport.TransportCapabilities{
		Encryption: true, Datagram: true,
	}); !errors.Is(err, transport.ErrNoSuitableTransport) {
		t.Errorf("encrypted datagrams: got %v, want ErrNoSuitableTransport", err)
	}
	selected, err := registry.SelectByPreference(transport.TransportCapabilities{
		Encryption: true,
	}, []string{"udp", "tcp"})
	if err != nil {
		t.Fatalf("encrypted preference selection: %v", err)
	}
	if got := selected.Info().Name; got != "tls" {
		t.Errorf("preference bypassed encryption requirement: selected %q", got)
	}
	managedHealth := rt.TransportManager().Health(context.Background())
	if len(managedHealth) != 3 {
		t.Fatalf("manager health covers %d transports, want 3: %v", len(managedHealth), managedHealth)
	}
	for _, name := range []string{"tcp", "udp", "tls"} {
		if _, ok := managedHealth[name]; !ok {
			t.Errorf("registered %s transport is absent from manager health", name)
		}
	}
	if _, ok := rt.Health().StatusDetails()["transport_manager"]; !ok {
		t.Error("transport manager health check was not wired during Build")
	}
}

func TestRealityTransportRemainsOptional(t *testing.T) {
	rt, err := NewRuntimeBuilder(t.Name()).WithTransport(true).WithTransport(false).Build()
	if err != nil {
		t.Fatal(err)
	}
	if rt.TransportManager() != nil {
		t.Error("WithTransport(false) created a transport manager")
	}
	if _, ok := rt.Health().StatusDetails()["transport_manager"]; ok {
		t.Error("disabled transport registered a health check")
	}
}

func realityEchoTransport(ctx context.Context, listener transport.Listener, payload []byte) error {
	conn, err := listener.Accept(ctx)
	if err != nil {
		return fmt.Errorf("accept: %w", err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	buffer := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, buffer); err != nil {
		return fmt.Errorf("server read: %w", err)
	}
	if !bytes.Equal(buffer, payload) {
		return fmt.Errorf("server received %q, want %q", buffer, payload)
	}
	n, err := conn.Write(buffer)
	if err != nil {
		return fmt.Errorf("server write: %w", err)
	}
	if n != len(buffer) {
		return io.ErrShortWrite
	}
	return conn.Flush()
}

func TestRealityRegisteredTCPAndUDPRoundTrip(t *testing.T) {
	rt := realityTransportRuntime(t)
	for _, name := range []string{"tcp", "udp"} {
		t.Run(name, func(t *testing.T) {
			implementation, ok := rt.TransportManager().Registry().Lookup(name)
			if !ok {
				t.Fatalf("missing %s transport", name)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			listener, err := implementation.Listen(ctx, "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			defer listener.Close()
			payload := []byte("FABRIC runtime transport round trip")
			results := make(chan error, 2)
			go func() { results <- realityEchoTransport(ctx, listener, payload) }()
			client, err := implementation.Dial(ctx, listener.Addr().String())
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer client.Close()
			deadline, _ := ctx.Deadline()
			if err := client.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if err := client.SetWriteDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if n, err := client.Write(payload); err != nil || n != len(payload) {
				t.Fatalf("client write = %d, %v; want %d, nil", n, err, len(payload))
			}
			if err := client.Flush(); err != nil {
				t.Fatal(err)
			}
			go func() {
				buffer := make([]byte, len(payload))
				_, err := io.ReadFull(client, buffer)
				if err == nil && !bytes.Equal(buffer, payload) {
					err = fmt.Errorf("client received %q, want %q", buffer, payload)
				}
				results <- err
			}()
			for range 2 {
				select {
				case err := <-results:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatalf("round trip did not complete: %v", ctx.Err())
				}
			}
		})
	}
}

func TestRealityRegisteredTLSRequiresIdentityConfiguration(t *testing.T) {
	rt := realityTransportRuntime(t)
	implementation, ok := rt.TransportManager().Registry().Lookup("tls")
	if !ok {
		t.Fatal("missing TLS transport")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if listener, err := implementation.Listen(ctx, "127.0.0.1:0"); err == nil {
		if listener != nil {
			listener.Close()
		}
		t.Fatal("default TLS transport accepted a listener without a server certificate")
	} else if listener != nil {
		listener.Close()
		t.Fatal("failed TLS listen returned a live listener")
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, public, private)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
		MinVersion: cryptotls.VersionTLS12,
		Certificates: []cryptotls.Certificate{{
			Certificate: [][]byte{der}, PrivateKey: private,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	handshake := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			handshake <- err
			return
		}
		defer conn.Close()
		handshake <- conn.(*cryptotls.Conn).HandshakeContext(ctx)
	}()
	conn, err := implementation.Dial(ctx, listener.Addr().String())
	if conn != nil {
		conn.Close()
	}
	if err == nil {
		t.Fatal("registered default TLS client trusted an unknown self-signed identity")
	}
	var unknownAuthority x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuthority) {
		t.Fatalf("TLS dial failed without verifying the peer identity: %v", err)
	}
	select {
	case err := <-handshake:
		if err == nil {
			t.Error("server handshake succeeded after client rejected its identity")
		}
	case <-ctx.Done():
		t.Fatalf("rejected TLS handshake did not terminate: %v", ctx.Err())
	}
}

type realityHealthTransport struct {
	*tcp.Transport
	name   string
	report transport.TransportHealth
}

func (t *realityHealthTransport) Info() transport.TransportInfo {
	info := t.Transport.Info()
	info.Name = t.name
	return info
}

func (t *realityHealthTransport) Health(context.Context) transport.TransportHealth {
	return t.report
}

func TestRealityTransportHealthReportsEvidence(t *testing.T) {
	for _, test := range []struct {
		name    string
		reports []transport.TransportHealth
		want    core.HealthStatus
	}{
		{"empty", nil, core.HealthDegraded},
		{"ready", []transport.TransportHealth{{Alive: true}}, core.HealthOK},
		{"passive caveat", []transport.TransportHealth{{Alive: true, Error: "endpoint not probed"}}, core.HealthDegraded},
		{"failed", []transport.TransportHealth{{Error: "unavailable"}}, core.HealthCritical},
		{"mixed", []transport.TransportHealth{{Alive: true}, {Error: "unavailable"}}, core.HealthCritical},
	} {
		t.Run(test.name, func(t *testing.T) {
			manager := transport.NewManager(transport.NewRegistry())
			for i, report := range test.reports {
				if err := manager.Register(&realityHealthTransport{
					Transport: tcp.New(), name: fmt.Sprintf("transport-%d", i), report: report,
				}, 0); err != nil {
					t.Fatal(err)
				}
			}
			rt := &FabricRuntime{transport: manager, health: observability.NewHealthRegistry(time.Second)}
			rt.wireMissingHealthChecks()
			if _, ok := rt.Health().StatusDetails()["transport_manager"]; !ok {
				t.Fatal("transport health check is missing")
			}
			if got := rt.transportHealth(context.Background()); got != test.want {
				t.Errorf("transport health = %v, want %v", got, test.want)
			}
		})
	}
}

var realitySchedCounterNames = [...]string{
	observability.MetricTasksSubmitted,
	"fabric_tasks_started_total",
	observability.MetricTasksCompleted,
	observability.MetricTasksFailed,
	observability.MetricTasksCancelled,
	observability.MetricTasksTimedOut,
}

func realitySchedSnapshot(values [6]int64, inflight int64) map[string]int64 {
	return map[string]int64{
		"tasks_submitted": values[0], "tasks_started": values[1],
		"tasks_completed": values[2], "tasks_failed": values[3],
		"tasks_cancelled": values[4], "tasks_timedout": values[5],
		"inflight": inflight,
	}
}

func TestRealitySchedMetricsCumulativeCountersAndGauge(t *testing.T) {
	registry := observability.NewMetricsRegistry()
	collector := observability.NewMetricsCollector(registry)
	var counters [6]*observability.CounterMetric
	for i, name := range realitySchedCounterNames {
		counters[i] = registry.NewCounter(observability.MetricDescriptor{Name: name, MetricType: observability.TypeCounter})
		counters[i].Add(int64(100 + i))
	}
	inflight := registry.NewGauge(observability.MetricDescriptor{Name: "fabric_tasks_inflight", MetricType: observability.TypeGauge})
	inflight.Set(37)
	var state schedMetricsPollState
	for _, step := range []struct {
		name     string
		snapshot map[string]int64
		want     [6]int64
		inflight int64
	}{
		{"no initial sample", nil, [6]int64{}, 37},
		{"initial totals", realitySchedSnapshot([6]int64{12, 10, 7, 2, 1, 3}, 2), [6]int64{12, 10, 7, 2, 1, 3}, 2},
		{"repeat and gauge rise", realitySchedSnapshot([6]int64{12, 10, 7, 2, 1, 3}, 4), [6]int64{12, 10, 7, 2, 1, 3}, 4},
		{"counter growth", realitySchedSnapshot([6]int64{15, 13, 9, 3, 2, 4}, 1), [6]int64{15, 13, 9, 3, 2, 4}, 1},
		{"independent resets", map[string]int64{"tasks_completed": 2, "tasks_failed": 0, "inflight": 0}, [6]int64{15, 13, 11, 3, 2, 4}, 0},
		{"missing counters", map[string]int64{"inflight": 5}, [6]int64{15, 13, 11, 3, 2, 4}, 5},
		{"growth after partial reset", map[string]int64{"tasks_completed": 3, "tasks_failed": 1}, [6]int64{15, 13, 12, 4, 2, 4}, 5},
		{"all counters reset to zero", realitySchedSnapshot([6]int64{}, 0), [6]int64{15, 13, 12, 4, 2, 4}, 0},
		{"growth after zero", realitySchedSnapshot([6]int64{2, 1, 1, 1, 0, 1}, 1), [6]int64{17, 14, 13, 5, 2, 5}, 1},
		{"repeat after reset", realitySchedSnapshot([6]int64{2, 1, 1, 1, 0, 1}, 0), [6]int64{17, 14, 13, 5, 2, 5}, 0},
		{"invalid counters", map[string]int64{"tasks_submitted": -9, "tasks_completed": -9}, [6]int64{17, 14, 13, 5, 2, 5}, 0},
		{"growth after invalid sample", map[string]int64{"tasks_submitted": 3, "tasks_completed": 2, "inflight": 2}, [6]int64{18, 14, 14, 5, 2, 5}, 2},
		{"missing snapshot", nil, [6]int64{18, 14, 14, 5, 2, 5}, 2},
	} {
		t.Run(step.name, func(t *testing.T) {
			state.publish(collector, step.snapshot)
			for i, counter := range counters {
				if got, want := counter.Value(), int64(100+i)+step.want[i]; got != want {
					t.Errorf("%s = %d, want %d", realitySchedCounterNames[i], got, want)
				}
			}
			if got := inflight.Value(); got != step.inflight {
				t.Errorf("inflight = %d, want %d", got, step.inflight)
			}
		})
	}
}

func TestRealitySchedMetricsRetainsValuesAndIntegerPrecision(t *testing.T) {
	registry := observability.NewMetricsRegistry()
	collector := observability.NewMetricsCollector(registry)
	counter := registry.NewCounter(observability.MetricDescriptor{Name: observability.MetricTasksSubmitted, MetricType: observability.TypeCounter})
	var state schedMetricsPollState
	const initial int64 = 1 << 54
	snapshot := map[string]int64{"tasks_submitted": initial}
	state.publish(nil, snapshot)
	state.publish(collector, snapshot)
	if got := counter.Value(); got != initial {
		t.Fatalf("initial large count = %d, want %d", got, initial)
	}
	snapshot["tasks_submitted"] = initial + 1
	state.publish(collector, snapshot)
	state.publish(collector, snapshot)
	if got := counter.Value(); got != initial+1 {
		t.Fatalf("reused snapshot count = %d, want %d", got, initial+1)
	}
	snapshot["tasks_submitted"] = initial + 4
	state.publish(nil, snapshot)
	state.publish(collector, snapshot)
	if got := counter.Value(); got != initial+4 {
		t.Fatalf("missing collector consumed the baseline: got %d, want %d", got, initial+4)
	}
	snapshot["tasks_submitted"] = 2
	state.publish(collector, snapshot)
	state.publish(collector, snapshot)
	if got := counter.Value(); got != initial+6 {
		t.Fatalf("reset count = %d, want %d", got, initial+6)
	}
}

func TestRealitySchedMetricsReadsRealSchedulerSnapshot(t *testing.T) {
	cfg := scheduler.DefaultConfig()
	cfg.WorkerCount = 1
	cfg.MaxInflight = 8
	sched := scheduler.New(cfg, func() core.RuntimePhase { return core.PhaseCreated })
	t.Cleanup(func() {
		if err := sched.Stop(context.Background()); err != nil {
			t.Errorf("scheduler stop: %v", err)
		}
	})
	registry := observability.NewMetricsRegistry()
	collector := observability.NewMetricsCollector(registry)
	var state schedMetricsPollState
	state.publish(collector, sched.Metrics())
	for range 3 {
		if _, err := sched.Submit(context.Background(), core.PriorityNormal, func(context.Context) error { return nil }); err != nil {
			t.Fatalf("submit: %v", err)
		}
	}
	state.publish(collector, sched.Metrics())
	state.publish(collector, sched.Metrics())
	for i, name := range realitySchedCounterNames {
		counter := registry.NewCounter(observability.MetricDescriptor{Name: name, MetricType: observability.TypeCounter})
		var want int64
		if i == 0 {
			want = 3
		}
		if got := counter.Value(); got != want {
			t.Errorf("real scheduler %s = %d, want %d", name, got, want)
		}
	}
	inflight := registry.NewGauge(observability.MetricDescriptor{Name: "fabric_tasks_inflight", MetricType: observability.TypeGauge})
	if got := inflight.Value(); got != 0 {
		t.Errorf("unstarted scheduler inflight = %d, want 0", got)
	}
}
