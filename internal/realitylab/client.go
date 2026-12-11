package realitylab

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type ClientConfig struct {
	Endpoints []string
	// A non-nil list explicitly maps loopback sockets to Tailscale IP SANs, in endpoint order.
	ServerNames []string
	CAFile      string
	SecretFile  string
	CertFile    string
	KeyFile     string
	// RequestTimeout bounds each dial, TLS handshake and response-header wait; default 15s.
	RequestTimeout time.Duration
	// SetupTimeout bounds manifest discovery, including TLS and metadata bodies.
	// Zero inherits RequestTimeout and preserves the legacy client and body budget.
	SetupTimeout time.Duration
	// BodyTimeout bounds the complete HTTP exchange, including its response body; default 3m.
	// An earlier caller context deadline or cancellation always wins.
	BodyTimeout time.Duration
	// ChunkTimeout bounds each complete chunk exchange, including its body; default 15s.
	// A shorter BodyTimeout or caller deadline still wins. Full objects are unaffected.
	ChunkTimeout   time.Duration
	MaxObject      int64
	Concurrency    int
	Attempts       int
	MaxMemoryBytes int64
}

type endpoint struct {
	base        string
	serverName  string
	client      *http.Client
	chunkClient *http.Client
	transport   *http.Transport
	setupClient *http.Client
}

type Client struct {
	runMu       sync.Mutex
	endpoints   []endpoint
	secret      []byte
	timeout     time.Duration
	maxObject   int64
	concurrency int
	attempts    int
	maxMemory   int64
}

func NewClient(cfg ClientConfig) (*Client, error) {
	if len(cfg.Endpoints) < 1 || len(cfg.Endpoints) > MaxEndpoints {
		return nil, errors.New("one to 32 HTTPS endpoints are required")
	}
	if cfg.ServerNames != nil {
		if len(cfg.ServerNames) != len(cfg.Endpoints) {
			return nil, errors.New("server-names requires exactly one Tailscale IP for every endpoint, in endpoint order")
		}
		for _, name := range cfg.ServerNames {
			if !validTLSServerName(name) {
				return nil, errors.New("server-names entries must be canonical Tailscale IP literals without whitespace, zones or mapped IPv4")
			}
		}
	}
	if cfg.CAFile == "" {
		return nil, errors.New("explicit trusted CA file is required")
	}
	ca, err := readCA(cfg.CAFile)
	if err != nil {
		return nil, err
	}
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return nil, errors.New("client certificate and key must be supplied together")
	}
	if cfg.SecretFile == "" && cfg.CertFile == "" {
		return nil, errors.New("secret file or mTLS client identity is required")
	}
	secret := []byte(nil)
	if cfg.SecretFile != "" {
		secret, err = LoadSecretFile(cfg.SecretFile)
		if err != nil {
			return nil, err
		}
	}
	certificates := []tls.Certificate(nil)
	if cfg.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, err
		}
		certificates = append(certificates, cert)
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 15 * time.Second
	}
	if cfg.RequestTimeout < time.Millisecond || cfg.RequestTimeout > 10*time.Minute {
		return nil, errors.New("request timeout is outside bounds")
	}
	setupTimeout := cfg.SetupTimeout
	if setupTimeout == 0 {
		setupTimeout = cfg.RequestTimeout
	}
	if setupTimeout < time.Millisecond || setupTimeout > 10*time.Minute {
		return nil, errors.New("setup timeout is outside bounds")
	}
	if cfg.BodyTimeout == 0 {
		cfg.BodyTimeout = 3 * time.Minute
	}
	if cfg.BodyTimeout < time.Millisecond || cfg.BodyTimeout > 10*time.Minute {
		return nil, errors.New("body timeout is outside bounds")
	}
	if cfg.ChunkTimeout == 0 {
		cfg.ChunkTimeout = 15 * time.Second
	}
	if cfg.ChunkTimeout < time.Millisecond || cfg.ChunkTimeout > 10*time.Minute {
		return nil, errors.New("chunk timeout is outside bounds")
	}
	if cfg.MaxObject == 0 {
		cfg.MaxObject = DefaultMaxObject
	}
	if cfg.MaxObject < 1 || cfg.MaxObject > HardMaxObject {
		return nil, errors.New("object limit is outside bounds")
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 4
	}
	if cfg.Concurrency < 1 || cfg.Concurrency > MaxConcurrency {
		return nil, errors.New("concurrency is outside bounds")
	}
	if cfg.Attempts == 0 {
		cfg.Attempts = 3
	}
	if cfg.Attempts < 1 || cfg.Attempts > MaxAttempts {
		return nil, errors.New("attempts must be one to eight")
	}
	if cfg.MaxMemoryBytes == 0 {
		cfg.MaxMemoryBytes = 64 << 20
	}
	if cfg.MaxMemoryBytes < 1<<20 || cfg.MaxMemoryBytes > 512<<20 {
		return nil, errors.New("chunk-memory budget is outside bounds")
	}
	c := &Client{secret: secret, timeout: cfg.RequestTimeout, maxObject: cfg.MaxObject, concurrency: cfg.Concurrency, attempts: cfg.Attempts, maxMemory: cfg.MaxMemoryBytes}
	seen := map[string]bool{}
	for i, raw := range cfg.Endpoints {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") {
			return nil, errors.New("endpoint must be an HTTPS origin without credentials, path, query or fragment")
		}
		if u.Port() != "" {
			port, err := strconv.Atoi(u.Port())
			if err != nil || port < 1 || port > 65535 {
				return nil, errors.New("invalid endpoint port")
			}
		}
		serverName := ""
		if cfg.ServerNames != nil {
			if u.Hostname() != "127.0.0.1" || (u.Host != "127.0.0.1" && u.Host != net.JoinHostPort("127.0.0.1", u.Port())) {
				return nil, errors.New("explicit server-names mapping permits only exact 127.0.0.1 socket endpoints; SSH forwarding is supplied by the operator")
			}
			serverName = cfg.ServerNames[i]
		}
		base := "https://" + strings.ToLower(u.Host)
		if seen[base] {
			return nil, errors.New("duplicate endpoint does not establish a separate path")
		}
		seen[base] = true
		tr := &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: cfg.RequestTimeout, KeepAlive: 30 * time.Second}).DialContext, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: ca, ServerName: serverName, Certificates: certificates, NextProtos: []string{"http/1.1"}}, TLSHandshakeTimeout: cfg.RequestTimeout, ResponseHeaderTimeout: cfg.RequestTimeout, DisableCompression: true, ForceAttemptHTTP2: false, MaxConnsPerHost: cfg.Concurrency, MaxIdleConnsPerHost: cfg.Concurrency, MaxIdleConns: len(cfg.Endpoints) * cfg.Concurrency, IdleConnTimeout: 30 * time.Second, MaxResponseHeaderBytes: 32 << 10, TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}}
		hc := &http.Client{Transport: tr, Timeout: cfg.BodyTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("prototype does not follow redirects") }}
		chunkTimeout := cfg.ChunkTimeout
		if cfg.BodyTimeout < chunkTimeout {
			chunkTimeout = cfg.BodyTimeout
		}
		// Share the authenticated transport, but bound a stalled chunk before
		// it can consume the full-object budget and prevent alternate-origin retries.
		chunkClient := &http.Client{Transport: tr, Timeout: chunkTimeout, CheckRedirect: hc.CheckRedirect}
		setupClient := hc
		if cfg.SetupTimeout != 0 {
			setupTransport := tr.Clone()
			setupTransport.DialContext = (&net.Dialer{Timeout: setupTimeout, KeepAlive: 30 * time.Second}).DialContext
			setupTransport.TLSHandshakeTimeout = setupTimeout
			setupTransport.ResponseHeaderTimeout = setupTimeout
			setupClient = &http.Client{Transport: setupTransport, Timeout: setupTimeout, CheckRedirect: hc.CheckRedirect}
		}
		identity := serverName
		if identity == "" {
			identity = u.Hostname()
		}
		c.endpoints = append(c.endpoints, endpoint{base: base, serverName: identity, client: hc, chunkClient: chunkClient, transport: tr, setupClient: setupClient})
	}
	return c, nil
}

func validTLSServerName(name string) bool {
	address, err := netip.ParseAddr(name)
	if err != nil || address.Zone() != "" || address.Is4In6() || address.String() != name {
		return false
	}
	return netip.MustParsePrefix("100.64.0.0/10").Contains(address) || netip.MustParsePrefix("fd7a:115c:a1e0::/48").Contains(address)
}

func (c *Client) Close() {
	for _, e := range c.endpoints {
		e.transport.CloseIdleConnections()
		if e.setupClient != nil && e.setupClient != e.client {
			e.setupClient.CloseIdleConnections()
		}
	}
}

func (c *Client) request(ctx context.Context, o *observation, ep int, method, route, operation string, chunk *int, attempt int, m *Manifest, body []byte) (*http.Response, *requestRecord, error) {
	rec := o.add(c.endpoints[ep].base, operation, chunk, attempt)
	var reader io.Reader
	if len(body) > 0 {
		reader = &countReader{Reader: bytes.NewReader(body), count: &rec.requestBytes}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoints[ep].base+route, reader)
	if err != nil {
		rec.finish(err)
		return nil, rec, err
	}
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept-Encoding", "identity")
	if len(c.secret) > 0 {
		req.Header.Set("Authorization", "Bearer "+string(c.secret))
	}
	if m != nil {
		req.Header.Set("If-Match", m.ETag)
		req.Header.Set("X-Fabric-Lab-Object-SHA256", m.ObjectSHA256)
	}
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		rec.mu.Lock()
		rec.value.ConnectionAcquisitions++
		rec.value.ReusedConnection = info.Reused
		rec.value.LocalAddress = info.Conn.LocalAddr().String()
		rec.value.RemoteAddress = info.Conn.RemoteAddr().String()
		rec.mu.Unlock()
	}}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	httpClient := c.endpoints[ep].client
	if operation == "chunk" {
		httpClient = c.endpoints[ep].chunkClient
	} else if operation == "manifest" && c.endpoints[ep].setupClient != nil {
		httpClient = c.endpoints[ep].setupClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		rec.finish(err)
		return nil, rec, err
	}
	rec.mu.Lock()
	rec.value.Status = resp.StatusCode
	rec.value.ControlledFaults = resp.Header.Get("X-Fabric-Lab-Controlled-Faults")
	if resp.TLS != nil {
		rec.value.TLSVersion = resp.TLS.Version
		rec.value.CertificateVerified = len(resp.TLS.VerifiedChains) > 0
	}
	for _, p := range []struct {
		header string
		out    **int64
	}{{"X-Fabric-Lab-Request-Body-Bytes-Read", &rec.value.ServerRequestBodyBytesRead}, {"X-Fabric-Lab-Server-Query-Nanoseconds", &rec.value.ServerQueryNanoseconds}} {
		if v, e := strconv.ParseInt(resp.Header.Get(p.header), 10, 64); e == nil && v >= 0 {
			x := v
			*p.out = &x
		}
	}
	rec.mu.Unlock()
	resp.Body = &measuredBody{body: resp.Body, record: rec}
	if resp.TLS == nil || resp.TLS.Version < tls.VersionTLS13 || len(resp.TLS.VerifiedChains) == 0 {
		err = errors.New("authenticated TLS 1.3 was not established")
		responseError(resp, rec, err)
		return nil, rec, err
	}
	if resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity" {
		err = errors.New("content transformation is forbidden in this comparison")
		responseError(resp, rec, err)
		return nil, rec, err
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := readBounded(resp.Body, 4096)
		err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		responseError(resp, rec, err)
		return nil, rec, err
	}
	return resp, rec, nil
}

func verifyResponse(resp *http.Response, m Manifest) error {
	if resp.Header.Get("ETag") != m.ETag || resp.Header.Get("X-Fabric-Lab-Object-SHA256") != m.ObjectSHA256 {
		return errors.New("response object/ETag fence mismatch")
	}
	return nil
}

func (c *Client) manifest(ctx context.Context, o *observation, ep int) (Manifest, error) {
	resp, rec, err := c.request(ctx, o, ep, http.MethodGet, "/v1/manifest", "manifest", nil, 1, nil, nil)
	if err != nil {
		return Manifest{}, err
	}
	defer resp.Body.Close()
	var m Manifest
	if err := decodeJSON(resp.Body, MaxJSONBytes, &m); err != nil {
		responseError(resp, rec, err)
		return Manifest{}, err
	}
	if err := m.Validate(c.maxObject); err != nil {
		responseError(resp, rec, err)
		return Manifest{}, err
	}
	if err := verifyResponse(resp, m); err != nil {
		responseError(resp, rec, err)
		return Manifest{}, err
	}
	return m, nil
}

type EndpointCheck struct {
	Endpoint      string `json:"endpoint"`
	TLSServerName string `json:"tls_server_name"`
	Eligible      bool   `json:"eligible"`
	Error         string `json:"error,omitempty"`
}

func (c *Client) discover(ctx context.Context, o *observation, expected string) (Manifest, []int, []EndpointCheck, error) {
	if !validDigest(expected) {
		return Manifest{}, nil, nil, errors.New("an independently supplied expected object SHA256 is required")
	}
	type found struct {
		m   Manifest
		err error
	}
	all := make([]found, len(c.endpoints))
	var wg sync.WaitGroup
	for i := range c.endpoints {
		wg.Add(1)
		go func(i int) { defer wg.Done(); all[i].m, all[i].err = c.manifest(ctx, o, i) }(i)
	}
	wg.Wait()
	var reference Manifest
	have := false
	eligible := []int{}
	checks := make([]EndpointCheck, len(all))
	for i, v := range all {
		checks[i].Endpoint = c.endpoints[i].base
		checks[i].TLSServerName = c.endpoints[i].serverName
		if v.err != nil {
			checks[i].Error = v.err.Error()
			continue
		}
		if v.m.ObjectSHA256 != expected {
			checks[i].Error = "operator-supplied object SHA256 mismatch"
			continue
		}
		if !have {
			reference = v.m
			have = true
		}
		if !sameObject(reference, v.m) {
			checks[i].Error = "inconsistent chunk geometry or object manifest"
			continue
		}
		checks[i].Eligible = true
		eligible = append(eligible, i)
	}
	if !have {
		return Manifest{}, eligible, checks, errors.New("no authenticated endpoint serves the expected object")
	}
	return reference, eligible, checks, nil
}
