package realitylab

import (
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type RequestMeasurement struct {
	Endpoint                        string    `json:"endpoint"`
	Operation                       string    `json:"operation"`
	Chunk                           *int      `json:"chunk,omitempty"`
	Attempt                         int       `json:"attempt"`
	StartedAt                       time.Time `json:"started_at"`
	EndedAt                         time.Time `json:"ended_at"`
	ElapsedNanoseconds              int64     `json:"elapsed_ns"`
	RequestBodyBytesReadByTransport int64     `json:"request_body_bytes_read_by_transport"`
	ResponseBodyBytesRead           int64     `json:"response_body_bytes_read"`
	Status                          int       `json:"status"`
	Error                           string    `json:"error,omitempty"`
	TLSVersion                      uint16    `json:"tls_version"`
	CertificateVerified             bool      `json:"certificate_verified"`
	LocalAddress                    string    `json:"local_address,omitempty"`
	RemoteAddress                   string    `json:"remote_address,omitempty"`
	ReusedConnection                bool      `json:"reused_connection"`
	ConnectionAcquisitions          int       `json:"connection_acquisitions"`
	ControlledFaults                string    `json:"server_declared_controlled_faults,omitempty"`
	ServerRequestBodyBytesRead      *int64    `json:"server_reported_request_body_bytes_read"`
	ServerQueryNanoseconds          *int64    `json:"server_reported_query_elapsed_ns"`
}

type ByteMeasurement struct {
	Provenance                      string `json:"provenance"`
	RequestBodyBytesReadByTransport int64  `json:"request_body_bytes_read_by_transport"`
	ResponseBodyBytesRead           int64  `json:"response_body_bytes_read"`
	TLSWireBytes                    *int64 `json:"tls_wire_bytes"`
	IPWireBytes                     *int64 `json:"ip_wire_bytes"`
}

type requestRecord struct {
	mu            sync.Mutex
	value         RequestMeasurement
	started       time.Time
	requestBytes  atomic.Int64
	responseBytes atomic.Int64
	once          sync.Once
}

func (r *requestRecord) finish(err error) {
	r.once.Do(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.value.EndedAt = time.Now().UTC()
		r.value.ElapsedNanoseconds = time.Since(r.started).Nanoseconds()
		if err != nil {
			r.value.Error = err.Error()
		}
	})
}
func (r *requestRecord) snapshot() RequestMeasurement {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := r.value
	v.RequestBodyBytesReadByTransport = r.requestBytes.Load()
	v.ResponseBodyBytesRead = r.responseBytes.Load()
	return v
}

type observation struct {
	mu      sync.Mutex
	records []*requestRecord
}

func (o *observation) add(endpoint, operation string, chunk *int, attempt int) *requestRecord {
	r := &requestRecord{started: time.Now()}
	r.value = RequestMeasurement{Endpoint: endpoint, Operation: operation, Chunk: chunk, Attempt: attempt, StartedAt: r.started.UTC()}
	o.mu.Lock()
	o.records = append(o.records, r)
	o.mu.Unlock()
	return r
}
func (o *observation) results() ([]RequestMeasurement, ByteMeasurement) {
	o.mu.Lock()
	records := append([]*requestRecord{}, o.records...)
	o.mu.Unlock()
	out := make([]RequestMeasurement, 0, len(records))
	b := ByteMeasurement{Provenance: "client transport Reader counts and response Body.Read counts, including metadata and failed attempts; excludes HTTP headers, TLS records, TCP/IP framing and retransmissions; does not prove bytes reached the peer"}
	for _, r := range records {
		v := r.snapshot()
		out = append(out, v)
		b.RequestBodyBytesReadByTransport += v.RequestBodyBytesReadByTransport
		b.ResponseBodyBytesRead += v.ResponseBodyBytesRead
	}
	return out, b
}

type countReader struct {
	io.Reader
	count *atomic.Int64
}

func (r *countReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.count.Add(int64(n))
	return n, err
}

type measuredBody struct {
	body   io.ReadCloser
	record *requestRecord
	mu     sync.Mutex
	closed bool
	reads  sync.WaitGroup
	err    error
	once   sync.Once
}

func (b *measuredBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	b.reads.Add(1)
	b.mu.Unlock()
	defer b.reads.Done()

	n, err := b.body.Read(p)
	b.record.responseBytes.Add(int64(n))
	if err != nil && err != io.EOF {
		b.mu.Lock()
		b.err = err
		b.mu.Unlock()
	}
	return n, err
}
func (b *measuredBody) Close() error {
	var err error
	b.once.Do(func() {
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		err = b.body.Close()
		b.reads.Wait()
		b.mu.Lock()
		if b.err == nil && err != nil {
			b.err = err
		}
		finalErr := b.err
		b.mu.Unlock()
		b.record.finish(finalErr)
	})
	return err
}

func responseError(resp *http.Response, record *requestRecord, err error) {
	record.mu.Lock()
	if err != nil {
		record.value.Error = err.Error()
	}
	record.mu.Unlock()
	if resp != nil {
		resp.Body.Close()
	}
}
