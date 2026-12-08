package control

import (
	"context"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// ManagementRequest / ManagementResponse
// ──────────────────────────────────────────────

// ManagementRequest is a versioned request to the Control Plane.
type ManagementRequest struct {
	Command   string      `json:"command"`
	Version   string      `json:"version"` // API version
	Payload   interface{} `json:"payload,omitempty"`
	RequestID string      `json:"request_id,omitempty"`
	Identity  string      `json:"-"`
}

// ManagementResponse is a versioned response from the Control Plane.
type ManagementResponse struct {
	Status    string      `json:"status"` // "ok", "error"
	Payload   interface{} `json:"payload,omitempty"`
	RequestID string      `json:"request_id,omitempty"`
	Error     string      `json:"error,omitempty"`
	Duration  string      `json:"duration,omitempty"`
}

// ──────────────────────────────────────────────
// HandlerFunc
// ──────────────────────────────────────────────

// HandlerFunc processes a management request and returns a response.
type HandlerFunc func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error)

// Middleware wraps a HandlerFunc with cross-cutting logic.
type Middleware func(HandlerFunc) HandlerFunc

// ──────────────────────────────────────────────
// CommandDispatcher
// ──────────────────────────────────────────────

// CommandDispatcher routes commands to registered handlers with middleware.
type CommandDispatcher struct {
	mu       sync.RWMutex
	handlers map[string]HandlerFunc
}

// NewCommandDispatcher creates a new dispatcher.
func NewCommandDispatcher() *CommandDispatcher {
	return &CommandDispatcher{
		handlers: make(map[string]HandlerFunc),
	}
}

// RegisterHandler registers a handler for a command.
func (d *CommandDispatcher) RegisterHandler(cmd string, handler HandlerFunc) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.handlers[cmd] = handler
}

// RegisterHandlerWithMiddleware registers a handler with middleware applied.
func (d *CommandDispatcher) RegisterHandlerWithMiddleware(cmd string, handler HandlerFunc, middleware ...Middleware) {
	final := handler
	// Apply middleware in reverse order (first middleware wraps outermost)
	for i := len(middleware) - 1; i >= 0; i-- {
		final = middleware[i](final)
	}
	d.RegisterHandler(cmd, final)
}

// Dispatch executes a command with the registered handler.
func (d *CommandDispatcher) Dispatch(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	if ctx == nil || req == nil {
		return nil, NewManagementError(ErrManagementValidation, "request and context required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.RLock()
	handler, exists := d.handlers[req.Command]
	d.mu.RUnlock()

	if !exists || handler == nil {
		return nil, NewManagementError(ErrManagementNotFound, "command not found: "+req.Command)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// HasHandler returns true if a handler is registered for the command.
func (d *CommandDispatcher) HasHandler(cmd string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, exists := d.handlers[cmd]
	return exists
}

// ListCommands returns all registered command names.
func (d *CommandDispatcher) ListCommands() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	cmds := make([]string, 0, len(d.handlers))
	for cmd := range d.handlers {
		cmds = append(cmds, cmd)
	}
	return cmds
}

// ──────────────────────────────────────────────
// RateLimiter
// ──────────────────────────────────────────────

// RateLimiter implements a per-identity token bucket rate limiter.
type RateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*tokenBucket
	rate    int // tokens per second
	burst   int // max burst
}

type tokenBucket struct {
	tokens   float64
	lastTime time.Time
}

// NewRateLimiter creates a token bucket rate limiter.
func NewRateLimiter(rate, burst int) *RateLimiter {
	if rate <= 0 {
		rate = 100
	}
	if burst <= 0 {
		burst = rate * 2
	}
	return &RateLimiter{
		buckets: make(map[string]*tokenBucket),
		rate:    rate,
		burst:   burst,
	}
}

// Allow checks if a request from the given identity is allowed.
func (rl *RateLimiter) Allow(identity string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	bucket, exists := rl.buckets[identity]
	now := time.Now()

	if !exists {
		rl.buckets[identity] = &tokenBucket{
			tokens:   float64(rl.burst) - 1,
			lastTime: now,
		}
		return true
	}

	// Refill tokens based on elapsed time
	elapsed := now.Sub(bucket.lastTime).Seconds()
	bucket.tokens += elapsed * float64(rl.rate)
	if bucket.tokens > float64(rl.burst) {
		bucket.tokens = float64(rl.burst)
	}
	bucket.lastTime = now

	if bucket.tokens >= 1 {
		bucket.tokens--
		return true
	}
	return false
}

// Reset clears rate limit state for an identity.
func (rl *RateLimiter) Reset(identity string) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	delete(rl.buckets, identity)
}
