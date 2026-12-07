package tiny_connection_pool

import (
	"errors"
	"sync"
	"time"
)

// Conn is an interface representing a connection that can be health-checked and closed.
type Conn interface {
	// Healthy reports whether the connection is still usable.
	Healthy() bool
	// Close releases the connection's resources.
	Close() error
}

// Pool is a bounded pool of reusable connections with health checks and idle timeout eviction.
// It is safe for concurrent use.
type Pool struct {
	mu          sync.Mutex
	conns       []Conn
	idleSince   []time.Time
	maxSize     int
	idleTimeout time.Duration
	now         func() time.Time
	closed      bool
}

// ErrPoolClosed is returned when an operation is attempted on a closed pool.
var ErrPoolClosed = errors.New("tiny_connection_pool: pool is closed")

// NewPool creates a new pool with the given maximum number of connections and idle timeout.
// The now function is used to obtain the current time; it must not be nil.
// The pool starts empty; connections are added via Put.
func NewPool(maxSize int, idleTimeout time.Duration, now func() time.Time) *Pool {
	if maxSize <= 0 {
		panic("tiny_connection_pool: maxSize must be positive")
	}
	if now == nil {
		panic("tiny_connection_pool: now must not be nil")
	}
	return &Pool{
		maxSize:     maxSize,
		idleTimeout: idleTimeout,
		now:         now,
	}
}

// Get returns a healthy connection from the pool, or nil if none is available.
// It also evicts any connections that have exceeded the idle timeout.
// If the pool is closed, Get returns nil.
func (p *Pool) Get() Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	now := p.now()
	// Evict expired connections and unhealthy connections.
	kept := p.conns[:0]
	keptIdle := p.idleSince[:0]
	for i, c := range p.conns {
		if !c.Healthy() {
			c.Close()
			continue
		}
		if p.idleTimeout > 0 && now.Sub(p.idleSince[i]) >= p.idleTimeout {
			c.Close()
			continue
		}
		kept = append(kept, c)
		keptIdle = append(keptIdle, p.idleSince[i])
	}
	p.conns = kept
	p.idleSince = keptIdle
	if len(p.conns) == 0 {
		return nil
	}
	// Take the most recently added connection (LIFO) to reduce idle time.
	idx := len(p.conns) - 1
	c := p.conns[idx]
	p.conns = p.conns[:idx]
	p.idleSince = p.idleSince[:idx]
	return c
}

// Put adds a connection to the pool. If the pool is full, the connection is closed
// and not added. If the pool is closed, the connection is closed.
func (p *Pool) Put(c Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		c.Close()
		return
	}
	if len(p.conns) >= p.maxSize {
		c.Close()
		return
	}
	p.conns = append(p.conns, c)
	p.idleSince = append(p.idleSince, p.now())
}

// Close closes all connections in the pool and marks the pool as closed.
// Subsequent calls to Get or Put will not add connections.
func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var firstErr error
	for _, c := range p.conns {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	p.conns = nil
	p.idleSince = nil
	return firstErr
}

// Len returns the number of connections currently in the pool.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}
