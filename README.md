# tiny-connection-pool

A bounded pool of reusable connections with health checks and idle timeout eviction.

```go
package main

import (
	"fmt"
	"time"

	tiny_connection_pool "github.com/example/tiny-connection-pool"
)

type myConn struct{}

func (c *myConn) Healthy() bool { return true }
func (c *myConn) Close() error  { return nil }

func main() {
	pool := tiny_connection_pool.NewPool(10, 5*time.Minute, time.Now)
	pool.Put(&myConn{})
	conn := pool.Get()
	if conn != nil {
		fmt.Println("got a connection")
		conn.Close()
	}
	pool.Close()
}
```

The pool is not a factory: you create connections yourself and hand them to `Put`. `Get` returns `nil` when the pool is empty, so you decide whether to block, return an error, or create a new connection. This keeps the pool small and free of dialing logic.

## Why this exists

The common failure with naive pools is that they either grow without bound or hand out dead connections. `tiny-connection-pool` enforces a hard maximum size and checks health on every `Get`. Connections that fail `Healthy()` are closed and discarded. Idle connections older than the timeout are also evicted. The trade-off is that `Get` never blocks and never creates a connection; callers must handle `nil`.

## API

- `type Conn interface { Healthy() bool; Close() error }`
- `func NewPool(maxSize int, idleTimeout time.Duration, now func() time.Time) *Pool`
- `func (p *Pool) Get() Conn`
- `func (p *Pool) Put(c Conn)`
- `func (p *Pool) Close() error`
- `func (p *Pool) Len() int`
- `var ErrPoolClosed error`

`now` is injected so that idle timeout behaviour is testable without sleeping. Pass `time.Now` in production.

## Edge cases

- `Put` on a full pool closes the connection immediately.
- `Get` evicts unhealthy and idle connections before returning one.
- `Close` closes all pooled connections and returns the first error encountered.
- Operations after `Close` are safe: `Get` returns `nil`, `Put` closes the connection.
