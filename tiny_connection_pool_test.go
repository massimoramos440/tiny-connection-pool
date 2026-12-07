package tiny_connection_pool

import (
	"errors"
	"testing"
	"time"
)

// fakeConn is a test double for Conn.
type fakeConn struct {
	healthy bool
	closed  bool
}

func (f *fakeConn) Healthy() bool { return f.healthy }
func (f *fakeConn) Close() error {
	f.closed = true
	return nil
}

// fakeClock provides deterministic time for tests.
type fakeClock struct {
	t time.Time
}

func (c *fakeClock) Now() time.Time { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func TestGetFromEmptyPool(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	if got := p.Get(); got != nil {
		t.Fatalf("Get() = %v, want nil", got)
	}
}

func TestPutAndGet(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	c1 := &fakeConn{healthy: true}
	c2 := &fakeConn{healthy: true}
	p.Put(c1)
	p.Put(c2)
	if p.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", p.Len())
	}
	got := p.Get()
	if got != c2 {
		t.Fatalf("Get() = %v, want c2 (LIFO)", got)
	}
	got = p.Get()
	if got != c1 {
		t.Fatalf("Get() = %v, want c1", got)
	}
	if got = p.Get(); got != nil {
		t.Fatalf("Get() on empty = %v, want nil", got)
	}
}

func TestPutBeyondCapacityClosesConnection(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(2, time.Minute, clk.Now)
	c1 := &fakeConn{healthy: true}
	c2 := &fakeConn{healthy: true}
	c3 := &fakeConn{healthy: true}
	p.Put(c1)
	p.Put(c2)
	p.Put(c3)
	if !c3.closed {
		t.Fatal("c3 should have been closed when pool is full")
	}
	if p.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", p.Len())
	}
}

func TestEvictUnhealthyOnGet(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	bad := &fakeConn{healthy: false}
	good := &fakeConn{healthy: true}
	p.Put(bad)
	p.Put(good)
	got := p.Get()
	if got != good {
		t.Fatalf("Get() = %v, want good", got)
	}
	if !bad.closed {
		t.Fatal("unhealthy connection should be closed during eviction")
	}
	if got = p.Get(); got != nil {
		t.Fatalf("Get() after eviction = %v, want nil", got)
	}
}

func TestEvictIdleTimeout(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	c := &fakeConn{healthy: true}
	p.Put(c)
	clk.Advance(61 * time.Second)
	if got := p.Get(); got != nil {
		t.Fatalf("Get() after idle timeout = %v, want nil", got)
	}
	if !c.closed {
		t.Fatal("idle connection should be closed")
	}
}

func TestIdleTimeoutNotEvictedIfFresh(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	c := &fakeConn{healthy: true}
	p.Put(c)
	clk.Advance(59 * time.Second)
	if got := p.Get(); got != c {
		t.Fatalf("Get() = %v, want c", got)
	}
}

func TestClosePool(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	c1 := &fakeConn{healthy: true}
	c2 := &fakeConn{healthy: true}
	p.Put(c1)
	p.Put(c2)
	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if !c1.closed || !c2.closed {
		t.Fatal("connections should be closed on pool Close")
	}
	if got := p.Get(); got != nil {
		t.Fatalf("Get() after Close = %v, want nil", got)
	}
	c3 := &fakeConn{healthy: true}
	p.Put(c3)
	if !c3.closed {
		t.Fatal("Put after Close should close connection")
	}
}

func TestCloseReturnsFirstError(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(5, time.Minute, clk.Now)
	err1 := errors.New("first")
	err2 := errors.New("second")
	c1 := &fakeConn{healthy: true}
	c2 := &fakeConn{healthy: true}
	// Wrap to return errors on Close.
	p.Put(&errConn{Conn: c1, err: err1})
	p.Put(&errConn{Conn: c2, err: err2})
	if err := p.Close(); err != err1 {
		t.Fatalf("Close() error = %v, want %v", err, err1)
	}
}

type errConn struct {
	Conn
	err error
}

func (e *errConn) Close() error { return e.err }

func TestConcurrentAccess(t *testing.T) {
	// Not a race test; just ensures no deadlock under concurrent use.
	clk := &fakeClock{t: time.Unix(0, 0)}
	p := NewPool(10, time.Minute, clk.Now)
	done := make(chan bool)
	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				p.Put(&fakeConn{healthy: true})
				p.Get()
			}
			done <- true
		}()
	}
	for i := 0; i < 10; i++ {
		<-done
	}
}

func TestNewPoolPanicsOnInvalidArguments(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("NewPool with maxSize <= 0 should panic")
		}
	}()
	NewPool(0, time.Minute, time.Now)
}
