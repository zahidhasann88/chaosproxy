package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/config"
)

// testTimeout bounds every blocking call, so a bug fails a test, not hangs it.
const testTimeout = 20 * time.Second

// checkLeaks fails the test if goroutines outlive it. Call it first: cleanups
// run last-in first-out, so it then checks after everything else has stopped.
func checkLeaks(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() { waitGoroutines(t, before) })
}

func waitGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > want {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			buf = buf[:runtime.Stack(buf, true)]
			t.Errorf("goroutine leak: have %d, want at most %d\n%s", runtime.NumGoroutine(), want, buf)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// serve runs handler for each connection to a new upstream listener.
func serve(t *testing.T, handler func(*net.TCPConn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer c.Close()
				c.SetDeadline(time.Now().Add(testTimeout))
				handler(c.(*net.TCPConn))
			})
		}
	})
	t.Cleanup(func() {
		ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

func startProxy(t *testing.T, upstream string) *Proxy {
	t.Helper()
	p, err := Start([]config.Route{{Name: "r", Listen: "127.0.0.1:0", Upstream: upstream}},
		1, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(p, 0) })
	return p
}

func shutdown(p *Proxy, grace time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	return p.Shutdown(ctx)
}

func dial(t *testing.T, p *Proxy, route string) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", p.Addr(route).String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(testTimeout))
	return c.(*net.TCPConn)
}

// fetch dials route "r", sends nothing, and returns what it reads. An early
// reset can arrive before connect has returned, in which case the dial reports
// it instead of the read, so either error is returned.
func fetch(t *testing.T, p *Proxy) ([]byte, error) {
	t.Helper()
	c, err := net.Dial("tcp", p.Addr("r").String())
	if err != nil {
		return nil, err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(testTimeout))
	return io.ReadAll(c)
}

func isReset(err error) bool {
	const wsaeconnreset = syscall.Errno(10054) // Windows doesn't use ECONNRESET
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, wsaeconnreset)
}

func echo(c *net.TCPConn) {
	io.Copy(c, c)
	c.CloseWrite()
}

func TestHalfCloseFromClient(t *testing.T) {
	checkLeaks(t)
	// The upstream replies only after EOF, so this hangs if the FIN isn't
	// forwarded and loses the reply if the FIN closes both directions.
	p := startProxy(t, serve(t, func(c *net.TCPConn) {
		req, _ := io.ReadAll(c)
		c.Write(append([]byte("got "), req...))
	}))
	c := dial(t, p, "r")
	c.Write([]byte("request"))
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "got request" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestHalfCloseFromUpstream(t *testing.T) {
	checkLeaks(t)
	received := make(chan string, 1)
	p := startProxy(t, serve(t, func(c *net.TCPConn) {
		c.Write([]byte("hello"))
		c.CloseWrite()
		b, _ := io.ReadAll(c)
		received <- string(b)
	}))
	c := dial(t, p, "r")
	if got, err := io.ReadAll(c); err != nil || string(got) != "hello" {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := c.Write([]byte("still talking")); err != nil {
		t.Fatal(err)
	}
	c.CloseWrite()
	if got := <-received; got != "still talking" {
		t.Fatalf("upstream got %q", got)
	}
}

func TestRoutesAreIndependent(t *testing.T) {
	checkLeaks(t)
	reply := func(s string) string {
		return serve(t, func(c *net.TCPConn) { c.Write([]byte(s)) })
	}
	p, err := Start([]config.Route{
		{Name: "a", Listen: "127.0.0.1:0", Upstream: reply("A")},
		{Name: "b", Listen: "127.0.0.1:0", Upstream: reply("B")},
	}, 1, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(p, 0) })
	for route, want := range map[string]string{"a": "A", "b": "B"} {
		if got, err := io.ReadAll(dial(t, p, route)); err != nil || string(got) != want {
			t.Errorf("route %s: got %q, %v", route, got, err)
		}
	}
}

func TestLargeTransferIsIntact(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, echo))
	c := dial(t, p, "r")
	want := make([]byte, 32<<20)
	rand.Read(want)

	writeErr := make(chan error, 1)
	go func() {
		_, err := c.Write(want)
		c.CloseWrite()
		writeErr <- err
	}()
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("data changed in transit: sent %d bytes, got %d", len(want), len(got))
	}
}

func TestBackpressureReachesSender(t *testing.T) {
	checkLeaks(t)
	resume := make(chan struct{})
	received := make(chan int64, 1)
	p := startProxy(t, serve(t, func(c *net.TCPConn) {
		<-resume
		n, _ := io.Copy(io.Discard, c)
		received <- n
	}))
	release := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(release)
	c := dial(t, p, "r")

	// Far above what the kernel buffers of both connections can hold, so
	// sending it all means the proxy is buffering without a limit.
	const total = 128 << 20
	var sent atomic.Int64
	writeErr := make(chan error, 1)
	go func() {
		chunk := make([]byte, 64<<10)
		for sent.Load() < total {
			// No write deadline: on Windows a timed-out write can report 0
			// bytes and still deliver them, which would spoil the count.
			n, err := c.Write(chunk)
			sent.Add(int64(n))
			if err != nil {
				writeErr <- err
				return
			}
		}
		writeErr <- c.CloseWrite()
	}()

	for last := int64(-1); sent.Load() != last; {
		last = sent.Load()
		time.Sleep(time.Second)
	}
	stalledAt := sent.Load()
	if stalledAt == 0 || stalledAt >= total {
		t.Fatalf("sent %d of %d bytes to an upstream that isn't reading", stalledAt, total)
	}
	t.Logf("sender stalled after %d KiB", stalledAt>>10)

	release()
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if got := <-received; got != total {
		t.Fatalf("upstream received %d bytes, client sent %d", got, total)
	}
}

func TestResetFromUpstreamReachesClient(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, abort))
	if _, err := fetch(t, p); !isReset(err) {
		t.Fatalf("got %v, want connection reset", err)
	}
}

func TestResetFromClientReachesUpstream(t *testing.T) {
	checkLeaks(t)
	readErr := make(chan error, 1)
	p := startProxy(t, serve(t, func(c *net.TCPConn) {
		c.Write([]byte("x"))
		_, err := c.Read(make([]byte, 1))
		readErr <- err
	}))
	c := dial(t, p, "r")
	if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	abort(c)
	if err := <-readErr; !isReset(err) {
		t.Fatalf("got %v, want connection reset", err)
	}
}

func TestUnreachableUpstreamResetsClient(t *testing.T) {
	checkLeaks(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	p := startProxy(t, ln.Addr().String())
	if _, err := fetch(t, p); !isReset(err) {
		t.Fatalf("got %v, want connection reset", err)
	}
}

func TestStartReleasesListenersOnError(t *testing.T) {
	checkLeaks(t)
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	free.Close()
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()

	_, err = Start([]config.Route{
		{Name: "ok", Listen: free.Addr().String(), Upstream: "127.0.0.1:1"},
		{Name: "clash", Listen: taken.Addr().String(), Upstream: "127.0.0.1:1"},
	}, 1, slog.New(slog.DiscardHandler))
	if err == nil {
		t.Fatal("Start succeeded with an address already in use")
	}
	again, err := net.Listen("tcp", free.Addr().String())
	if err != nil {
		t.Fatalf("first route's address is still bound: %v", err)
	}
	again.Close()
}

func TestGracefulShutdownLetsConnectionsFinish(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, echo))
	addr := p.Addr("r").String()
	c := dial(t, p, "r")
	ping(t, c)

	done := make(chan error, 1)
	go func() { done <- shutdown(p, testTimeout) }()

	// Wait until the listener is closed, so the ping below is mid-shutdown.
	for {
		extra, err := net.Dial("tcp", addr)
		if err != nil {
			break
		}
		extra.Close()
		time.Sleep(5 * time.Millisecond)
	}
	ping(t, c)
	select {
	case err := <-done:
		t.Fatalf("Shutdown returned (%v) with a connection still open", err)
	default:
	}
	c.Close()
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestForcedShutdownResetsConnections(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, echo))
	c := dial(t, p, "r")
	ping(t, c)
	if err := shutdown(p, 50*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown returned %v, want deadline exceeded", err)
	}
	if _, err := c.Read(make([]byte, 1)); !isReset(err) {
		t.Fatalf("got %v, want connection reset", err)
	}
}

// Connections must clean up as they end, not only when the proxy shuts down.
func TestNoGoroutineLeakWhileRunning(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, echo))
	idle := runtime.NumGoroutine()

	endings := []func(*net.TCPConn){
		func(c *net.TCPConn) { c.CloseWrite(); io.Copy(io.Discard, c); c.Close() },
		func(c *net.TCPConn) { c.Close() },
		abort,
	}
	var wg sync.WaitGroup
	for i := range 150 {
		c := dial(t, p, "r")
		wg.Go(func() {
			ping(t, c)
			endings[i%len(endings)](c)
		})
	}
	wg.Wait()
	waitGoroutines(t, idle)

	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.conns) != 0 {
		t.Errorf("%d connections still tracked", len(p.conns))
	}
}

func ping(t *testing.T, c *net.TCPConn) {
	t.Helper()
	buf := make([]byte, 4)
	if _, err := c.Write([]byte("ping")); err != nil {
		t.Error(err)
		return
	}
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "ping" {
		t.Errorf("echo: got %q, %v", buf, err)
	}
}
