package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/config"
	"github.com/zahidhasann88/chaosproxy/internal/fault"
)

// slack is how late a timed event may be on a busy machine. Lower bounds are
// strict, because a fault must never be milder than configured.
const slack = 250 * time.Millisecond

func startFaulty(t *testing.T, upstream string, faults ...fault.Spec) *Proxy {
	t.Helper()
	p, err := Start([]config.Route{{Name: "r", Listen: "127.0.0.1:0", Upstream: upstream, Faults: faults}},
		1, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(p, 0) })
	return p
}

func checkDuration(t *testing.T, what string, got, low, high time.Duration) {
	t.Helper()
	if got < low || got > high {
		t.Errorf("%s took %v, want %v to %v", what, got, low, high)
	}
}

func TestLatencyDelaysRoundTrip(t *testing.T) {
	const ms = 150
	for dir, want := range map[fault.Direction]time.Duration{
		fault.Upstream:   ms * time.Millisecond,
		fault.Downstream: ms * time.Millisecond,
		fault.Both:       2 * ms * time.Millisecond,
	} {
		t.Run(string(dir), func(t *testing.T) {
			checkLeaks(t)
			p := startFaulty(t, serve(t, echo), fault.Spec{Name: "l", Type: fault.Latency, Direction: dir, LatencyMS: ms})
			c := dial(t, p, "r")
			for range 2 {
				start := time.Now()
				ping(t, c)
				checkDuration(t, "round trip", time.Since(start), want, want+slack)
			}
		})
	}
}

func TestLatencyJitterVariesWithinRange(t *testing.T) {
	checkLeaks(t)
	p := startFaulty(t, serve(t, echo), fault.Spec{
		Name: "l", Type: fault.Latency, Direction: fault.Downstream, LatencyMS: 60, JitterMS: 40})
	c := dial(t, p, "r")
	shortest, longest := time.Hour, time.Duration(0)
	for range 20 {
		start := time.Now()
		ping(t, c)
		d := time.Since(start)
		checkDuration(t, "round trip", d, 20*time.Millisecond, 100*time.Millisecond+slack)
		shortest, longest = min(shortest, d), max(longest, d)
	}
	t.Logf("round trips: %v to %v", shortest, longest)
	if longest-shortest < 10*time.Millisecond {
		t.Errorf("no visible jitter: %v to %v", shortest, longest)
	}
}

func TestLatencyKeepsThroughputAndOrder(t *testing.T) {
	checkLeaks(t)
	// Jitter tempts a naive implementation to reorder. Sleeping once per read
	// would take at least 4 MiB / 32 KiB * 50ms = 6.4s.
	p := startFaulty(t, serve(t, echo), fault.Spec{
		Name: "l", Type: fault.Latency, Direction: fault.Downstream, LatencyMS: 100, JitterMS: 50})
	c := dial(t, p, "r")
	want := make([]byte, 4<<20)
	rand.Read(want)
	start := time.Now()
	go func() {
		c.Write(want)
		c.CloseWrite()
	}()
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	checkDuration(t, "transfer", time.Since(start), 50*time.Millisecond, 3*time.Second)
	if !bytes.Equal(got, want) {
		t.Fatalf("data changed in transit: sent %d bytes, got %d", len(want), len(got))
	}
}

func TestLatencyDelaysEOF(t *testing.T) {
	checkLeaks(t)
	p := startFaulty(t, serve(t, func(*net.TCPConn) {}), fault.Spec{
		Name: "l", Type: fault.Latency, Direction: fault.Downstream, LatencyMS: 150})
	start := time.Now()
	c := dial(t, p, "r")
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("got %v, want EOF", err)
	}
	checkDuration(t, "EOF", time.Since(start), 150*time.Millisecond, 150*time.Millisecond+slack)
}

func TestBandwidthLimitsOneDirection(t *testing.T) {
	checkLeaks(t)
	const size, rate = 400_000, 400_000
	p := startFaulty(t, serve(t, func(c *net.TCPConn) {
		if n, err := io.Copy(io.Discard, c); n != size || err != nil {
			t.Errorf("upstream got %d bytes, %v", n, err)
		}
		c.Write(make([]byte, size))
	}), fault.Spec{Name: "b", Type: fault.Bandwidth, Direction: fault.Downstream, BytesPerSecond: rate})
	c := dial(t, p, "r")

	start := time.Now()
	c.Write(make([]byte, size))
	c.CloseWrite()
	if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	checkDuration(t, "unlimited upload and first byte", time.Since(start), 0, slack)

	n, err := io.Copy(io.Discard, c)
	if err != nil || n != size-1 {
		t.Fatalf("got %d bytes, %v", n+1, err)
	}
	// The pacer may be up to 50ms ahead after catching up from an idle spell.
	checkDuration(t, "limited download", time.Since(start), 950*time.Millisecond, time.Second+2*slack)
}

func TestLatencyAndBandwidthCombine(t *testing.T) {
	checkLeaks(t)
	p := startFaulty(t, serve(t, func(c *net.TCPConn) { c.Write(make([]byte, 100_000)) }),
		fault.Spec{Name: "b", Type: fault.Bandwidth, Direction: fault.Downstream, BytesPerSecond: 200_000},
		fault.Spec{Name: "l", Type: fault.Latency, Direction: fault.Downstream, LatencyMS: 300})
	start := time.Now()
	c := dial(t, p, "r")
	if n, err := io.Copy(io.Discard, c); err != nil || n != 100_000 {
		t.Fatalf("got %d bytes, %v", n, err)
	}
	checkDuration(t, "download", time.Since(start), 750*time.Millisecond, 800*time.Millisecond+2*slack)
}

func TestResetOnConnect(t *testing.T) {
	checkLeaks(t)
	upstreamErr := make(chan error, 1)
	p := startFaulty(t, serve(t, func(c *net.TCPConn) {
		_, err := c.Read(make([]byte, 1))
		upstreamErr <- err
	}), fault.Spec{Name: "r", Type: fault.Reset, Direction: fault.Both})
	if _, err := fetch(t, p); !isReset(err) {
		t.Errorf("client got %v, want connection reset", err)
	}
	if err := <-upstreamErr; !isReset(err) {
		t.Errorf("upstream got %v, want connection reset", err)
	}
}

func TestResetAfterBytes(t *testing.T) {
	const after = 1000
	t.Run("downstream", func(t *testing.T) {
		checkLeaks(t)
		p := startFaulty(t, serve(t, func(c *net.TCPConn) { c.Write(make([]byte, 5000)) }),
			fault.Spec{Name: "r", Type: fault.Reset, Direction: fault.Downstream, AfterBytes: after})
		got, err := fetch(t, p)
		// An RST may make the client's OS discard bytes it has received, so
		// fewer than 1000 is valid.
		if !isReset(err) || len(got) > after {
			t.Fatalf("got %d bytes, %v; want at most %d, then connection reset", len(got), err, after)
		}
	})
	t.Run("upstream", func(t *testing.T) {
		checkLeaks(t)
		p := startFaulty(t, serve(t, echo),
			fault.Spec{Name: "r", Type: fault.Reset, Direction: fault.Upstream, AfterBytes: after})
		c := dial(t, p, "r")
		ping(t, c) // below the threshold, so still healthy
		c.Write(make([]byte, 5000))
		if _, err := io.Copy(io.Discard, c); !isReset(err) {
			t.Fatalf("got %v, want connection reset", err)
		}
	})
}

// A forced shutdown must interrupt sleeping faults, not wait for them.
func TestForcedShutdownInterruptsFaults(t *testing.T) {
	for name, f := range map[string]fault.Spec{
		"latency":   {Name: "f", Type: fault.Latency, Direction: fault.Both, LatencyMS: 600_000},
		"bandwidth": {Name: "f", Type: fault.Bandwidth, Direction: fault.Both, BytesPerSecond: 1},
		"blackhole": {Name: "f", Type: fault.Blackhole, Direction: fault.Both},
	} {
		t.Run(name, func(t *testing.T) {
			checkLeaks(t)
			p := startFaulty(t, serve(t, echo), f)
			c := dial(t, p, "r")
			// More than the delay queue holds, so its reader is blocked too.
			c.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
			c.Write(make([]byte, 32<<20))

			start := time.Now()
			if err := shutdown(p, 50*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Shutdown returned %v, want deadline exceeded", err)
			}
			checkDuration(t, "shutdown", time.Since(start), 50*time.Millisecond, 50*time.Millisecond+2*slack)
		})
	}
}

func TestBlackholeNeverResponds(t *testing.T) {
	for dir, upstreamSees := range map[fault.Direction]string{
		fault.Upstream:   "", // the request vanishes
		fault.Downstream: "ping",
		fault.Both:       "",
	} {
		t.Run(string(dir), func(t *testing.T) {
			checkLeaks(t)
			seen := make(chan string, 1)
			p := startFaulty(t, serve(t, func(c *net.TCPConn) {
				buf := make([]byte, 4)
				c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
				n, _ := io.ReadFull(c, buf)
				seen <- string(buf[:n])
				if n > 0 {
					c.Write([]byte("pong")) // and close, which must not show either
				}
				c.SetReadDeadline(time.Now().Add(testTimeout))
				if dir != fault.Downstream {
					io.Copy(io.Discard, c)
				}
			}), fault.Spec{Name: "b", Type: fault.Blackhole, Direction: dir})
			c := dial(t, p, "r")
			if _, err := c.Write([]byte("ping")); err != nil {
				t.Fatalf("write: %v", err)
			}
			c.SetReadDeadline(time.Now().Add(600 * time.Millisecond))
			if n, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("client read %d bytes, %v; want it to hang", n, err)
			}
			if got := <-seen; got != upstreamSees {
				t.Errorf("upstream saw %q, want %q", got, upstreamSees)
			}
		})
	}
}

func TestBlackholeIsReleasedAfterClientFIN(t *testing.T) {
	old := blackholeHold
	t.Cleanup(func() { blackholeHold = old })
	blackholeHold = 200 * time.Millisecond
	for _, dir := range []fault.Direction{fault.Upstream, fault.Downstream, fault.Both} {
		t.Run(string(dir), func(t *testing.T) {
			checkLeaks(t)
			// This upstream never closes first, so only the proxy can end it.
			p := startFaulty(t, serve(t, func(c *net.TCPConn) {
				io.Copy(io.Discard, c)
				c.Read(make([]byte, 1))
				<-time.After(400 * time.Millisecond)
			}), fault.Spec{Name: "b", Type: fault.Blackhole, Direction: dir})
			c := dial(t, p, "r")
			start := time.Now()
			c.CloseWrite()
			if _, err := c.Read(make([]byte, 1)); !isReset(err) {
				t.Errorf("got %v, want connection reset", err)
			}
			checkDuration(t, "release", time.Since(start), blackholeHold, blackholeHold+slack)
		})
	}
}

func TestCorruptionReachesReceiver(t *testing.T) {
	const size, rate = 100_000, 0.01
	sent := bytes.Repeat([]byte{'a'}, size)
	for _, dir := range []fault.Direction{fault.Upstream, fault.Downstream} {
		t.Run(string(dir), func(t *testing.T) {
			checkLeaks(t)
			atUpstream := make(chan []byte, 1)
			p := startFaulty(t, serve(t, func(c *net.TCPConn) {
				b, _ := io.ReadAll(c)
				atUpstream <- b
				c.Write(b)
			}), fault.Spec{Name: "c", Type: fault.Corrupt, Direction: dir, CorruptRate: rate})
			c := dial(t, p, "r")
			c.Write(sent)
			c.CloseWrite()
			got, err := io.ReadAll(c)
			if err != nil || len(got) != size {
				t.Fatalf("got %d bytes, %v", len(got), err)
			}
			if changed := size - bytes.Count(got, []byte{'a'}); changed < 800 || changed > 1200 {
				t.Errorf("client sees %d corrupted bytes, want about %d", changed, int(size*rate))
			}
			if intact := bytes.Equal(<-atUpstream, sent); intact != (dir == fault.Downstream) {
				t.Errorf("request intact at upstream: %v", intact)
			}
		})
	}
}

func TestCloseAfterBytes(t *testing.T) {
	const after = 1000
	t.Run("downstream", func(t *testing.T) {
		checkLeaks(t)
		p := startFaulty(t, serve(t, func(c *net.TCPConn) {
			c.Read(make([]byte, 1)) // so the client is already sending
			c.Write(make([]byte, 1<<20))
			io.Copy(io.Discard, c) // closing with unread data would send an RST
		}), fault.Spec{Name: "c", Type: fault.Close, Direction: fault.Downstream, AfterBytes: after})
		c := dial(t, p, "r")
		// A client that never stops sending guarantees that the proxy has unread
		// data when it closes, which must not become an RST.
		writeErr := make(chan error, 1)
		go func() {
			for buf := make([]byte, 64<<10); ; {
				if _, err := c.Write(buf); err != nil {
					writeErr <- err
					return
				}
			}
		}()
		time.Sleep(200 * time.Millisecond)
		if n, err := io.Copy(io.Discard, c); n != after || err != nil {
			t.Fatalf("got %d bytes, %v; want %d, then a clean EOF", n, err, after)
		}
		// Linux reports an RST only once, so the writer may have taken it.
		select {
		case err := <-writeErr:
			t.Fatalf("client's write failed during the drain: %v", err)
		default:
		}
	})
	t.Run("upstream", func(t *testing.T) {
		checkLeaks(t)
		type result struct {
			n   int64
			err error
		}
		atUpstream := make(chan result, 1)
		p := startFaulty(t, serve(t, func(c *net.TCPConn) {
			n, err := io.Copy(io.Discard, c)
			atUpstream <- result{n, err}
		}), fault.Spec{Name: "c", Type: fault.Close, Direction: fault.Upstream, AfterBytes: after})
		c := dial(t, p, "r")
		c.Write(make([]byte, 5000))
		if n, err := io.Copy(io.Discard, c); n != 0 || err != nil {
			t.Errorf("client got %d bytes, %v; want a clean EOF", n, err)
		}
		if got := <-atUpstream; got != (result{after, nil}) {
			t.Errorf("upstream got %+v, want %d bytes and a clean EOF", got, after)
		}
	})
}

func TestSeedRepeatsWhatClientsSee(t *testing.T) {
	checkLeaks(t)
	upstream := serve(t, func(*net.TCPConn) {}) // closes at once: a clean EOF
	half := 0.5
	run := func(seed uint64) string {
		p, err := Start([]config.Route{{Name: "r", Listen: "127.0.0.1:0", Upstream: upstream, Faults: []fault.Spec{
			{Name: "f", Type: fault.Reset, Direction: fault.Both, Probability: &half}}}},
			seed, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		defer shutdown(p, 0)
		var sb strings.Builder
		for range 40 {
			switch _, err := fetch(t, p); {
			case err == nil:
				sb.WriteByte('.')
			case isReset(err):
				sb.WriteByte('x')
			default:
				t.Fatal(err)
			}
		}
		return sb.String()
	}
	first, again, other := run(1), run(1), run(2)
	t.Logf("seed 1: %s\nseed 1: %s\nseed 2: %s", first, again, other)
	if first != again {
		t.Error("the same seed gave different outcomes")
	}
	if first == other {
		t.Error("different seeds gave the same outcomes")
	}
}

func TestRuntimeChangesAffectOnlyNewConnections(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, echo))
	before := dial(t, p, "r")
	ping(t, before)
	if err := p.SetFault("r", fault.Spec{Name: "f", Type: fault.Reset, Direction: fault.Both}); err != nil {
		t.Fatal(err)
	}
	if _, err := fetch(t, p); !isReset(err) {
		t.Errorf("new connection got %v, want connection reset", err)
	}
	ping(t, before)
	if err := p.RemoveFault("r", "f"); err != nil {
		t.Fatal(err)
	}
	ping(t, dial(t, p, "r"))
}

// Meant for the race detector: faults change while connections are decided.
func TestConcurrentFaultChanges(t *testing.T) {
	checkLeaks(t)
	p := startProxy(t, serve(t, echo))
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				p.SetFault("r", fault.Spec{Name: "f", Type: fault.Latency, Direction: fault.Both, LatencyMS: 1})
				p.Routes()
				p.RemoveFault("r", "f")
			}
		}
	}()
	for range 50 {
		c := dial(t, p, "r")
		ping(t, c)
		c.Close()
	}
	close(stop)
	<-done
}
