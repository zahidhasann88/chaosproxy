package proxy

import (
	"io"
	"log/slog"
	"math"
	"net"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/config"
	"github.com/zahidhasann88/chaosproxy/internal/fault"
)

// benchPaths runs fn against a server directly, through a route without faults
// (plain io.Copy), and through the fault pipeline. The pipeline's fault is a
// close that is never reached, so what it measures is overhead, not a fault.
func benchPaths(b *testing.B, handler func(net.Conn), fn func(*testing.B, *net.TCPConn)) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go handler(c)
		}
	}()
	upstream := ln.Addr().String()
	p, err := Start([]config.Route{
		{Name: "proxy", Listen: "127.0.0.1:0", Upstream: upstream},
		{Name: "pipeline", Listen: "127.0.0.1:0", Upstream: upstream, Faults: []fault.Spec{
			{Name: "f", Type: fault.Close, Direction: fault.Both, AfterBytes: math.MaxInt64}}},
	}, 1, slog.New(slog.DiscardHandler))
	if err != nil {
		b.Fatal(err)
	}
	defer shutdown(p, 0)

	for _, path := range []struct{ name, addr string }{
		{"direct", upstream},
		{"proxy", p.Addr("proxy").String()},
		{"pipeline", p.Addr("pipeline").String()},
	} {
		b.Run(path.name, func(b *testing.B) {
			c, err := net.Dial("tcp", path.addr)
			if err != nil {
				b.Fatal(err)
			}
			defer c.Close()
			fn(b, c.(*net.TCPConn))
		})
	}
}

func BenchmarkThroughput(b *testing.B) {
	sink := func(c net.Conn) {
		io.Copy(io.Discard, c)
		c.Close()
	}
	benchPaths(b, sink, func(b *testing.B, c *net.TCPConn) {
		buf := make([]byte, 64<<10)
		b.SetBytes(int64(len(buf)))
		for b.Loop() {
			if _, err := c.Write(buf); err != nil {
				b.Fatal(err)
			}
		}
		// Kernel buffers hold megabytes, so count the time until the server has
		// read everything and closed.
		b.StartTimer()
		c.CloseWrite()
		if _, err := c.Read(buf); err != io.EOF {
			b.Fatal(err)
		}
		b.StopTimer()
	})
}

func BenchmarkRoundTrip(b *testing.B) {
	echo := func(c net.Conn) {
		io.Copy(c, c)
		c.Close()
	}
	benchPaths(b, echo, func(b *testing.B, c *net.TCPConn) {
		buf := make([]byte, 64)
		var times []time.Duration
		for b.Loop() {
			start := time.Now()
			if _, err := c.Write(buf); err != nil {
				b.Fatal(err)
			}
			if _, err := io.ReadFull(c, buf); err != nil {
				b.Fatal(err)
			}
			times = append(times, time.Since(start))
		}
		if runtime.GOOS == "windows" {
			return // its clock is too coarse to time a single round trip
		}
		slices.Sort(times)
		b.ReportMetric(float64(times[len(times)/2].Nanoseconds())/1e3, "p50-µs")
		b.ReportMetric(float64(times[len(times)*99/100].Nanoseconds())/1e3, "p99-µs")
	})
}
