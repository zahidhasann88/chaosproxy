// Command demo shows a client without a timeout hanging on a blackholed
// connection, and a fixed client recovering from the same fault.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/config"
	"github.com/zahidhasann88/chaosproxy/internal/fault"
	"github.com/zahidhasann88/chaosproxy/internal/proxy"
)

const (
	// With this seed a 50% fault hits connections 2 and 3 but not 4.
	seed    = 10
	watch   = 3 * time.Second // how long we wait for the naive client
	timeout = 500 * time.Millisecond
	tries   = 3
)

// naive is the bug: http.Get has no timeout, so it waits for as long as the
// connection stays open.
func naive(url string) (string, error) {
	return read(http.Get(url))
}

// fixed bounds each attempt and retries on a new connection.
func fixed(url string) (body string, err error) {
	client := &http.Client{Timeout: timeout}
	for i := range tries {
		start := time.Now()
		if body, err = read(client.Get(url)); err == nil {
			return body, nil
		}
		fmt.Printf("  attempt %d failed after %v: %v\n", i+1, time.Since(start).Round(10*time.Millisecond), err)
	}
	return "", err
}

func read(resp *http.Response, err error) (string, error) {
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "demo:", err)
		os.Exit(1)
	}
}

// run returns an error if the demo doesn't go as described, so CI can run it.
func run() error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "price: 42")
	})}
	// One connection per request, because faults are decided per connection.
	srv.SetKeepAlivesEnabled(false)
	go srv.Serve(ln)
	defer srv.Close()

	p, err := proxy.Start([]config.Route{{Name: "prices", Listen: "127.0.0.1:0", Upstream: ln.Addr().String()}},
		seed, slog.New(slog.DiscardHandler))
	if err != nil {
		return err
	}
	stopProxy := func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		p.Shutdown(ctx) // ctx has ended, so this resets open connections
	}
	defer stopProxy()
	url := "http://" + p.Addr("prices").String()

	fmt.Println("1. Healthy network, naive client")
	body, err := naive(url)
	if err != nil {
		return err
	}
	fmt.Printf("  got %q\n", body)

	half := 0.5
	err = p.SetFault("prices", fault.Spec{
		Name: "silence", Type: fault.Blackhole, Direction: fault.Downstream, Probability: &half})
	if err != nil {
		return err
	}
	fmt.Println("2. Blackhole on 50% of connections, naive client (no timeout)")
	done := make(chan error, 1)
	go func() {
		_, err := naive(url)
		done <- err
	}()
	select {
	case err := <-done:
		return fmt.Errorf("the naive client returned (%v) but should hang", err)
	case <-time.After(watch):
		fmt.Printf("  still waiting after %v, and nothing will wake it\n", watch)
	}

	fmt.Printf("3. Same fault, fixed client (%v timeout, %d tries)\n", timeout, tries)
	start := time.Now()
	body, err = fixed(url)
	if err != nil {
		return fmt.Errorf("the fixed client should recover: %w", err)
	}
	took := time.Since(start)
	if took < timeout {
		return fmt.Errorf("the fixed client met no fault (took %v)", took)
	}
	fmt.Printf("  got %q after %v\n", body, took.Round(10*time.Millisecond))

	select {
	case err := <-done:
		return fmt.Errorf("the naive client returned early: %v", err)
	default:
		fmt.Println("The naive client is still hanging.")
	}
	stopProxy()
	<-done
	return nil
}
