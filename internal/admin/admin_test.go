package admin

import (
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/config"
	"github.com/zahidhasann88/chaosproxy/internal/proxy"
)

// setup returns a proxy whose route "web" leads to a server that says "ok" and
// closes, and the admin API for it.
func setup(t *testing.T) (*proxy.Proxy, *httptest.Server) {
	t.Helper()
	up, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { up.Close() })
	go func() {
		for {
			c, err := up.Accept()
			if err != nil {
				return
			}
			c.Write([]byte("ok"))
			c.Close()
		}
	}()
	p, err := proxy.Start([]config.Route{{Name: "web", Listen: "127.0.0.1:0", Upstream: up.Addr().String()}},
		1, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Shutdown(t.Context()) }) // already cancelled, so forced
	srv := httptest.NewServer(Handler(p))
	t.Cleanup(srv.Close)
	return p, srv
}

func call(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// fetch returns what a client of the proxy reads before EOF or an error. An
// early reset can also surface as a dial error.
func fetch(t *testing.T, p *proxy.Proxy) (string, error) {
	t.Helper()
	c, err := net.Dial("tcp", p.Addr("web").String())
	if err != nil {
		return "", err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(10 * time.Second))
	b, err := io.ReadAll(c)
	return string(b), err
}

func TestAddChangeRemoveFault(t *testing.T) {
	p, srv := setup(t)
	url := srv.URL + "/routes/web/faults/f"
	if got, err := fetch(t, p); got != "ok" || err != nil {
		t.Fatalf("before: got %q, %v", got, err)
	}

	if code, body := call(t, "PUT", url, `{"type":"reset","direction":"both"}`); code != 200 {
		t.Fatalf("add: %d %s", code, body)
	}
	if got, err := fetch(t, p); err == nil {
		t.Fatalf("with reset: got %q and no error", got)
	}

	if code, body := call(t, "PUT", url, `{"type":"close","direction":"downstream","after_bytes":1}`); code != 200 {
		t.Fatalf("change: %d %s", code, body)
	}
	if got, err := fetch(t, p); got != "o" || err != nil {
		t.Fatalf("with close: got %q, %v", got, err)
	}
	_, body := call(t, "GET", srv.URL+"/routes", "")
	var routes []config.Route
	if err := json.Unmarshal([]byte(body), &routes); err != nil {
		t.Fatal(err)
	}
	if len(routes) != 1 || len(routes[0].Faults) != 1 || routes[0].Faults[0].Type != "close" {
		t.Fatalf("GET /routes: %s", body)
	}

	if code, body := call(t, "DELETE", url, ""); code != 204 {
		t.Fatalf("remove: %d %s", code, body)
	}
	if got, err := fetch(t, p); got != "ok" || err != nil {
		t.Fatalf("after removal: got %q, %v", got, err)
	}
}

func TestBadRequests(t *testing.T) {
	_, srv := setup(t)
	const good = `{"type":"reset","direction":"both"}`
	tests := map[string]struct {
		method, path, body string
		want               int
	}{
		"invalid fault":  {"PUT", "/routes/web/faults/f", `{"type":"reset"}`, 400},
		"unknown field":  {"PUT", "/routes/web/faults/f", `{"type":"reset","direction":"both","x":1}`, 400},
		"trailing data":  {"PUT", "/routes/web/faults/f", good + good, 400},
		"name mismatch":  {"PUT", "/routes/web/faults/f", `{"name":"g","type":"reset","direction":"both"}`, 400},
		"huge body":      {"PUT", "/routes/web/faults/f", strings.Repeat(" ", maxBody) + good, 400},
		"no such route":  {"PUT", "/routes/db/faults/f", good, 404},
		"delete route":   {"DELETE", "/routes/db/faults/f", "", 404},
		"delete fault":   {"DELETE", "/routes/web/faults/f", "", 404},
		"wrong method":   {"POST", "/routes/web/faults/f", good, 405},
		"no such folder": {"GET", "/nope", "", 404},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if code, body := call(t, tt.method, srv.URL+tt.path, tt.body); code != tt.want {
				t.Errorf("got %d %s, want %d", code, body, tt.want)
			}
		})
	}
}

func TestHostHeaderMustBeLoopback(t *testing.T) {
	_, srv := setup(t)
	for host, want := range map[string]int{
		"localhost:8474":   200,
		"127.0.0.1":        200,
		"[::1]:8474":       200,
		"evil.example":     403,
		"evil.example:80":  403,
		"192.168.1.5:8474": 403,
	} {
		req, err := http.NewRequest("GET", srv.URL+"/routes", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("Host %q: got %d, want %d", host, resp.StatusCode, want)
		}
	}
}

func TestListenRefusesNonLoopback(t *testing.T) {
	for _, addr := range []string{":0", "0.0.0.0:0", "[::]:0", "192.168.1.5:0"} {
		if ln, err := Listen(addr); err == nil {
			ln.Close()
			t.Errorf("Listen(%q) succeeded", addr)
		} else if !strings.Contains(err.Error(), "not a loopback") {
			t.Errorf("Listen(%q): %v", addr, err)
		}
	}
	ln, err := Listen("localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}
