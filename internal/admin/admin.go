// Package admin is the HTTP API for changing faults at runtime.
package admin

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"

	"github.com/zahidhasann88/chaosproxy/internal/fault"
	"github.com/zahidhasann88/chaosproxy/internal/proxy"
)

const maxBody = 64 << 10

// Listen binds addr, which must be a loopback address: the API has no
// authentication, and anyone who can reach it can break the proxied services.
func Listen(addr string) (net.Listener, error) {
	a, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("admin: %w", err)
	}
	if !a.IP.IsLoopback() {
		return nil, fmt.Errorf("admin: %q is not a loopback address", addr)
	}
	return net.ListenTCP("tcp", a)
}

func Handler(p *proxy.Proxy) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /routes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, p.Routes())
	})
	mux.HandleFunc("PUT /routes/{route}/faults/{name}", func(w http.ResponseWriter, r *http.Request) {
		spec, err := readSpec(w, r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := p.SetFault(r.PathValue("route"), spec); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, spec)
	})
	mux.HandleFunc("DELETE /routes/{route}/faults/{name}", func(w http.ResponseWriter, r *http.Request) {
		if err := p.RemoveFault(r.PathValue("route"), r.PathValue("name")); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return requireLoopbackHost(mux)
}

// requireLoopbackHost stops DNS rebinding, where a web page points its own
// domain at 127.0.0.1 and so gets the browser to treat this API as same-origin.
// The browser still sends that domain as Host.
func requireLoopbackHost(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if host != "localhost" && !net.ParseIP(host).IsLoopback() {
			http.Error(w, "Host must be a loopback address", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// readSpec takes the fault's name from the URL, so the body may leave it out.
func readSpec(w http.ResponseWriter, r *http.Request) (fault.Spec, error) {
	name := r.PathValue("name")
	spec := fault.Spec{Name: name}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		return spec, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return spec, errors.New("unexpected data after the fault object")
	}
	if spec.Name != name {
		return spec, fmt.Errorf("name %q in the body doesn't match %q in the URL", spec.Name, name)
	}
	return spec, spec.Validate()
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v) // fails only if the client has gone
}
