// Package proxy forwards TCP connections from listen addresses to upstreams.
package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/config"
	"github.com/zahidhasann88/chaosproxy/internal/fault"
)

const dialTimeout = 10 * time.Second

type Proxy struct {
	log    *slog.Logger
	seed   uint64
	routes []*route
	wg     sync.WaitGroup // accept loops and connection handlers

	// ctx is cancelled by a forced shutdown, to abort dials and sleeping faults.
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex // also guards every route's cfg.Faults
	conns  map[*net.TCPConn]struct{}
	forced bool
}

type route struct {
	ln *net.TCPListener
	// cfg.Faults is replaced, never modified in place, so a slice read under
	// the lock stays valid after it.
	cfg config.Route
}

// Start listens on every route. If any address can't be bound, none are kept.
// Fault decisions depend only on seed, the route and the order of connections.
func Start(routes []config.Route, seed uint64, log *slog.Logger) (*Proxy, error) {
	p := &Proxy{
		log:   log,
		seed:  seed,
		conns: make(map[*net.TCPConn]struct{}),
	}
	for _, r := range routes {
		ln, err := net.Listen("tcp", r.Listen)
		if err != nil {
			p.closeListeners()
			return nil, fmt.Errorf("route %q: %w", r.Name, err)
		}
		r.Listen = ln.Addr().String() // the real port, if it was 0
		p.routes = append(p.routes, &route{ln: ln.(*net.TCPListener), cfg: r})
	}

	p.ctx, p.cancel = context.WithCancel(context.Background())
	for _, r := range p.routes {
		log.Info("listening", "route", r.cfg.Name, "listen", r.cfg.Listen, "upstream", r.cfg.Upstream)
		p.wg.Go(func() { p.accept(r) })
	}
	return p, nil
}

// Addr returns the bound address of a route, which matters when it listens on
// port 0. It returns nil for an unknown route.
func (p *Proxy) Addr(route string) net.Addr {
	if r := p.route(route); r != nil {
		return r.ln.Addr()
	}
	return nil
}

func (p *Proxy) route(name string) *route {
	for _, r := range p.routes {
		if r.cfg.Name == name {
			return r
		}
	}
	return nil
}

// Routes returns the routes with their current faults.
func (p *Proxy) Routes() []config.Route {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []config.Route
	for _, r := range p.routes {
		out = append(out, r.cfg)
	}
	return out
}

// SetFault adds a valid fault to a route, or replaces the one with its name.
// Connections that are already open keep the faults they started with.
func (p *Proxy) SetFault(routeName string, s fault.Spec) error {
	r := p.route(routeName)
	if r == nil {
		return fmt.Errorf("no route %q", routeName)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	faults := slices.Clone(r.cfg.Faults)
	if i := indexFault(faults, s.Name); i >= 0 {
		faults[i] = s
	} else {
		faults = append(faults, s)
	}
	r.cfg.Faults = faults
	return nil
}

// RemoveFault removes a fault from a route. Like SetFault, it affects only new
// connections.
func (p *Proxy) RemoveFault(routeName, faultName string) error {
	r := p.route(routeName)
	if r == nil {
		return fmt.Errorf("no route %q", routeName)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	i := indexFault(r.cfg.Faults, faultName)
	if i < 0 {
		return fmt.Errorf("no fault %q on route %q", faultName, routeName)
	}
	r.cfg.Faults = slices.Delete(slices.Clone(r.cfg.Faults), i, i+1)
	return nil
}

func indexFault(faults []fault.Spec, name string) int {
	return slices.IndexFunc(faults, func(s fault.Spec) bool { return s.Name == name })
}

func (p *Proxy) faults(r *route) []fault.Spec {
	p.mu.Lock()
	defer p.mu.Unlock()
	return r.cfg.Faults
}

// Shutdown stops accepting and waits for open connections to finish. If ctx
// ends first it resets them and returns ctx's error. Either way, every
// goroutine the proxy started has exited when it returns.
func (p *Proxy) Shutdown(ctx context.Context) error {
	p.closeListeners()
	defer p.cancel()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		p.abortAll()
		<-done
		return ctx.Err()
	}
}

func (p *Proxy) closeListeners() {
	for _, r := range p.routes {
		r.ln.Close()
	}
}

func (p *Proxy) abortAll() {
	p.cancel()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.forced = true
	for c := range p.conns {
		abort(c)
	}
}

// track registers c so a forced shutdown can close it. A connection that
// arrives after that point has missed abortAll, so it is aborted here.
func (p *Proxy) track(c *net.TCPConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns[c] = struct{}{}
	if p.forced {
		abort(c)
	}
}

func (p *Proxy) closeAndUntrack(c *net.TCPConn) {
	c.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, c)
}

func (p *Proxy) accept(r *route) {
	var accepted uint64
	for {
		client, err := r.ln.AcceptTCP()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			// Usually out of file descriptors. Retrying lets the route recover
			// once connections close; the pause avoids spinning until then.
			p.log.Error("accept failed", "route", r.cfg.Name, "err", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		// Decided here, not in the handler, so that both the number and the
		// faults in force follow accept order.
		accepted++
		id := fault.ConnID{Seed: p.seed, Route: r.cfg.Name, Conn: accepted}
		up, down, hit := fault.Decide(p.faults(r), id)
		log := p.log.With("route", r.cfg.Name, "conn", accepted)
		log.Debug("accepted", "client", client.RemoteAddr().String(), "faults", hit)
		p.wg.Go(func() { p.handle(client, r.cfg.Upstream, up, down, log) })
	}
}

func (p *Proxy) handle(client *net.TCPConn, upstreamAddr string, up, down *fault.Plan, log *slog.Logger) {
	p.track(client)
	defer p.closeAndUntrack(client)

	d := net.Dialer{Timeout: dialTimeout}
	conn, err := d.DialContext(p.ctx, "tcp", upstreamAddr)
	if err != nil {
		// The client's connect has already succeeded, so a refusal can't be
		// reproduced. A reset is closer to it than a clean EOF.
		log.Warn("dial upstream failed", "err", err)
		abort(client)
		return
	}
	upstream := conn.(*net.TCPConn)
	p.track(upstream)
	defer p.closeAndUntrack(upstream)

	if err := relay(p.ctx, client, upstream, up, down); err != nil {
		log.Debug("ended early", "reason", err)
	}
}
