package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/fault"
)

// blackholeHold is how long a blackholed connection outlives the client's FIN.
// TCP can't tell a client that is still waiting from one that has gone, so this
// keeps the first hanging without leaking the second. A variable for tests.
var blackholeHold = 30 * time.Second

// drainTime bounds how long a cleanly closed connection absorbs late data.
const drainTime = time.Second

var errHoldEnded = errors.New("blackholed connection closed after the client's FIN")

// relay copies both directions until each has reached EOF, or either fails or
// is closed by a fault.
func relay(ctx context.Context, client, upstream *net.TCPConn, up, down *fault.Plan) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errs := make(chan error, 2)
	go func() {
		err := forward(ctx, upstream, client, up)
		if err == nil && (up.Blackhole() || down.Blackhole()) {
			err = hold(ctx)
		}
		errs <- err
	}()
	go func() {
		err := forward(ctx, client, upstream, down)
		if down.Blackhole() {
			err = nil // the client must not see the upstream fail, either
		}
		errs <- err
	}()

	var first error
	for range 2 {
		err := <-errs
		if err == nil || first != nil {
			continue
		}
		first = err
		// The other direction may be blocked in a read that would never
		// return, or sleeping in a fault, so stop it before waiting for it.
		cancel()
		if errors.Is(err, fault.ErrClose) {
			client.SetDeadline(time.Unix(1, 0))
			upstream.SetDeadline(time.Unix(1, 0))
		} else {
			abort(client)
			abort(upstream)
		}
	}
	if errors.Is(first, fault.ErrClose) {
		closeCleanly(client, upstream)
	}
	return first
}

// forward copies src to dst and passes on src's EOF as a half-close, leaving
// dst readable because the peer may still be replying.
//
// Copy's buffers are bounded, so a slow dst stops the reads from src and TCP
// flow control pushes back on the sender.
func forward(ctx context.Context, dst, src *net.TCPConn, plan *fault.Plan) error {
	if err := plan.Copy(ctx, dst, src); err != nil {
		return err
	}
	if plan.Blackhole() {
		return nil // the FIN is swallowed like everything else
	}
	return dst.CloseWrite()
}

func hold(ctx context.Context) error {
	select {
	case <-time.After(blackholeHold):
		return errHoldEnded
	case <-ctx.Done():
		return ctx.Err()
	}
}

// closeCleanly ends both connections with a FIN. Closing a socket that has
// unread data sends an RST, which can destroy data the peer hasn't read yet, so
// it first discards what the peers send until they close too or time runs out.
func closeCleanly(conns ...*net.TCPConn) {
	deadline := time.Now().Add(drainTime)
	for _, c := range conns {
		c.CloseWrite()
		c.SetDeadline(deadline)
	}
	done := make(chan struct{})
	for _, c := range conns {
		go func() {
			io.Copy(io.Discard, c)
			c.Close()
			done <- struct{}{}
		}()
	}
	for range conns {
		<-done
	}
}

// abort closes c with an RST. A plain Close would send a FIN, making a broken
// stream look like one that ended normally.
func abort(c *net.TCPConn) {
	c.SetLinger(0)
	c.Close()
}
