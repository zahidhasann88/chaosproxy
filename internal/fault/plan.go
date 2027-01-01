package fault

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"time"
)

// Copy returns these when a fault ends the connection: ErrReset asks for an RST
// and ErrClose for an orderly close.
var (
	ErrReset = errors.New("reset by fault")
	ErrClose = errors.New("closed by fault")
)

const (
	readSize = 32 << 10

	// The delay queue holds at most queueLen*queuedRead = 4 MiB, which also
	// caps throughput under latency at 4 MiB per delay period.
	queuedRead = 8 << 10
	queueLen   = 512

	// pacerCredit is how far a pacer may fall behind and still catch up. It
	// absorbs late timers; it is also the burst allowed after an idle spell.
	pacerCredit = 50 * time.Millisecond
)

// Plan is what will happen to one direction of one connection. Several faults
// of a type combine: latencies add up, the lowest rate wins, and so does the
// earliest reset or close. A blackhole overrides everything else.
type Plan struct {
	delays     []delay
	rate       int64 // bytes per second; 0 is unlimited
	corruptors []*corruptor
	blackhole  bool

	// Once limit bytes have passed, Copy fails with limitErr. nil is no limit.
	limit    int64
	limitErr error
}

type delay struct {
	latency, jitter float64 // milliseconds
	rng             *rand.Rand
}

// Decide rolls each fault once for a new connection, and also returns the names
// of those that hit. A fault on both directions uses a single roll, so a
// connection is either affected or not.
func Decide(specs []Spec, id ConnID) (up, down *Plan, hit []string) {
	up, down = &Plan{}, &Plan{}
	for _, s := range specs {
		if id.stream(s.Name, "roll").Float64() >= s.probability() {
			continue
		}
		hit = append(hit, s.Name)
		// The directions run in separate goroutines, so they need separate
		// generators: rand.Rand isn't safe to share.
		if s.Direction != Downstream {
			up.add(s, id.stream(s.Name, "upstream"))
		}
		if s.Direction != Upstream {
			down.add(s, id.stream(s.Name, "downstream"))
		}
	}
	return up, down, hit
}

func (p *Plan) add(s Spec, rng *rand.Rand) {
	switch s.Type {
	case Latency:
		p.delays = append(p.delays, delay{float64(s.LatencyMS), float64(s.JitterMS), rng})
	case Bandwidth:
		if p.rate == 0 || s.BytesPerSecond < p.rate {
			p.rate = s.BytesPerSecond
		}
	case Reset:
		p.addLimit(s.AfterBytes, ErrReset)
	case Close:
		p.addLimit(s.AfterBytes, ErrClose)
	case Blackhole:
		p.blackhole = true
	case Corrupt:
		p.corruptors = append(p.corruptors, newCorruptor(s.CorruptRate, rng))
	}
}

func (p *Plan) addLimit(after int64, err error) {
	if p.limitErr == nil || after < p.limit {
		p.limit, p.limitErr = after, err
	}
}

// Blackhole reports whether the plan discards the whole stream.
func (p *Plan) Blackhole() bool { return p.blackhole }

// Source is the part of net.Conn that Copy reads from.
type Source interface {
	io.Reader
	SetReadDeadline(time.Time) error
}

// Copy copies src to dst until EOF, applying the plan. After an error, src may
// be left with an expired read deadline. Cancelling ctx interrupts waits, but
// the caller must also close src and dst to interrupt I/O.
func (p *Plan) Copy(ctx context.Context, dst io.Writer, src Source) error {
	if p.blackhole {
		_, err := io.Copy(io.Discard, src)
		return err
	}
	if len(p.delays) == 0 && p.rate == 0 && len(p.corruptors) == 0 && p.limitErr == nil {
		// Passing the real connections lets Linux use splice.
		_, err := io.Copy(dst, src)
		return err
	}
	if p.limitErr != nil && p.limit == 0 {
		return p.limitErr
	}
	write := p.writer(dst)
	if len(p.delays) == 0 {
		return p.read(ctx, src, readSize, write)
	}
	return p.copyDelayed(ctx, src, write)
}

// writer returns a write function that fails with limitErr once it has passed on
// limit bytes.
func (p *Plan) writer(dst io.Writer) func([]byte) error {
	left := p.limit
	return func(b []byte) error {
		if p.limitErr == nil {
			_, err := dst.Write(b)
			return err
		}
		n := min(int64(len(b)), left)
		if _, err := dst.Write(b[:n]); err != nil {
			return err
		}
		if left -= n; left == 0 {
			return p.limitErr
		}
		return nil
	}
}

// read passes src to emit at the planned rate, returning nil at EOF. emit must
// not keep the slice.
func (p *Plan) read(ctx context.Context, src io.Reader, size int64, emit func([]byte) error) error {
	if p.rate > 0 {
		// At most 50ms of data at a time, so slow links trickle, not lurch.
		size = max(1, min(size, p.rate/20))
	}
	buf := make([]byte, size)
	next := time.Now()
	for {
		n, err := src.Read(buf)
		if n > 0 {
			for _, c := range p.corruptors {
				c.apply(buf[:n])
			}
			if p.rate > 0 {
				if earliest := time.Now().Add(-pacerCredit); next.Before(earliest) {
					next = earliest
				}
				next = next.Add(time.Duration(n) * time.Second / time.Duration(p.rate))
				if err := sleepUntil(ctx, next); err != nil {
					return err
				}
			}
			if err := emit(buf[:n]); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// chunk is data, or the end of the stream if err is set, due at a given time.
type chunk struct {
	data []byte
	err  error
	due  time.Time
}

// copyDelayed reads in one goroutine and writes in another. Sleeping between a
// read and its write instead would delay each chunk after the previous one,
// turning latency into a severe bandwidth limit.
func (p *Plan) copyDelayed(ctx context.Context, src Source, write func([]byte) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := make(chan chunk, queueLen)

	go func() {
		defer close(queue)
		var last time.Time
		enqueue := func(c chunk) error {
			c.due = time.Now().Add(p.drawDelay())
			if c.due.Before(last) {
				c.due = last // jitter must not reorder a byte stream
			}
			last = c.due
			select {
			case queue <- c:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		err := p.read(ctx, src, queuedRead, func(b []byte) error {
			return enqueue(chunk{data: bytes.Clone(b)})
		})
		if err == nil {
			err = io.EOF
		}
		// FIN and RST cross a slow link behind the data, so they queue too.
		enqueue(chunk{err: err})
	}()

	err := writeWhenDue(ctx, queue, write)
	if err != nil {
		// The reader may be blocked in Read, where ctx can't reach it.
		cancel()
		src.SetReadDeadline(time.Unix(1, 0))
	}
	for range queue { // wait for the reader to exit
	}
	return err
}

func writeWhenDue(ctx context.Context, queue <-chan chunk, write func([]byte) error) error {
	for c := range queue {
		if err := sleepUntil(ctx, c.due); err != nil {
			return err
		}
		if c.err == io.EOF {
			return nil
		}
		if c.err != nil {
			return c.err
		}
		if err := write(c.data); err != nil {
			return err
		}
	}
	return ctx.Err() // only a cancelled reader closes the queue without an end
}

// drawDelay draws from latency ± jitter for each latency fault and adds them up.
func (p *Plan) drawDelay() time.Duration {
	var ms float64
	for _, d := range p.delays {
		ms += d.latency + (2*d.rng.Float64()-1)*d.jitter
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func sleepUntil(ctx context.Context, t time.Time) error {
	d := time.Until(t)
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
