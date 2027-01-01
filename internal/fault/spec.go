// Package fault decides which failures a connection gets and applies them to
// its byte streams.
package fault

import (
	"errors"
	"fmt"
	"time"
)

type Type string

const (
	Latency   Type = "latency"
	Bandwidth Type = "bandwidth"
	Reset     Type = "reset"     // RST after AfterBytes
	Close     Type = "close"     // FIN after AfterBytes
	Blackhole Type = "blackhole" // discard everything, including the FIN
	Corrupt   Type = "corrupt"
)

type Direction string

const (
	Upstream   Direction = "upstream"   // client to server
	Downstream Direction = "downstream" // server to client
	Both       Direction = "both"
)

const maxLatency = 10 * time.Minute

// Spec is one configured fault. Which parameters apply depends on Type.
type Spec struct {
	Name      string    `json:"name"`
	Type      Type      `json:"type"`
	Direction Direction `json:"direction"`
	// Probability is a pointer because 0 (never) and absent (always) differ.
	Probability *float64 `json:"probability,omitempty"`

	LatencyMS      int64   `json:"latency_ms,omitempty"`
	JitterMS       int64   `json:"jitter_ms,omitempty"`
	BytesPerSecond int64   `json:"bytes_per_second,omitempty"`
	AfterBytes     int64   `json:"after_bytes,omitempty"`
	CorruptRate    float64 `json:"corrupt_rate,omitempty"` // fraction of bytes
}

func (s Spec) probability() float64 {
	if s.Probability == nil {
		return 1
	}
	return *s.Probability
}

func (s Spec) Validate() error {
	if s.Name == "" {
		return errors.New("fault name is required")
	}
	if err := s.validate(); err != nil {
		return fmt.Errorf("fault %q: %w", s.Name, err)
	}
	return nil
}

func (s Spec) validate() error {
	switch s.Direction {
	case Upstream, Downstream, Both:
	default:
		return fmt.Errorf("direction must be upstream, downstream or both, not %q", s.Direction)
	}
	if p := s.probability(); p < 0 || p > 1 {
		return fmt.Errorf("probability must be between 0 and 1, not %v", p)
	}

	// Each case clears the parameters it uses; anything left was meant for
	// another type and would otherwise be ignored silently.
	extra := s
	switch s.Type {
	case Latency:
		if s.LatencyMS <= 0 || s.LatencyMS > maxLatency.Milliseconds() {
			return fmt.Errorf("latency_ms must be between 1 and %d", maxLatency.Milliseconds())
		}
		if s.JitterMS < 0 || s.JitterMS > s.LatencyMS {
			return errors.New("jitter_ms must be between 0 and latency_ms")
		}
		extra.LatencyMS, extra.JitterMS = 0, 0
	case Bandwidth:
		if s.BytesPerSecond <= 0 {
			return errors.New("bytes_per_second must be positive")
		}
		extra.BytesPerSecond = 0
	case Reset, Close:
		if s.AfterBytes < 0 {
			return errors.New("after_bytes must not be negative")
		}
		extra.AfterBytes = 0
	case Blackhole:
	case Corrupt:
		if s.CorruptRate <= 0 || s.CorruptRate > 1 {
			return errors.New("corrupt_rate must be above 0 and at most 1")
		}
		extra.CorruptRate = 0
	default:
		return fmt.Errorf("unknown type %q", s.Type)
	}
	if extra != (Spec{Name: s.Name, Type: s.Type, Direction: s.Direction, Probability: s.Probability}) {
		return fmt.Errorf("has a parameter that a %s fault doesn't use", s.Type)
	}
	return nil
}
