package fault

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func ptr(f float64) *float64 { return &f }

func TestValidate(t *testing.T) {
	tests := map[string]struct {
		spec    Spec
		wantErr string // empty means valid
	}{
		"latency":       {Spec{Name: "a", Type: Latency, Direction: Both, LatencyMS: 10, JitterMS: 10}, ""},
		"bandwidth":     {Spec{Name: "a", Type: Bandwidth, Direction: Upstream, BytesPerSecond: 1}, ""},
		"reset":         {Spec{Name: "a", Type: Reset, Direction: Downstream, Probability: ptr(0)}, ""},
		"close":         {Spec{Name: "a", Type: Close, Direction: Both, AfterBytes: 9}, ""},
		"blackhole":     {Spec{Name: "a", Type: Blackhole, Direction: Both}, ""},
		"corrupt":       {Spec{Name: "a", Type: Corrupt, Direction: Both, CorruptRate: 1}, ""},
		"no corruption": {Spec{Name: "a", Type: Corrupt, Direction: Both}, "corrupt_rate"},
		"rate above 1":  {Spec{Name: "a", Type: Corrupt, Direction: Both, CorruptRate: 1.5}, "corrupt_rate"},
		"no name":       {Spec{Type: Reset, Direction: Both}, "name is required"},
		"no direction":  {Spec{Name: "a", Type: Reset}, "direction"},
		"unknown type":  {Spec{Name: "a", Type: "lag", Direction: Both}, "unknown type"},
		"probability":   {Spec{Name: "a", Type: Reset, Direction: Both, Probability: ptr(1.1)}, "probability"},
		"no latency":    {Spec{Name: "a", Type: Latency, Direction: Both}, "latency_ms"},
		"huge latency":  {Spec{Name: "a", Type: Latency, Direction: Both, LatencyMS: 1 << 60}, "latency_ms"},
		"big jitter":    {Spec{Name: "a", Type: Latency, Direction: Both, LatencyMS: 1, JitterMS: 2}, "jitter_ms"},
		"no rate":       {Spec{Name: "a", Type: Bandwidth, Direction: Both}, "bytes_per_second"},
		"negative":      {Spec{Name: "a", Type: Reset, Direction: Both, AfterBytes: -1}, "after_bytes"},
		"wrong setting": {Spec{Name: "a", Type: Reset, Direction: Both, LatencyMS: 5}, "doesn't use"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			err := tt.spec.Validate()
			if tt.wantErr == "" && err != nil {
				t.Fatal(err)
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("got error %v, want one containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestDecideProbability(t *testing.T) {
	const n = 10000
	for _, prob := range []float64{0, 0.25, 1} {
		specs := []Spec{{Name: "a", Type: Reset, Direction: Both, Probability: ptr(prob)}}
		hits := 0
		for i := range n {
			up, down, _ := Decide(specs, ConnID{Seed: 1, Conn: uint64(i)})
			if up.limitErr != down.limitErr {
				t.Fatal("a fault on both directions hit only one")
			}
			if up.limitErr != nil {
				hits++
			}
		}
		if got := float64(hits) / n; got < prob-0.02 || got > prob+0.02 {
			t.Errorf("probability %v: hit rate %v", prob, got)
		}
	}
}

func TestDecideDirection(t *testing.T) {
	up, down, _ := Decide([]Spec{
		{Name: "a", Type: Bandwidth, Direction: Upstream, BytesPerSecond: 5},
		{Name: "b", Type: Bandwidth, Direction: Downstream, BytesPerSecond: 9},
		{Name: "c", Type: Bandwidth, Direction: Both, BytesPerSecond: 7},
	}, ConnID{})
	if up.rate != 5 || down.rate != 7 {
		t.Fatalf("rates: up %d, down %d; want 5 and 7", up.rate, down.rate)
	}
}

type memSource struct{ io.Reader }

func (memSource) SetReadDeadline(time.Time) error { return nil }

// What a peer sees of the last bytes before an RST depends on its OS, so the
// exact count is checked here and not over a socket.
func TestLimitPassesExactByteCount(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 10000)
	for typ, wantErr := range map[Type]error{Reset: ErrReset, Close: ErrClose} {
		for _, after := range []int64{0, 1, 32 << 10, 50001, int64(len(data))} {
			for _, latency := range []int64{0, 5} {
				specs := []Spec{{Name: "r", Type: typ, Direction: Upstream, AfterBytes: after}}
				if latency > 0 {
					specs = append(specs, Spec{Name: "l", Type: Latency, Direction: Upstream, LatencyMS: latency})
				}
				up, _, _ := Decide(specs, ConnID{})
				var out bytes.Buffer
				err := up.Copy(t.Context(), &out, memSource{bytes.NewReader(data)})
				if !errors.Is(err, wantErr) || !bytes.Equal(out.Bytes(), data[:after]) {
					t.Errorf("%s after %d, latency %d: passed %d bytes, err %v", typ, after, latency, out.Len(), err)
				}
			}
		}
	}
}

func corrupt(t *testing.T, specs []Spec, id ConnID, src io.Reader) []byte {
	t.Helper()
	up, _, _ := Decide(specs, id)
	var out bytes.Buffer
	if err := up.Copy(t.Context(), &out, memSource{src}); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestCorruptionRate(t *testing.T) {
	data := make([]byte, 1<<20)
	for _, rate := range []float64{1e-12, 0.01, 0.5, 1} {
		out := corrupt(t, []Spec{{Name: "c", Type: Corrupt, Direction: Both, CorruptRate: rate}},
			ConnID{Seed: 1}, bytes.NewReader(data))
		if len(out) != len(data) {
			t.Fatalf("rate %v: length changed to %d", rate, len(out))
		}
		got := 1 - float64(bytes.Count(out, []byte{0}))/float64(len(data))
		if got < rate*0.95-1e-9 || got > rate*1.05+1e-9 {
			t.Errorf("rate %v: %v of bytes changed", rate, got)
		}
	}
}

func TestCorruptionDependsOnSeedNotChunking(t *testing.T) {
	data := make([]byte, 20000)
	c := Spec{Name: "c", Type: Corrupt, Direction: Both, CorruptRate: 0.05}
	// Jitter draws once per chunk, so it would shift corruption if they shared
	// a random stream.
	l := Spec{Name: "l", Type: Latency, Direction: Both, LatencyMS: 2, JitterMS: 2}
	id := ConnID{Seed: 7, Route: "r", Conn: 3}

	want := corrupt(t, []Spec{c}, id, bytes.NewReader(data))
	if got := corrupt(t, []Spec{l, c}, id, iotest.OneByteReader(bytes.NewReader(data))); !bytes.Equal(got, want) {
		t.Error("corruption changed with chunk size or another fault")
	}
	for _, other := range []ConnID{{8, "r", 3}, {7, "s", 3}, {7, "r", 4}} {
		if got := corrupt(t, []Spec{c}, other, bytes.NewReader(data)); bytes.Equal(got, want) {
			t.Errorf("%+v corrupts the same bytes as %+v", other, id)
		}
	}
}

func TestRollsAreRepeatableAndIndependent(t *testing.T) {
	a := Spec{Name: "a", Type: Blackhole, Direction: Both, Probability: ptr(0.5)}
	b := Spec{Name: "b", Type: Blackhole, Direction: Both, Probability: ptr(0.5)}
	pattern := func(seed uint64, specs ...Spec) string {
		var sb strings.Builder
		for conn := range uint64(64) {
			_, _, hit := Decide(specs, ConnID{Seed: seed, Route: "r", Conn: conn})
			if slices.Contains(hit, "a") {
				sb.WriteByte('x')
			} else {
				sb.WriteByte('.')
			}
		}
		return sb.String()
	}
	want := pattern(1, a)
	if got := pattern(1, a); got != want {
		t.Errorf("same seed gave %s then %s", want, got)
	}
	if got := pattern(1, b, a); got != want {
		t.Errorf("adding a fault changed another's rolls from %s to %s", want, got)
	}
	if got := pattern(2, a); got == want {
		t.Errorf("seeds 1 and 2 both gave %s", want)
	}
}
