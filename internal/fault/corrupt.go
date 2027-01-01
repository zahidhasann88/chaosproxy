package fault

import (
	"math"
	"math/rand/v2"
)

// corruptor changes each byte with a fixed probability.
type corruptor struct {
	rng  *rand.Rand
	rate float64
	skip int64 // intact bytes before the next corrupted one
}

func newCorruptor(rate float64, rng *rand.Rand) *corruptor {
	c := &corruptor{rng: rng, rate: rate}
	c.skip = c.gap()
	return c
}

// gap draws the distance to the next corrupted byte from the geometric
// distribution. It is equivalent to rolling for every byte but costs one draw
// per corruption, and depends on byte offsets, never on how TCP split the data.
func (c *corruptor) gap() int64 {
	if c.rate >= 1 {
		return 0
	}
	u := 1 - c.rng.Float64() // in (0, 1], so the logarithm is finite
	return int64(min(math.Log(u)/math.Log1p(-c.rate), 1<<62))
}

func (c *corruptor) apply(b []byte) {
	for c.skip < int64(len(b)) {
		b = b[c.skip:]
		b[0] ^= byte(1 + c.rng.IntN(255)) // never 0, which would change nothing
		b = b[1:]
		c.skip = c.gap()
	}
	c.skip -= int64(len(b))
}
