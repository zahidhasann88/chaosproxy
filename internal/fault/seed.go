package fault

import (
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
)

// ConnID identifies a connection for seeding. The same ID and faults always
// give the same decisions.
type ConnID struct {
	Seed  uint64
	Route string
	Conn  uint64 // position in the route's accept order, from 1
}

// stream returns a generator for one use within one fault. Separate streams
// mean that adding a fault, or drawing more often from one, leaves the
// decisions of the others unchanged.
func (id ConnID) stream(fault, use string) *rand.Rand {
	key := fmt.Sprintf("%d %q %d %q %q", id.Seed, id.Route, id.Conn, fault, use)
	return rand.New(rand.NewChaCha8(sha256.Sum256([]byte(key))))
}
