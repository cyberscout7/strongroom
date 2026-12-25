// Package placement decides which nodes hold a chunk, using rendezvous hashing.
//
// Every node gets a score from hash(node, chunk) and the highest scores win. Any coordinator
// computes the same answer with no shared state, and when a node joins or leaves, only the
// chunks that node wins or held have to move.
package placement

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"slices"
)

// Rank returns all nodes for a chunk, best first. The first R are its replicas.
func Rank(nodes []string, chunk string) []string {
	type scored struct {
		node  string
		score uint64
	}
	s := make([]scored, len(nodes))
	for i, n := range nodes {
		sum := sha256.Sum256([]byte(n + "\x00" + chunk))
		s[i] = scored{n, binary.BigEndian.Uint64(sum[:8])}
	}
	slices.SortFunc(s, func(a, b scored) int {
		return cmp.Or(cmp.Compare(b.score, a.score), cmp.Compare(a.node, b.node))
	})
	out := make([]string, len(s))
	for i := range s {
		out[i] = s[i].node
	}
	return out
}
