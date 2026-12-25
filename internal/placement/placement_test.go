package placement

import (
	"fmt"
	"slices"
	"testing"
)

func TestOrderOfNodesDoesNotMatter(t *testing.T) {
	a := Rank([]string{"n1", "n2", "n3"}, "c")
	b := Rank([]string{"n3", "n1", "n2"}, "c")
	if !slices.Equal(a, b) {
		t.Errorf("%v != %v", a, b)
	}
}

func TestSpreadIsEven(t *testing.T) {
	nodes := []string{"n1", "n2", "n3", "n4", "n5"}
	count := map[string]int{}
	const chunks = 20000
	for i := range chunks {
		for _, n := range Rank(nodes, fmt.Sprint(i))[:3] {
			count[n]++
		}
	}
	want := chunks * 3 / len(nodes)
	for n, c := range count {
		if c < want*95/100 || c > want*105/100 {
			t.Errorf("%s holds %d replicas, want about %d", n, c, want)
		}
	}
}

func TestRemovingANodeMovesOnlyItsChunks(t *testing.T) {
	all := []string{"n1", "n2", "n3", "n4", "n5"}
	for i := range 2000 {
		c := fmt.Sprint(i)
		before, after := Rank(all, c)[:3], Rank(all[:4], c)[:3]
		if !slices.Contains(before, "n5") && !slices.Equal(before, after) {
			t.Fatalf("chunk %s moved from %v to %v though n5 did not hold it", c, before, after)
		}
	}
}
