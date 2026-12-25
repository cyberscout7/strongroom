package chunker

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math/rand"
	"testing"
	"testing/iotest"
)

func randomBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func split(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var out [][]byte
	if err := Split(bytes.NewReader(b), func(c []byte) error {
		out = append(out, bytes.Clone(c))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestChunksJoinBackToTheInput(t *testing.T) {
	for _, n := range []int{0, 1, MinSize - 1, MinSize, MinSize + 1, MaxSize, MaxSize + 1, 5<<20 + 17} {
		in := randomBytes(1, n)
		if got := bytes.Join(split(t, in), nil); !bytes.Equal(got, in) {
			t.Errorf("size %d: chunks do not join back to the input", n)
		}
	}
}

func TestChunkSizes(t *testing.T) {
	chunks := split(t, randomBytes(2, 64<<20))
	for i, c := range chunks {
		if len(c) > MaxSize || (len(c) < MinSize && i != len(chunks)-1) {
			t.Errorf("chunk %d has size %d", i, len(c))
		}
	}
	if avg := (64 << 20) / len(chunks); avg < AvgSize/2 || avg > AvgSize*2 {
		t.Errorf("average chunk size %d is far from %d", avg, AvgSize)
	}
}

func TestLongRunOfOneByteIsBoundedByMaxSize(t *testing.T) {
	for _, c := range split(t, make([]byte, 3<<20)) {
		if len(c) > MaxSize {
			t.Fatalf("chunk of %d bytes", len(c))
		}
	}
}

func TestInsertingAtTheFrontKeepsMostChunks(t *testing.T) {
	in := randomBytes(3, 32<<20)
	seen := map[[32]byte]bool{}
	for _, c := range split(t, in) {
		seen[sha256.Sum256(c)] = true
	}
	after := split(t, append([]byte("one inserted line\n"), in...))
	fresh := 0
	for _, c := range after {
		if !seen[sha256.Sum256(c)] {
			fresh++
		}
	}
	if fresh > 3 {
		t.Errorf("%d of %d chunks changed after inserting one line", fresh, len(after))
	}
}

func TestSplitReturnsReadAndCallbackErrors(t *testing.T) {
	boom := errors.New("boom")
	if err := Split(iotest.ErrReader(boom), func([]byte) error { return nil }); !errors.Is(err, boom) {
		t.Errorf("read error: got %v", err)
	}
	if err := Split(bytes.NewReader([]byte("x")), func([]byte) error { return boom }); !errors.Is(err, boom) {
		t.Errorf("callback error: got %v", err)
	}
}
