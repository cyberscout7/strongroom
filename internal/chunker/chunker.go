// Package chunker splits a stream into variable-sized chunks at points chosen by its content.
//
// With fixed-size blocks, inserting one byte at the front of a file shifts every later block and
// nothing deduplicates. Here a rolling "gear" hash of the last 64 bytes decides where to cut, so
// boundaries move with the content and only chunks near an edit change.
package chunker

import (
	"bufio"
	"errors"
	"io"
)

const (
	MinSize = 64 << 10
	AvgSize = 256 << 10
	MaxSize = 1 << 20

	// A cut needs these 18 top bits to be zero: on average once every 2^18 bytes = 256 KiB.
	// Top bits, because each byte is shifted left as it ages: they depend on the most bytes.
	cutMask = uint64(1<<18-1) << 46
)

// gear maps each byte value to a fixed pseudo-random number (splitmix64). Changing it would move
// every boundary, so new backups would stop deduplicating against old ones.
var gear = func() (t [256]uint64) {
	x := uint64(0x5374726f6e67726d)
	for i := range t {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		t[i] = z ^ (z >> 31)
	}
	return t
}()

// Split calls fn with each chunk of r in order. The slice is reused: copy it to keep it.
func Split(r io.Reader, fn func(chunk []byte) error) error {
	br := bufio.NewReaderSize(r, MaxSize)
	for {
		window, err := br.Peek(MaxSize)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if len(window) == 0 {
			return nil
		}
		n := cut(window)
		if err := fn(window[:n]); err != nil {
			return err
		}
		if _, err := br.Discard(n); err != nil {
			return err
		}
	}
}

func cut(b []byte) int {
	if len(b) <= MinSize {
		return len(b)
	}
	var h uint64
	// Start 64 bytes early so the hash is fully warmed up by the first position we may cut at.
	for i := MinSize - 64; i < len(b); i++ {
		h = h<<1 + gear[b[i]]
		if i >= MinSize && h&cutMask == 0 {
			return i + 1
		}
	}
	return len(b)
}
