package detect

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

func measure(p string, b []byte) File {
	var m Meter
	m.Write(b)
	return m.File(p)
}

func text(i int) []byte {
	return []byte(strings.Repeat(fmt.Sprintf("line %d of an ordinary document\n", i), 100))
}

func random(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func tree(n int) []File {
	var out []File
	for i := range n {
		out = append(out, measure(fmt.Sprintf("docs/%d.txt", i), text(i)))
	}
	return out
}

func TestOpaque(t *testing.T) {
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	w.Write(random(1, 50000))
	w.Close()
	jpeg := append([]byte("\xff\xd8\xff\xe0"), random(2, 50000)...)
	cases := []struct {
		name string
		data []byte
		want bool
	}{
		{"empty", nil, false},
		{"text", text(1), false},
		{"gzip", gz.Bytes(), false},
		{"jpeg", jpeg, false},
		{"encrypted 512 B", random(3, 512), true},
		{"encrypted 4 KiB", random(4, 4096), true},
		{"encrypted 1 MiB", random(5, 1<<20), true},
		{"too small to judge", random(6, 100), false},
	}
	for _, c := range cases {
		if f := measure("x", c.data); f.opaque() != c.want {
			t.Errorf("%s: opaque = %v (entropy %.2f, bar %.2f, type %s)", c.name, f.opaque(), f.Entropy, opaqueEntropy(f.Size), f.Type)
		}
	}
}

func TestRandomFilesOfEverySizeAreOpaque(t *testing.T) {
	missed := 0
	for i := range 2000 {
		if !measure("x", random(int64(i), 512+i*3)).opaque() {
			missed++
		}
	}
	// Random bytes start with a known signature now and then ("BM" is a bitmap).
	if missed > 10 {
		t.Errorf("%d of 2000 random files not recognised", missed)
	}
}

func TestCompare(t *testing.T) {
	clean := tree(100)
	encrypt := func(n int, rename func(string) string) []File {
		out := append([]File{}, clean...)
		for i := range n {
			out[i] = measure(rename(out[i].Path), random(int64(i), 3000))
		}
		return out
	}
	same := func(p string) string { return p }
	cases := []struct {
		name string
		now  []File
		want bool
	}{
		{"unchanged", clean, false},
		{"everything edited", func() (o []File) {
			for i := range 100 {
				o = append(o, measure(clean[i].Path, text(i+1000)))
			}
			return
		}(), false},
		{"everything deleted", nil, false},
		{"encrypted in place", encrypt(100, same), true},
		{"extension added", encrypt(100, func(p string) string { return p + ".locked" }), true},
		{"random new names", encrypt(100, func(p string) string { return fmt.Sprintf("docs/%x", len(p)*7919+int(p[5])*131+int(p[len(p)-5])) }), true},
		{"nine files, below the bar", encrypt(9, same), false},
		{"ten files", encrypt(10, same), true},
	}
	for _, c := range cases {
		if v := Compare(clean, c.now); v.Suspicious != c.want {
			t.Errorf("%s: %+v", c.name, v)
		}
	}
	if v := Compare(encrypt(100, same), encrypt(100, same)); v.Compared != 0 || v.Suspicious {
		t.Errorf("files that were already opaque were judged again: %+v", v)
	}
}
