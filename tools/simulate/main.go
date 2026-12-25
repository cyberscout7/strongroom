// Command simulate measures ransomware detection on generated file trees: how many attacks are
// flagged, and how many harmless changes are flagged by mistake.
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"flag"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"

	"github.com/cyberscout7/strongroom/internal/detect"
)

type tree map[string][]byte

var words = strings.Fields(`the account invoice payment report meeting project customer total amount date
	server config value return error file name address phone order status number system update review draft`)

func text(r *rand.Rand, n int) []byte {
	var b bytes.Buffer
	for b.Len() < n {
		b.WriteString(words[r.Intn(len(words))])
		if r.Intn(8) == 0 {
			fmt.Fprintf(&b, " %d\n", r.Intn(100000))
		} else {
			b.WriteByte(' ')
		}
	}
	return b.Bytes()[:n]
}

func noise(r *rand.Rand, n int) []byte { b := make([]byte, n); r.Read(b); return b }

func gz(b []byte) []byte {
	var o bytes.Buffer
	w := gzip.NewWriter(&o)
	w.Write(b)
	w.Close()
	return o.Bytes()
}

func jpeg(r *rand.Rand, n int) []byte {
	return append([]byte("\xff\xd8\xff\xe0\x00\x10JFIF"), noise(r, n)...)
}
func docx(r *rand.Rand, n int) []byte { return append([]byte("PK\x03\x04"), noise(r, n)...) }

// office is a small company share: text, spreadsheets, office files and photos.
func office(r *rand.Rand) tree {
	t := tree{}
	for i := range 80 + r.Intn(80) {
		dir := []string{"finance", "hr", "projects/a", "projects/b"}[r.Intn(4)]
		n := 700 + r.Intn(40000)
		switch r.Intn(5) {
		case 0:
			t[fmt.Sprintf("%s/doc%d.docx", dir, i)] = docx(r, n)
		case 1:
			t[fmt.Sprintf("%s/img%d.jpg", dir, i)] = jpeg(r, n)
		default:
			t[fmt.Sprintf("%s/note%d.txt", dir, i)] = text(r, n)
		}
	}
	return t
}

func pick(r *rand.Rand, t tree, n int) []string {
	k := slices.Sorted(maps.Keys(t))
	r.Shuffle(len(k), func(i, j int) { k[i], k[j] = k[j], k[i] })
	return k[:min(n, len(k))]
}

func measure(t tree) []detect.File {
	var out []detect.File
	for p, b := range t {
		var m detect.Meter
		m.Write(b)
		out = append(out, m.File(p))
	}
	return out
}

type scenario struct {
	name   string
	attack bool
	change func(r *rand.Rand, t tree) // applied to a copy of the clean tree
}

func encryptAll(r *rand.Rand, t tree, name func(string) string) {
	for _, p := range pick(r, t, len(t)) {
		b := noise(r, len(t[p]))
		delete(t, p)
		t[name(p)] = b
	}
}

func dirOf(p string) string { return p[:strings.LastIndexByte(p, '/')+1] }

var scenarios = []scenario{
	{"encrypt every file in place", true, func(r *rand.Rand, t tree) { encryptAll(r, t, func(p string) string { return p }) }},
	{"encrypt and add an extension", true, func(r *rand.Rand, t tree) { encryptAll(r, t, func(p string) string { return p + ".locked" }) }},
	{"encrypt and give random names", true, func(r *rand.Rand, t tree) {
		encryptAll(r, t, func(p string) string { return fmt.Sprintf("%s%x", dirOf(p), r.Int63()) })
	}},
	{"encrypt a quarter of the files", true, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, len(t)/4) {
			t[p] = noise(r, len(t[p]))
		}
	}},
	{"encrypt every other 4 KiB block", true, func(r *rand.Rand, t tree) {
		for _, b := range t {
			for i := 0; i < len(b); i += 8192 {
				r.Read(b[i:min(i+4096, len(b))])
			}
		}
	}},
	{"encrypt only the first 4 KiB", true, func(r *rand.Rand, t tree) {
		for _, b := range t {
			r.Read(b[:min(4096, len(b))])
		}
	}},
	{"encrypt, then write as base64 text", true, func(r *rand.Rand, t tree) {
		for p, b := range t {
			t[p] = []byte(base64.StdEncoding.EncodeToString(noise(r, len(b))))
		}
	}},

	{"edit a tenth of the files", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, len(t)/10) {
			if strings.HasSuffix(p, ".txt") {
				t[p] = append(t[p], text(r, 500)...)
			}
		}
	}},
	{"rewrite every text file", false, func(r *rand.Rand, t tree) {
		for p := range t {
			if strings.HasSuffix(p, ".txt") {
				t[p] = text(r, 5000)
			}
		}
	}},
	{"compress every text file to .gz", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, len(t)) {
			if strings.HasSuffix(p, ".txt") {
				t[p+".gz"] = gz(t[p])
				delete(t, p)
			}
		}
	}},
	{"import 200 photos", false, func(r *rand.Rand, t tree) {
		for i := range 200 {
			t[fmt.Sprintf("photos/%d.jpg", i)] = jpeg(r, 20000)
		}
	}},
	{"delete half the files", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, len(t)/2) {
			delete(t, p)
		}
	}},
	{"move everything to another folder", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, len(t)) {
			t["archive/"+p] = t[p]
			delete(t, p)
		}
	}},
	{"encrypt 5 private files with GPG", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, 5) {
			t[p+".gpg"] = noise(r, len(t[p]))
			delete(t, p)
		}
	}},
	{"add encrypted copies, keep originals", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, 40) {
			t[p+".gpg"] = noise(r, len(t[p]))
		}
	}},
	{"encrypt a whole folder on purpose", false, func(r *rand.Rand, t tree) {
		for _, p := range pick(r, t, len(t)) {
			if strings.HasPrefix(p, "finance/") {
				t[p+".gpg"] = noise(r, len(t[p]))
				delete(t, p)
			}
		}
	}},
}

func main() {
	runs := flag.Int("runs", 50, "generated trees per scenario")
	check := flag.Bool("check", false, "fail if detection is worse than the published results")
	flag.Parse()

	total := map[bool]int{}
	flagged := map[bool]int{}
	fmt.Println("| Scenario | Kind | Flagged |\n|---|---|---|")
	for si, s := range scenarios {
		n := 0
		for i := range *runs {
			r := rand.New(rand.NewSource(int64(si*1000 + i)))
			before := office(r)
			after := tree{}
			for p, b := range before {
				after[p] = bytes.Clone(b)
			}
			s.change(r, after)
			if detect.Compare(measure(before), measure(after)).Suspicious {
				n++
			}
		}
		kind := map[bool]string{true: "attack", false: "harmless"}[s.attack]
		fmt.Printf("| %s | %s | %d of %d |\n", s.name, kind, n, *runs)
		total[s.attack] += *runs
		flagged[s.attack] += n
	}
	fmt.Printf("\nAttacks flagged: %d of %d. Harmless changes flagged: %d of %d.\n",
		flagged[true], total[true], flagged[false], total[false])
	if *check && (float64(flagged[true]) < minCaught*float64(total[true]) || float64(flagged[false]) > maxFalse*float64(total[false])) {
		fmt.Fprintln(os.Stderr, "detection is worse than the published results")
		os.Exit(1)
	}
}

// Slightly looser than the published results.
const minCaught, maxFalse = 0.85, 0.12
