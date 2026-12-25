// Package detect looks for the mark ransomware leaves on a backup: many files that used to be
// readable have turned into bytes that look random and have no recognisable format.
//
// High entropy alone is not enough, because photos, videos and zip files have it too. But those
// start with a known signature, and encryption destroys it. So a file counts as "opaque" only if
// it is both high-entropy and of no known type, and only files that *became* opaque count.
package detect

import (
	"fmt"
	"math"
	"net/http"
	"path"
	"strings"
)

const (
	// Alarm when at least this many files, and this share of all files, became opaque.
	MinFiles = 10
	MinShare = 0.10
	// Files under this size are ignored: too few bytes to measure entropy.
	MinSize = 512
)

// File is what detection needs to know about one file in a snapshot.
type File struct {
	Path    string  `json:"path"`
	Size    int64   `json:"size"`
	Entropy float64 `json:"entropy"` // bits per byte, 0 to 8
	Type    string  `json:"type"`    // MIME type sniffed from the first 512 bytes
}

func (f File) opaque() bool {
	return f.Size >= MinSize && f.Type == "application/octet-stream" && f.Entropy >= opaqueEntropy(f.Size)
}

// opaqueEntropy is the bar for "looks random". A short random file measures below 8 bits per byte
// because it cannot contain every byte value equally often; the expected shortfall is about
// 255/(2 n ln 2). Allow twice that, plus a fixed margin.
func opaqueEntropy(n int64) float64 {
	return 7.9 - 255/(float64(n)*math.Ln2)
}

type Verdict struct {
	Suspicious bool   `json:"suspicious"`
	Encrypted  int    `json:"encrypted_files"` // files that became opaque
	Compared   int    `json:"compared_files"`
	Reason     string `json:"reason,omitempty"`
}

// Compare judges a new snapshot against an earlier one that was considered clean.
func Compare(clean, current []File) Verdict {
	now := make(map[string]File, len(current))
	for _, f := range current {
		now[f.Path] = f
	}
	old := make(map[string]bool, len(clean))
	for _, f := range clean {
		old[f.Path] = true
	}
	// New opaque files, by the original name they may be hiding: "a.txt.locked" -> "a.txt".
	newOpaque := map[string]int{} // directory -> count, for files renamed beyond recognition
	renamed := map[string]string{}
	for _, f := range current {
		if old[f.Path] || !f.opaque() {
			continue
		}
		newOpaque[path.Dir(f.Path)]++
		if i := strings.LastIndexByte(f.Path, '.'); i > 0 {
			renamed[f.Path[:i]] = f.Path
		}
	}

	var v Verdict
	var gone []File
	for _, f := range clean {
		if f.Size < MinSize || f.opaque() {
			continue // could not have become opaque
		}
		v.Compared++
		if n, ok := now[f.Path]; ok {
			if n.opaque() {
				v.Encrypted++
			}
			continue
		}
		if p, ok := renamed[f.Path]; ok {
			v.Encrypted++
			newOpaque[path.Dir(p)]--
			delete(renamed, f.Path)
			continue
		}
		gone = append(gone, f)
	}
	// Files that vanished from a directory where unknown opaque files appeared: pair them up.
	for _, f := range gone {
		if d := path.Dir(f.Path); newOpaque[d] > 0 {
			newOpaque[d]--
			v.Encrypted++
		}
	}
	if v.Encrypted >= MinFiles && float64(v.Encrypted) >= MinShare*float64(v.Compared) {
		v.Suspicious = true
		v.Reason = fmt.Sprintf("%d of %d files turned into random-looking data of no known type", v.Encrypted, v.Compared)
	}
	return v
}

// Meter measures a file as it streams past.
type Meter struct {
	counts [256]int64
	n      int64
	head   []byte
}

func (m *Meter) Write(b []byte) (int, error) {
	if need := 512 - len(m.head); need > 0 {
		m.head = append(m.head, b[:min(need, len(b))]...)
	}
	for _, c := range b {
		m.counts[c]++
	}
	m.n += int64(len(b))
	return len(b), nil
}

// File returns the measurements for everything written so far.
func (m *Meter) File(p string) File {
	var e float64
	for _, c := range m.counts {
		if c > 0 {
			q := float64(c) / float64(m.n)
			e -= q * math.Log2(q)
		}
	}
	t, _, _ := strings.Cut(http.DetectContentType(m.head), ";")
	return File{Path: p, Size: m.n, Entropy: e, Type: t}
}
