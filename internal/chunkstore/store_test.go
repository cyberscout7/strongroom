package chunkstore

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func open(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func list(t *testing.T, s *Store, verify bool) []string {
	t.Helper()
	var got []string
	if err := s.List(verify, func(i Info) error { got = append(got, i.Hash); return nil }); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestPutGetDelete(t *testing.T) {
	s, _ := open(t)
	b := []byte("hello")
	h := Hash(b)
	if _, err := s.Get(h); !errors.Is(err, ErrNotFound) {
		t.Fatalf("before put: %v", err)
	}
	for range 2 { // the second put is a no-op
		if err := s.Put(h, b); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := s.Get(h); err != nil || !bytes.Equal(got, b) {
		t.Fatalf("get: %q, %v", got, err)
	}
	for range 2 { // the second delete is a no-op
		if err := s.Delete(h); err != nil {
			t.Fatal(err)
		}
	}
	if len(list(t, s, false)) != 0 {
		t.Error("chunk still listed after delete")
	}
}

func TestPutRejectsWrongOrUnsafeHash(t *testing.T) {
	s, _ := open(t)
	for _, h := range []string{Hash([]byte("other")), "", "../../../../etc/passwd", "ABC"} {
		if err := s.Put(h, []byte("x")); !errors.Is(err, ErrBadHash) {
			t.Errorf("Put(%q) = %v", h, err)
		}
	}
	if _, err := s.Get("../x"); !errors.Is(err, ErrBadHash) {
		t.Errorf("Get: %v", err)
	}
	if err := s.Delete("../x"); !errors.Is(err, ErrBadHash) {
		t.Errorf("Delete: %v", err)
	}
}

func TestDamageIsDetectedQuarantinedAndHealed(t *testing.T) {
	s, dir := open(t)
	b := []byte("important")
	h := Hash(b)
	if err := s.Put(h, b); err != nil {
		t.Fatal(err)
	}
	damage := func() {
		if err := os.WriteFile(s.path(h), []byte("imp0rtant"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	damage()
	if _, err := s.Get(h); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("get damaged: %v", err)
	}
	if err := s.Put(h, b); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(h); err != nil {
		t.Fatalf("put did not heal the chunk: %v", err)
	}
	damage()
	if got := list(t, s, true); len(got) != 0 {
		t.Errorf("verify listed a damaged chunk: %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "quarantine", h)); err != nil {
		t.Errorf("not quarantined: %v", err)
	}
}

func TestOpenClearsUnfinishedWrites(t *testing.T) {
	_, dir := open(t)
	p := filepath.Join(dir, "tmp", "partial")
	if err := os.WriteFile(p, []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Error("unfinished write survived a restart")
	}
}
