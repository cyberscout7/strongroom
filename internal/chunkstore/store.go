// Package chunkstore keeps chunks as files on one node's disk, named by their SHA-256.
package chunkstore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

var (
	ErrNotFound = errors.New("chunk not found")
	ErrCorrupt  = errors.New("chunk is corrupt")
	ErrBadHash  = errors.New("chunk does not match its hash")
)

type Store struct{ dir string }

type Info struct {
	Hash     string
	Size     int64
	Modified time.Time
}

func Open(dir string) (*Store, error) {
	for _, d := range []string{"chunks", "tmp", "quarantine"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return nil, err
		}
	}
	// Anything in tmp is a write that a crash cut short; it was never acknowledged.
	left, err := filepath.Glob(filepath.Join(dir, "tmp", "*"))
	if err != nil {
		return nil, err
	}
	for _, f := range left {
		if err := os.Remove(f); err != nil {
			return nil, err
		}
	}
	return &Store{dir: dir}, nil
}

// Hash returns the name of a chunk.
func Hash(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// ValidHash guards every path built from a caller's hash, so "../../etc" can never be one.
func ValidHash(h string) bool {
	if len(h) != sha256.Size*2 {
		return false
	}
	for _, c := range h {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (s *Store) path(h string) string { return filepath.Join(s.dir, "chunks", h[:2], h) }

// Put stores a chunk durably: once it returns nil, the chunk survives a power cut.
// Write to a temporary file, fsync, rename into place, fsync the directory.
func (s *Store) Put(h string, b []byte) error {
	if !ValidHash(h) || Hash(b) != h {
		return ErrBadHash
	}
	// Read it back rather than just checking it exists, so a Put also heals a damaged copy.
	if _, err := s.Get(h); err == nil {
		// Refresh the age, so orphan cleanup does not take a chunk that was just asked for.
		now := time.Now()
		return os.Chtimes(s.path(h), now, now)
	}
	dir := filepath.Dir(s.path(h))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// A new subdirectory is itself an entry that needs syncing.
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Join(s.dir, "tmp"), h[:8])
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // no effect after the rename
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), s.path(h)); err != nil {
		return err
	}
	return syncDir(dir)
}

func (s *Store) Get(h string) ([]byte, error) {
	if !ValidHash(h) {
		return nil, ErrBadHash
	}
	b, err := os.ReadFile(s.path(h))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if Hash(b) != h {
		return nil, ErrCorrupt
	}
	return b, nil
}

// Delete succeeds if the chunk is already gone, so it can be retried.
func (s *Store) Delete(h string) error {
	if !ValidHash(h) {
		return ErrBadHash
	}
	if err := os.Remove(s.path(h)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// List calls fn for each chunk. With verify it re-reads every chunk and moves damaged ones to
// quarantine, so the coordinator sees them as missing and copies a good replica back.
func (s *Store) List(verify bool, fn func(Info) error) error {
	return filepath.WalkDir(filepath.Join(s.dir, "chunks"), func(p string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil // deleted while we walk
		}
		if err != nil || d.IsDir() || !ValidHash(d.Name()) {
			return err
		}
		if verify {
			switch _, err := s.Get(d.Name()); {
			case errors.Is(err, ErrNotFound):
				return nil
			case errors.Is(err, ErrCorrupt):
				if err := os.Rename(p, filepath.Join(s.dir, "quarantine", d.Name())); err != nil {
					return fmt.Errorf("quarantine: %w", err)
				}
				return nil
			case err != nil:
				return err
			}
		}
		fi, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		return fn(Info{Hash: d.Name(), Size: fi.Size(), Modified: fi.ModTime()})
	})
}

func syncDir(p string) error {
	d, err := os.Open(p)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
