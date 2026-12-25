// Package meta keeps snapshot and chunk records in PostgreSQL. The coordinators hold no state of
// their own, so any number of them can share one database.
package meta

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cyberscout7/strongroom/internal/detect"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

var (
	ErrNotFound = errors.New("snapshot not found")
	ErrLocked   = errors.New("snapshot is under retention lock")
	ErrBusy     = errors.New("another maintenance run is in progress")
)

// MissingChunksError means a snapshot named chunks that were never uploaded.
type MissingChunksError struct{ Count int }

func (e MissingChunksError) Error() string {
	return fmt.Sprintf("%d chunks have not been uploaded", e.Count)
}

// Advisory lock numbers, shared by all coordinators.
const (
	lockSchema      = 7001
	lockMaintenance = 7002
)

// lookBack is how many clean snapshots back slow encryption is looked for.
const lookBack = 7

type File struct {
	detect.File
	Mode   uint32   `json:"mode"`
	Chunks []string `json:"chunks"`
}

type Snapshot struct {
	ID          int64          `json:"id"`
	Source      string         `json:"source"`
	CreatedAt   time.Time      `json:"created_at"`
	RetainUntil time.Time      `json:"retain_until"`
	FileCount   int            `json:"file_count"`
	TotalBytes  int64          `json:"total_bytes"`
	Verdict     detect.Verdict `json:"verdict"`
	Files       []File         `json:"files,omitempty"`
}

type DB struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, url string) (*DB, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	db := &DB{pool}
	// One coordinator applies the schema at a time.
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, lockSchema); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return db, nil
}

func (d *DB) Close()                         { d.pool.Close() }
func (d *DB) Ping(ctx context.Context) error { return d.pool.Ping(ctx) }

// touch marks chunks as in use and returns those that exist. Garbage collection skips recently
// touched chunks, which protects a backup that has uploaded chunks but not committed yet.
// Rows are locked in hash order so two backups sharing chunks cannot deadlock.
func touch(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, hashes []string) ([]string, error) {
	rows, err := q.Query(ctx, `
		WITH locked AS (SELECT hash FROM chunks WHERE hash = ANY($1) ORDER BY hash FOR UPDATE)
		UPDATE chunks c SET last_touched = now() FROM locked l WHERE c.hash = l.hash RETURNING c.hash`, hashes)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Missing returns which chunks the client still has to upload.
func (d *DB) Missing(ctx context.Context, hashes []string) ([]string, error) {
	have, err := touch(ctx, d.pool, hashes)
	if err != nil {
		return nil, err
	}
	exists := make(map[string]bool, len(have))
	for _, h := range have {
		exists[h] = true
	}
	missing := []string{}
	for _, h := range hashes {
		if !exists[h] {
			missing = append(missing, h)
			exists[h] = true // report a repeated hash once
		}
	}
	return missing, nil
}

// lockChunk serialises storing and deleting one chunk across all coordinators.
func lockChunk(ctx context.Context, tx pgx.Tx, hash string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, hash)
	return err
}

// StoreChunk runs write, which puts the chunk on the nodes, then records it.
func (d *DB) StoreChunk(ctx context.Context, hash string, size int, write func() error) error {
	return pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error {
		if err := lockChunk(ctx, tx, hash); err != nil {
			return err
		}
		if err := write(); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO chunks (hash, size) VALUES ($1, $2)
			ON CONFLICT (hash) DO UPDATE SET last_touched = now()`, hash, size)
		return err
	})
}

// Commit makes a snapshot visible, all or nothing, after checking that every chunk is stored.
func (d *DB) Commit(ctx context.Context, source string, retain time.Duration, files []File) (Snapshot, error) {
	s := Snapshot{Source: source, FileCount: len(files)}
	hashes := []string{}
	for _, f := range files {
		s.TotalBytes += f.Size
		hashes = append(hashes, f.Chunks...)
	}
	slices.Sort(hashes)
	hashes = slices.Compact(hashes)

	err := pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error {
		have, err := touch(ctx, tx, hashes)
		if err != nil {
			return err
		}
		if len(have) != len(hashes) {
			return MissingChunksError{len(hashes) - len(have)}
		}
		// Compare with the latest clean snapshot for a sudden change, and with the oldest of the
		// last few for one spread thinly over many backups.
		rows, err := tx.Query(ctx, `SELECT files FROM (
				SELECT files, row_number() OVER (ORDER BY id DESC) AS newest, row_number() OVER (ORDER BY id) AS oldest
				FROM (SELECT id, files FROM snapshots WHERE source = $1 AND NOT suspicious ORDER BY id DESC LIMIT $2) recent
			) ends WHERE newest = 1 OR oldest = 1 ORDER BY newest`, source, lookBack)
		if err != nil {
			return err
		}
		baselines, err := pgx.CollectRows(rows, pgx.RowTo[[]detect.File])
		if err != nil {
			return err
		}
		for _, clean := range baselines {
			if s.Verdict = detect.Compare(clean, detectFiles(files)); s.Verdict.Suspicious {
				break
			}
		}
		if files == nil {
			files = []File{}
		}
		body, err := json.Marshal(files)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `
			INSERT INTO snapshots (source, retain_until, file_count, total_bytes, suspicious, verdict, files)
			VALUES ($1, now() + $2, $3, $4, $5, $6, $7) RETURNING id, created_at, retain_until`,
			source, retain, s.FileCount, s.TotalBytes, s.Verdict.Suspicious, s.Verdict, body).
			Scan(&s.ID, &s.CreatedAt, &s.RetainUntil)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO snapshot_chunks (snapshot_id, hash) SELECT $1, unnest($2::text[])`, s.ID, hashes)
		return err
	})
	return s, err
}

func detectFiles(files []File) []detect.File {
	out := make([]detect.File, len(files))
	for i, f := range files {
		out[i] = f.File
	}
	return out
}

const columns = `id, source, created_at, retain_until, file_count, total_bytes, verdict`

func scan(row pgx.Row, s *Snapshot, extra ...any) error {
	err := row.Scan(append([]any{&s.ID, &s.Source, &s.CreatedAt, &s.RetainUntil, &s.FileCount, &s.TotalBytes, &s.Verdict}, extra...)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// List returns snapshots without their file lists, newest first. An empty source means all.
func (d *DB) List(ctx context.Context, source string) ([]Snapshot, error) {
	rows, err := d.pool.Query(ctx, `SELECT `+columns+` FROM snapshots WHERE $1 = '' OR source = $1 ORDER BY id DESC LIMIT 1000`, source)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (s Snapshot, err error) {
		return s, scan(r, &s)
	})
	if out == nil {
		out = []Snapshot{}
	}
	return out, err
}

func (d *DB) Get(ctx context.Context, id int64) (s Snapshot, err error) {
	return s, scan(d.pool.QueryRow(ctx, `SELECT `+columns+`, files FROM snapshots WHERE id = $1`, id), &s, &s.Files)
}

// LatestClean is the newest snapshot that did not look encrypted: the one to restore after an attack.
func (d *DB) LatestClean(ctx context.Context, source string) (s Snapshot, err error) {
	return s, scan(d.pool.QueryRow(ctx, `SELECT `+columns+`, files FROM snapshots
		WHERE source = $1 AND NOT suspicious ORDER BY id DESC LIMIT 1`, source), &s, &s.Files)
}

func (d *DB) Delete(ctx context.Context, id int64) error {
	tag, err := d.pool.Exec(ctx, `DELETE FROM snapshots WHERE id = $1`, id)
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "SR001" {
		return fmt.Errorf("%w: %s", ErrLocked, pe.Message)
	}
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// Maintain runs fn if no other coordinator is doing maintenance.
func (d *DB) Maintain(ctx context.Context, fn func() error) error {
	return pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error {
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, lockMaintenance).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return ErrBusy
		}
		return fn()
	})
}

func (d *DB) Chunks(ctx context.Context) ([]string, error) {
	rows, err := d.pool.Query(ctx, `SELECT hash FROM chunks`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// CollectGarbage removes chunks that no snapshot uses and no backup has touched within grace.
// Each chunk's row is deleted and its lock held until remove returns, so a backup that wants the
// chunk again waits, finds it missing and uploads it.
func (d *DB) CollectGarbage(ctx context.Context, grace time.Duration, remove func(hash string)) (chunks int, bytes int64, err error) {
	const unused = `last_touched < now() - $1::interval
		AND NOT EXISTS (SELECT 1 FROM snapshot_chunks s WHERE s.hash = chunks.hash)`
	rows, err := d.pool.Query(ctx, `SELECT hash FROM chunks WHERE `+unused, grace)
	if err != nil {
		return 0, 0, err
	}
	candidates, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, 0, err
	}
	for _, h := range candidates {
		err := pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error {
			if err := lockChunk(ctx, tx, h); err != nil {
				return err
			}
			// Lock the row in a statement of its own. If a commit holds it, we wait here, and the
			// next statement then starts late enough to see the snapshot that commit created. In a
			// single DELETE, PostgreSQL would wait but still judge NOT EXISTS by the older view.
			if _, err := tx.Exec(ctx, `SELECT 1 FROM chunks WHERE hash = $1 FOR UPDATE`, h); err != nil {
				return err
			}
			var size int64
			err := tx.QueryRow(ctx, `DELETE FROM chunks WHERE `+unused+` AND hash = $2 RETURNING size`, grace, h).Scan(&size)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil // wanted again since we looked
			}
			if err != nil {
				return err
			}
			remove(h)
			chunks++
			bytes += size
			return nil
		})
		if err != nil {
			return chunks, bytes, err
		}
	}
	return chunks, bytes, nil
}

// PurgeOrphan calls remove if the chunk is still unknown, holding its lock meanwhile.
func (d *DB) PurgeOrphan(ctx context.Context, hash string, remove func()) error {
	return pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error {
		if err := lockChunk(ctx, tx, hash); err != nil {
			return err
		}
		var known bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM chunks WHERE hash = $1)`, hash).Scan(&known); err != nil {
			return err
		}
		if !known {
			remove()
		}
		return nil
	})
}

// Totals feeds the metrics: logical bytes across snapshots against unique bytes stored.
func (d *DB) Totals(ctx context.Context) (snapshots, chunks, logical, unique int64, err error) {
	err = d.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM snapshots), (SELECT count(*) FROM chunks),
		(SELECT coalesce(sum(total_bytes),0)::bigint FROM snapshots), (SELECT coalesce(sum(size),0)::bigint FROM chunks)`).
		Scan(&snapshots, &chunks, &logical, &unique)
	return
}
