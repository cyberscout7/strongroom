// Package client backs up and restores directories through a coordinator.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cyberscout7/strongroom/internal/api"
	"github.com/cyberscout7/strongroom/internal/chunker"
	"github.com/cyberscout7/strongroom/internal/chunkstore"
	"github.com/cyberscout7/strongroom/internal/detect"
	"github.com/cyberscout7/strongroom/internal/meta"
)

const (
	parallel  = 16
	batchSize = 64 // chunks per "which are missing" question: up to 64 MiB held in memory
	attempts  = 4
)

type Client struct {
	URL   string
	Token string
	HTTP  *http.Client
}

func New(baseURL, token string) *Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = parallel
	return &Client{URL: strings.TrimRight(baseURL, "/"), Token: token, HTTP: &http.Client{Transport: t, Timeout: 5 * time.Minute}}
}

// StatusError is an answer from the coordinator that is not a success.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string { return fmt.Sprintf("coordinator: %d: %s", e.Code, e.Message) }

// do sends a request, retrying when the coordinator is unreachable or overloaded. Every call
// retried here can safely be repeated; commit is the exception and passes tries = 1.
func (c *Client) do(ctx context.Context, tries int, method, p string, body []byte) ([]byte, error) {
	var last error
	for i := range tries {
		if i > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(200 * time.Millisecond << i):
			}
		}
		req, err := http.NewRequestWithContext(ctx, method, c.URL+p, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+c.Token)
		resp, err := c.HTTP.Do(req)
		if err != nil {
			last = err
			continue
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			last = err
			continue
		}
		if resp.StatusCode < 300 {
			return b, nil
		}
		var e struct{ Error string }
		json.Unmarshal(b, &e) // a proxy's error page is not JSON; the code still tells
		last = &StatusError{resp.StatusCode, e.Error}
		if resp.StatusCode < 500 {
			return nil, last
		}
	}
	return nil, last
}

func (c *Client) call(ctx context.Context, tries int, method, p string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	b, err := c.do(ctx, tries, method, p, body)
	if err != nil || out == nil {
		return err
	}
	return json.Unmarshal(b, out)
}

// Stats describes what a backup had to send.
type Stats struct {
	Files    int
	Skipped  int // links, sockets and other things that are not regular files
	Bytes    int64
	Uploaded int64
}

// Backup snapshots dir. Only chunks the store does not already have are sent.
func (c *Client) Backup(ctx context.Context, dir, source string, retainDays int) (meta.Snapshot, Stats, error) {
	var snap meta.Snapshot
	var st Stats
	req := api.CommitRequest{Source: source, RetainDays: retainDays, Files: []meta.File{}}
	up := &uploader{c: c, st: &st, batch: map[string][]byte{}, asked: map[string]bool{}}

	root, err := os.OpenRoot(dir)
	if err != nil {
		return snap, st, err
	}
	defer root.Close()
	err = fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			slog.Warn("skipped: not a regular file", "path", p)
			st.Skipped++
			return nil
		}
		f, err := root.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			return err
		}
		var m detect.Meter
		file := meta.File{Mode: uint32(fi.Mode().Perm()), Chunks: []string{}}
		err = chunker.Split(io.TeeReader(f, &m), func(b []byte) error {
			h := chunkstore.Hash(b)
			file.Chunks = append(file.Chunks, h)
			return up.add(ctx, h, b)
		})
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		file.File = m.File(p)
		st.Files++
		st.Bytes += file.Size
		req.Files = append(req.Files, file)
		return nil
	})
	if err == nil {
		err = up.flush(ctx)
	}
	if err != nil {
		return snap, st, err
	}
	err = c.call(ctx, 1, http.MethodPost, "/v1/snapshots", req, &snap)
	return snap, st, err
}

type uploader struct {
	c     *Client
	st    *Stats
	batch map[string][]byte
	asked map[string]bool // already handled in this backup
}

func (u *uploader) add(ctx context.Context, h string, b []byte) error {
	if u.asked[h] {
		return nil
	}
	u.asked[h] = true
	u.batch[h] = bytes.Clone(b)
	if len(u.batch) < batchSize {
		return nil
	}
	return u.flush(ctx)
}

func (u *uploader) flush(ctx context.Context) error {
	if len(u.batch) == 0 {
		return nil
	}
	var req api.MissingRequest
	for h := range u.batch {
		req.Hashes = append(req.Hashes, h)
	}
	var resp api.MissingResponse
	if err := u.c.call(ctx, attempts, http.MethodPost, "/v1/chunks/missing", req, &resp); err != nil {
		return err
	}
	err := each(ctx, resp.Missing, func(ctx context.Context, h string) error {
		_, err := u.c.do(ctx, attempts, http.MethodPut, "/v1/chunks/"+h, u.batch[h])
		return err
	})
	for _, h := range resp.Missing {
		u.st.Uploaded += int64(len(u.batch[h]))
	}
	clear(u.batch)
	return err
}

// each runs fn for every item, a few at a time, and stops at the first error.
func each[T any](ctx context.Context, items []T, fn func(context.Context, T) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	work := make(chan T)
	var wg sync.WaitGroup
	for range min(parallel, len(items)) {
		wg.Go(func() {
			for it := range work {
				if err := fn(ctx, it); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
feed:
	for _, it := range items {
		select {
		case work <- it:
		case <-ctx.Done():
			break feed
		}
	}
	close(work)
	wg.Wait()
	return context.Cause(ctx)
}

func (c *Client) Snapshots(ctx context.Context, source string) (l []meta.Snapshot, err error) {
	return l, c.call(ctx, attempts, http.MethodGet, "/v1/snapshots?source="+url.QueryEscape(source), nil, &l)
}

func (c *Client) Snapshot(ctx context.Context, id int64) (s meta.Snapshot, err error) {
	return s, c.call(ctx, attempts, http.MethodGet, fmt.Sprintf("/v1/snapshots/%d", id), nil, &s)
}

func (c *Client) LatestClean(ctx context.Context, source string) (s meta.Snapshot, err error) {
	return s, c.call(ctx, attempts, http.MethodGet, "/v1/sources/"+url.PathEscape(source)+"/latest-clean", nil, &s)
}

func (c *Client) Delete(ctx context.Context, id int64) error {
	return c.call(ctx, 1, http.MethodDelete, fmt.Sprintf("/v1/snapshots/%d", id), nil, nil)
}

func (c *Client) Repair(ctx context.Context) (out json.RawMessage, err error) {
	return out, c.call(ctx, 1, http.MethodPost, "/v1/admin/repair", nil, &out)
}

func (c *Client) GC(ctx context.Context) (out json.RawMessage, err error) {
	return out, c.call(ctx, 1, http.MethodPost, "/v1/admin/gc", nil, &out)
}

// Restore writes a snapshot into dir, which must be empty or absent, so it never overwrites
// anything. os.Root keeps every file inside dir even if a manifest names "../../etc/passwd".
func (c *Client) Restore(ctx context.Context, s meta.Snapshot, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if old, err := os.ReadDir(dir); err != nil {
		return err
	} else if len(old) > 0 {
		return errors.New("refusing to restore into a directory that is not empty: " + dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return each(ctx, s.Files, func(ctx context.Context, f meta.File) error {
		if err := c.restoreFile(ctx, root, f); err != nil {
			return fmt.Errorf("%s: %w", f.Path, err)
		}
		return nil
	})
}

func (c *Client) restoreFile(ctx context.Context, root *os.Root, f meta.File) (err error) {
	if d := path.Dir(f.Path); d != "." {
		if err := root.MkdirAll(filepath.FromSlash(d), 0o755); err != nil {
			return err
		}
	}
	out, err := root.OpenFile(filepath.FromSlash(f.Path), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := out.Close(); err == nil {
			err = cerr
		}
	}()
	var n int64
	for _, h := range f.Chunks {
		b, err := c.do(ctx, attempts, http.MethodGet, "/v1/chunks/"+h, nil)
		if err != nil {
			return err
		}
		if chunkstore.Hash(b) != h {
			return fmt.Errorf("chunk %s arrived damaged", h)
		}
		if _, err := out.Write(b); err != nil {
			return err
		}
		n += int64(len(b))
	}
	if n != f.Size {
		return fmt.Errorf("restored %d bytes, expected %d", n, f.Size)
	}
	return out.Chmod(fs.FileMode(f.Mode).Perm())
}
