package api_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cyberscout7/strongroom/internal/api"
	"github.com/cyberscout7/strongroom/internal/chunkstore"
	"github.com/cyberscout7/strongroom/internal/client"
	"github.com/cyberscout7/strongroom/internal/cluster"
	"github.com/cyberscout7/strongroom/internal/meta"
	"github.com/cyberscout7/strongroom/internal/rpcauth"
	pb "github.com/cyberscout7/strongroom/proto"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
)

// These tests run the real thing: PostgreSQL, three gRPC storage nodes and the HTTP API.
// Set TEST_DATABASE_URL to a PostgreSQL server whose user may create databases.

type node struct {
	addr, dir string
	srv       *grpc.Server
}

func (n *node) start(t *testing.T) {
	t.Helper()
	store, err := chunkstore.Open(n.dir)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", n.addr)
	if err != nil {
		t.Fatal(err)
	}
	n.addr = lis.Addr().String()
	n.srv = grpc.NewServer(append(rpcauth.ServerOptions("node-secret"), grpc.MaxRecvMsgSize(cluster.MaxMessage))...)
	pb.RegisterChunkStoreServer(n.srv, &chunkstore.Server{Store: store})
	go n.srv.Serve(lis)
}

func (n *node) stop() { n.srv.Stop() }

func (n *node) chunks(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(n.dir, "chunks", "*", "*"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

type env struct {
	*client.Client
	server *api.Server
	nodes  []*node
	sql    *pgx.Conn
	web    *httptest.Server
}

func setup(t *testing.T, grace time.Duration) *env {
	t.Helper()
	t.Parallel()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("strongroom_test_%d", rand.Int63())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		admin.Close(ctx)
	})
	cfg := admin.Config().Copy()
	url := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable&pool_max_conns=20", cfg.User, cfg.Password, cfg.Host, cfg.Port, name)

	e := &env{}
	var addrs []string
	for range 3 {
		n := &node{addr: "127.0.0.1:0", dir: t.TempDir()}
		n.start(t)
		t.Cleanup(n.stop)
		e.nodes = append(e.nodes, n)
		addrs = append(addrs, n.addr)
	}
	cl, err := cluster.Dial(addrs, 3, 2, "node-secret")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	db, err := meta.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if e.sql, err = pgx.Connect(ctx, url[:strings.Index(url, "&pool")]); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.sql.Close(ctx) })
	e.server = &api.Server{DB: db, Cluster: cl, Token: "api-secret", Grace: grace}
	e.web = httptest.NewServer(e.server.Handler())
	t.Cleanup(e.web.Close)
	e.Client = client.New(e.web.URL, "api-secret")
	return e
}

func write(t *testing.T, dir, name string, b []byte) {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o640); err != nil {
		t.Fatal(err)
	}
}

func random(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func sample(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	write(t, dir, "big.bin", random(1, 5<<20))
	write(t, dir, "empty", nil)
	write(t, dir, "a/b/deep.txt", []byte("hello"))
	write(t, dir, "copy.txt", []byte("hello"))
	return dir
}

func (e *env) backup(t *testing.T, dir string, days int) (meta.Snapshot, client.Stats) {
	t.Helper()
	s, st, err := e.Backup(context.Background(), dir, "laptop", days)
	if err != nil {
		t.Fatal(err)
	}
	return s, st
}

func (e *env) mustRestore(t *testing.T, id int64, want string) {
	t.Helper()
	ctx := context.Background()
	s, err := e.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	if err := e.Restore(ctx, s, out); err != nil {
		t.Fatalf("restore: %v", err)
	}
	same(t, want, out)
}

func same(t *testing.T, want, got string) {
	t.Helper()
	read := func(dir string) map[string]string {
		m := map[string]string{}
		err := filepath.Walk(dir, func(p string, fi os.FileInfo, err error) error {
			if err != nil || fi.IsDir() {
				return err
			}
			b, err := os.ReadFile(p)
			rel, _ := filepath.Rel(dir, p)
			m[rel] = fi.Mode().String() + chunkstore.Hash(b)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	w, g := read(want), read(got)
	if len(w) != len(g) {
		t.Errorf("%d files, want %d", len(g), len(w))
	}
	for p := range w {
		if w[p] != g[p] {
			t.Errorf("%s differs", p)
		}
	}
}

func statusOf(err error) int {
	var se *client.StatusError
	if errors.As(err, &se) {
		return se.Code
	}
	return 0
}

func TestBackupAndRestore(t *testing.T) {
	e := setup(t, time.Hour)
	dir := sample(t)
	s, st := e.backup(t, dir, 0)
	if s.FileCount != 4 || st.Uploaded != 5<<20+5 {
		t.Errorf("files %d, uploaded %d", s.FileCount, st.Uploaded)
	}
	e.mustRestore(t, s.ID, dir)
}

func TestSecondBackupSendsOnlyWhatChanged(t *testing.T) {
	e := setup(t, time.Hour)
	dir := sample(t)
	first, _ := e.backup(t, dir, 0)
	if _, st := e.backup(t, dir, 0); st.Uploaded != 0 {
		t.Errorf("unchanged backup uploaded %d bytes", st.Uploaded)
	}
	orig := t.TempDir()
	if err := os.CopyFS(orig, os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"big.bin", "empty", "a/b/deep.txt", "copy.txt"} {
		os.Chmod(filepath.Join(orig, p), 0o640)
	}
	write(t, dir, "big.bin", append([]byte("inserted at the front"), random(1, 5<<20)...))
	s, st := e.backup(t, dir, 0)
	if st.Uploaded == 0 || st.Uploaded > 2<<20 {
		t.Errorf("a small insert uploaded %d bytes", st.Uploaded)
	}
	e.mustRestore(t, s.ID, dir)
	e.mustRestore(t, first.ID, orig) // the old snapshot has not changed
}

func TestOneNodeDown(t *testing.T) {
	e := setup(t, time.Hour)
	dir := sample(t)
	before, _ := e.backup(t, dir, 0)
	e.nodes[0].stop()
	e.mustRestore(t, before.ID, dir)
	write(t, dir, "new.bin", random(9, 3<<20))
	during, _ := e.backup(t, dir, 0)
	e.mustRestore(t, during.ID, dir)

	// The node returns having missed writes. Repair fills the gap, then the others can fail.
	e.nodes[0].start(t)
	rep := repair(t, e)
	if rep.CopiesMade == 0 || rep.Lost != 0 || len(rep.NodesDown) != 0 {
		t.Errorf("repair: %+v", rep)
	}
	e.nodes[1].stop()
	e.nodes[2].stop()
	e.mustRestore(t, during.ID, dir)
}

// repair retries while gRPC is still backing off from a node that was just down.
func repair(t *testing.T, e *env) cluster.Report {
	t.Helper()
	made := 0
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		rep, err := e.server.Repair(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		made += rep.CopiesMade
		if len(rep.NodesDown) == 0 || time.Now().After(deadline) {
			rep.CopiesMade = made
			return rep
		}
	}
}

func TestTwoNodesDownRefusesWritesButStillReads(t *testing.T) {
	e := setup(t, time.Hour)
	dir := sample(t)
	s, _ := e.backup(t, dir, 0)
	e.nodes[0].stop()
	e.nodes[1].stop()
	e.mustRestore(t, s.ID, dir)
	write(t, dir, "new", []byte("new data"))
	if _, _, err := e.Backup(context.Background(), dir, "laptop", 0); statusOf(err) != http.StatusServiceUnavailable {
		t.Errorf("backup without a quorum: %v", err)
	}
	if l, err := e.Snapshots(context.Background(), ""); err != nil || len(l) != 1 {
		t.Errorf("a failed backup left a snapshot behind: %d, %v", len(l), err)
	}
	resp, err := http.Get(e.web.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("readyz = %d", resp.StatusCode)
	}
}

func TestDamagedReplicaIsReadAroundAndRepaired(t *testing.T) {
	e := setup(t, time.Hour)
	dir := sample(t)
	s, _ := e.backup(t, dir, 0)
	bad := e.nodes[0].chunks(t)
	for _, p := range bad {
		if err := os.WriteFile(p, []byte("rotten"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	e.mustRestore(t, s.ID, dir)
	if rep := repair(t, e); rep.CopiesMade != len(bad) || rep.Lost != 0 {
		t.Errorf("repair: %+v, want %d copies", rep, len(bad))
	}
	if rep := repair(t, e); rep.CopiesMade != 0 {
		t.Errorf("second repair still had work: %+v", rep)
	}
	e.nodes[1].stop()
	e.nodes[2].stop()
	e.mustRestore(t, s.ID, dir)
}

func TestChunkLostEverywhereIsReported(t *testing.T) {
	e := setup(t, time.Hour)
	dir := t.TempDir()
	write(t, dir, "f", []byte("gone soon"))
	s, _ := e.backup(t, dir, 0)
	for _, n := range e.nodes {
		os.Remove(n.chunks(t)[0])
	}
	if rep := repair(t, e); rep.Lost != 1 {
		t.Errorf("repair: %+v", rep)
	}
	full, err := e.Snapshot(context.Background(), s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Restore(context.Background(), full, t.TempDir()); err == nil {
		t.Error("restore claimed to succeed")
	}
}

func TestRetentionLock(t *testing.T) {
	e := setup(t, time.Hour)
	ctx := context.Background()
	s, _ := e.backup(t, sample(t), 7)
	if err := e.Delete(ctx, s.ID); statusOf(err) != http.StatusConflict {
		t.Errorf("delete through the API: %v", err)
	}
	// Even straight SQL is refused.
	for _, q := range []string{
		`DELETE FROM snapshots`,
		`UPDATE snapshots SET retain_until = now()`,
		`UPDATE snapshots SET files = '[]'`,
		`DELETE FROM chunks`,
	} {
		if _, err := e.sql.Exec(ctx, q); err == nil {
			t.Errorf("%s was allowed", q)
		}
	}
	if _, err := e.sql.Exec(ctx, `UPDATE snapshots SET retain_until = retain_until + interval '1 day'`); err != nil {
		t.Errorf("extending the lock: %v", err)
	}
}

func TestGarbageCollection(t *testing.T) {
	e := setup(t, 500*time.Millisecond)
	ctx := context.Background()
	dir := sample(t)
	old, _ := e.backup(t, dir, 0)
	os.Remove(filepath.Join(dir, "big.bin"))
	keep, _ := e.backup(t, dir, 0)
	if err := e.Delete(ctx, old.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	rep, err := e.server.GC(ctx)
	if err != nil || rep.Bytes != 5<<20 {
		t.Errorf("gc: %+v, %v", rep, err)
	}
	for i, n := range e.nodes {
		if got := len(n.chunks(t)); got != 1 {
			t.Errorf("node %d holds %d chunks, want 1", i, got)
		}
	}
	e.mustRestore(t, keep.ID, dir)
	if err := e.Delete(ctx, old.ID); statusOf(err) != http.StatusNotFound {
		t.Errorf("deleting twice: %v", err)
	}
}

func TestOrphanLeftByADownNodeIsPurged(t *testing.T) {
	e := setup(t, 500*time.Millisecond)
	ctx := context.Background()
	dir := t.TempDir()
	write(t, dir, "f", []byte("short-lived"))
	s, _ := e.backup(t, dir, 0)
	e.nodes[2].stop()
	if err := e.Delete(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if _, err := e.server.GC(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(e.nodes[2].chunks(t)); got != 1 {
		t.Fatalf("expected an orphan, found %d chunks", got)
	}
	time.Sleep(time.Second)
	e.nodes[2].start(t)
	repair(t, e)
	if got := len(e.nodes[2].chunks(t)); got != 0 {
		t.Errorf("%d orphans left", got)
	}
}

// Backups that keep dropping and re-adding the same data, while the collector runs with almost
// no grace, must never end in a committed snapshot that cannot be restored.
func TestBackupsRacingGarbageCollection(t *testing.T) {
	e := setup(t, time.Millisecond)
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	var collector, writers sync.WaitGroup
	removed := 0
	collector.Go(func() {
		for ctx.Err() == nil {
			rep, err := e.server.GC(ctx)
			if err != nil && ctx.Err() == nil {
				t.Errorf("gc: %v", err)
			}
			removed += rep.Chunks
		}
	})
	var mu sync.Mutex
	committed, refused := 0, 0
	for w := range 4 {
		writers.Go(func() {
			bg := context.Background()
			dir := t.TempDir()
			for i := 0; ctx.Err() == nil; i++ {
				for f := range 3 {
					write(t, dir, fmt.Sprint(f), random(int64((w+i+f)%5), 100<<10)) // shared by all writers
				}
				s, _, err := e.Backup(bg, dir, fmt.Sprint("w", w), 0)
				mu.Lock()
				if statusOf(err) == http.StatusConflict { // collected before commit, and said so
					refused++
					mu.Unlock()
					continue
				}
				committed++
				mu.Unlock()
				if err != nil {
					t.Errorf("backup: %v", err)
					return
				}
				full, err := e.Snapshot(bg, s.ID)
				if err != nil {
					t.Error(err)
					return
				}
				if err := e.Restore(bg, full, filepath.Join(t.TempDir(), "out")); err != nil {
					t.Errorf("committed snapshot %d cannot be restored: %v", s.ID, err)
				}
				if err := e.Delete(bg, s.ID); err != nil {
					t.Error(err)
				}
			}
		})
	}
	writers.Wait()
	collector.Wait()
	if committed == 0 || removed == 0 {
		t.Errorf("the race was not exercised: %d committed, %d refused, %d chunks collected", committed, refused, removed)
	}
	t.Logf("%d committed, %d refused, %d chunks collected", committed, refused, removed)
}

func TestRansomwareIsFlaggedAndLatestCleanSurvives(t *testing.T) {
	e := setup(t, time.Hour)
	ctx := context.Background()
	dir := t.TempDir()
	for i := range 40 {
		write(t, dir, fmt.Sprintf("doc%d.txt", i), []byte(strings.Repeat(fmt.Sprintf("invoice %d paid\n", i), 200)))
	}
	clean, _ := e.backup(t, dir, 7)
	for i := range 40 {
		write(t, dir, fmt.Sprintf("doc%d.txt", i), random(int64(i), 3000))
	}
	bad, _ := e.backup(t, dir, 7)
	if !bad.Verdict.Suspicious || bad.Verdict.Encrypted != 40 {
		t.Errorf("not flagged: %+v", bad.Verdict)
	}
	if again, _ := e.backup(t, dir, 7); !again.Verdict.Suspicious {
		t.Error("a second backup of encrypted files was taken as the new normal")
	}
	if got, err := e.LatestClean(ctx, "laptop"); err != nil || got.ID != clean.ID {
		t.Errorf("latest clean = %d, %v; want %d", got.ID, err, clean.ID)
	}
}

func TestSlowEncryptionAddsUp(t *testing.T) {
	e := setup(t, time.Hour)
	dir := t.TempDir()
	for i := range 40 {
		write(t, dir, fmt.Sprintf("doc%d.txt", i), []byte(strings.Repeat(fmt.Sprintf("invoice %d paid\n", i), 200)))
	}
	e.backup(t, dir, 0)
	// Four files per backup: each step alone is far under the bar of ten.
	for i := range 12 {
		write(t, dir, fmt.Sprintf("doc%d.txt", i), random(int64(i), 3000))
		if i%4 != 3 {
			continue
		}
		s, _ := e.backup(t, dir, 0)
		if want := i == 11; s.Verdict.Suspicious != want {
			t.Errorf("after %d files: %+v", i+1, s.Verdict)
		}
	}
}

func TestBadRequests(t *testing.T) {
	e := setup(t, time.Hour)
	hash := chunkstore.Hash([]byte("x"))
	cases := []struct {
		name, method, path, body, token string
		want                            int
	}{
		{"no token", "GET", "/v1/snapshots", "", "", 401},
		{"wrong token", "GET", "/v1/snapshots", "", "Bearer nope", 401},
		{"hash does not match", "PUT", "/v1/chunks/" + hash, "y", "ok", 400},
		{"chunk too large", "PUT", "/v1/chunks/" + hash, strings.Repeat("y", 1<<20+1), "ok", 413},
		{"bad hash", "GET", "/v1/chunks/..%2F..%2Fetc", "", "ok", 400},
		{"broken JSON", "POST", "/v1/snapshots", "{", "ok", 400},
		{"no source", "POST", "/v1/snapshots", "{}", "ok", 400},
		{"negative retention", "POST", "/v1/snapshots", `{"source":"s","retain_days":-1}`, "ok", 400},
		{"chunk never uploaded", "POST", "/v1/snapshots", `{"source":"s","files":[{"path":"f","chunks":["` + hash + `"]}]}`, "ok", 409},
		{"unknown snapshot", "GET", "/v1/snapshots/999", "", "ok", 404},
		{"id is not a number", "GET", "/v1/snapshots/x", "", "ok", 400},
		{"metrics are open", "GET", "/metrics", "", "", 200},
	}
	for _, c := range cases {
		req, err := http.NewRequest(c.method, e.web.URL+c.path, strings.NewReader(c.body))
		if err != nil {
			t.Fatal(err)
		}
		if c.token == "ok" {
			c.token = "Bearer api-secret"
		}
		req.Header.Set("Authorization", c.token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("%s: %d, want %d", c.name, resp.StatusCode, c.want)
		}
	}
}

func TestNodesRefuseCallersWithoutTheToken(t *testing.T) {
	e := setup(t, time.Hour)
	cl, err := cluster.Dial([]string{e.nodes[0].addr}, 1, 1, "wrong")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	b := []byte("x")
	if err := cl.Put(context.Background(), chunkstore.Hash(b), b); !errors.Is(err, cluster.ErrNoQuorum) {
		t.Errorf("put: %v", err)
	}
	if _, err := cl.Repair(context.Background(), nil, 0, nil); err != nil {
		t.Errorf("repair: %v", err)
	}
	if cl.Healthy(context.Background()) != 0 {
		t.Error("a node that refuses us was counted as healthy")
	}
}

func TestRestoreCannotEscapeItsDirectory(t *testing.T) {
	e := setup(t, time.Hour)
	parent := t.TempDir()
	for _, p := range []string{"../evil", "/etc/strongroom-evil", "a/../../evil"} {
		f := meta.File{Mode: 0o644, Chunks: []string{}}
		f.Path = p
		out := filepath.Join(parent, "out")
		if err := e.Restore(context.Background(), meta.Snapshot{Files: []meta.File{f}}, out); err == nil {
			t.Errorf("%q was restored", p)
		}
		if _, err := os.Stat(filepath.Join(parent, "evil")); err == nil {
			t.Errorf("%q escaped", p)
		}
		os.RemoveAll(out)
	}
	write(t, parent, "used/file", []byte("mine"))
	if err := e.Restore(context.Background(), meta.Snapshot{}, filepath.Join(parent, "used")); err == nil {
		t.Error("restored into a directory that is not empty")
	}
}
