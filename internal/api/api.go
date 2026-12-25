// Package api is the coordinator's HTTP interface.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/cyberscout7/strongroom/internal/chunker"
	"github.com/cyberscout7/strongroom/internal/chunkstore"
	"github.com/cyberscout7/strongroom/internal/cluster"
	"github.com/cyberscout7/strongroom/internal/meta"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	maxManifest  = 256 << 20
	maxRetention = 10 * 365 * 24 * time.Hour
	MaxBatch     = 10_000 // hashes per "missing" request
)

type Server struct {
	DB      *meta.DB
	Cluster *cluster.Cluster
	Token   string
	Grace   time.Duration // how long an unused chunk is kept before garbage collection

	requests   *prometheus.HistogramVec
	received   prometheus.Counter
	suspicious *prometheus.CounterVec
	repaired   prometheus.Counter
}

type MissingRequest struct {
	Hashes []string `json:"hashes"`
}
type MissingResponse struct {
	Missing []string `json:"missing"`
}
type CommitRequest struct {
	Source     string      `json:"source"`
	RetainDays int         `json:"retain_days"`
	Files      []meta.File `json:"files"`
}
type GCReport struct {
	Chunks int   `json:"chunks_removed"`
	Bytes  int64 `json:"bytes_removed"`
}

func (s *Server) Handler() http.Handler {
	reg := prometheus.NewRegistry()
	s.requests = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "strongroom_request_seconds", Help: "HTTP request time by route and status."}, []string{"route", "code"})
	s.received = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strongroom_received_bytes_total", Help: "Chunk bytes uploaded by clients."})
	s.suspicious = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "strongroom_suspicious_snapshots_total", Help: "Snapshots that look encrypted by ransomware."}, []string{"source"})
	s.repaired = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strongroom_repaired_copies_total", Help: "Replicas re-created by repair."})
	reg.MustRegister(s.requests, s.received, s.suspicious, s.repaired, &totals{s.DB, s.Cluster})

	mux := http.NewServeMux()
	handle := func(route string, h func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(route, s.auth(s.measured(route, h)))
	}
	handle("POST /v1/chunks/missing", s.missing)
	handle("PUT /v1/chunks/{hash}", s.putChunk)
	handle("GET /v1/chunks/{hash}", s.getChunk)
	handle("POST /v1/snapshots", s.commit)
	handle("GET /v1/snapshots", s.list)
	handle("GET /v1/snapshots/{id}", s.get)
	handle("DELETE /v1/snapshots/{id}", s.delete)
	handle("GET /v1/sources/{source}/latest-clean", s.latestClean)
	handle("POST /v1/admin/repair", s.repair)
	handle("POST /v1/admin/gc", s.gc)

	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.DB.Ping(ctx); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		if !s.Cluster.Writable(ctx) {
			http.Error(w, "too few storage nodes", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ready\n")
	})
	return mux
}

func (s *Server) auth(next http.Handler) http.Handler {
	want := []byte("Bearer " + s.Token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing or wrong token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

type badRequest string

func (b badRequest) Error() string { return string(b) }

func (s *Server) measured(route string, h func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		code := http.StatusOK
		if err := h(w, r); err != nil {
			var bad badRequest
			var tooBig *http.MaxBytesError
			var missing meta.MissingChunksError
			msg := err.Error()
			switch {
			case errors.As(err, &bad):
				code = http.StatusBadRequest
			case errors.As(err, &tooBig):
				code = http.StatusRequestEntityTooLarge
			case errors.Is(err, meta.ErrNotFound):
				code = http.StatusNotFound
			case errors.Is(err, meta.ErrLocked), errors.Is(err, meta.ErrBusy), errors.As(err, &missing):
				code = http.StatusConflict
			case errors.Is(err, cluster.ErrNoQuorum), errors.Is(err, cluster.ErrUnavailable):
				code = http.StatusServiceUnavailable
			default:
				slog.Error("request failed", "route", route, "err", err)
				code, msg = http.StatusInternalServerError, "internal error"
			}
			writeJSON(w, code, map[string]string{"error": msg})
		}
		s.requests.WithLabelValues(route, strconv.Itoa(code)).Observe(time.Since(start).Seconds())
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("response not fully sent", "err", err) // the status is already out
	}
	return nil
}

func readJSON(w http.ResponseWriter, r *http.Request, limit int64, v any) error {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(v)
	var tooBig *http.MaxBytesError
	if err != nil && !errors.As(err, &tooBig) {
		return badRequest("body is not valid JSON: " + err.Error())
	}
	return err
}

func (s *Server) missing(w http.ResponseWriter, r *http.Request) error {
	var req MissingRequest
	if err := readJSON(w, r, 1<<20, &req); err != nil {
		return err
	}
	if len(req.Hashes) > MaxBatch {
		return badRequest("too many hashes in one request")
	}
	m, err := s.DB.Missing(r.Context(), req.Hashes)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, MissingResponse{m})
}

func (s *Server) putChunk(w http.ResponseWriter, r *http.Request) error {
	hash := r.PathValue("hash")
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, chunker.MaxSize))
	if err != nil {
		return err
	}
	if len(b) == 0 || chunkstore.Hash(b) != hash {
		return badRequest("body does not match the hash in the URL")
	}
	// Do not let a client that disconnects abort the replica writes half way.
	ctx := context.WithoutCancel(r.Context())
	err = s.DB.StoreChunk(ctx, hash, len(b), func() error { return s.Cluster.Put(ctx, hash, b) })
	if err != nil {
		return err
	}
	s.received.Add(float64(len(b)))
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Server) getChunk(w http.ResponseWriter, r *http.Request) error {
	hash := r.PathValue("hash")
	if !chunkstore.ValidHash(hash) {
		return badRequest("not a SHA-256 hash")
	}
	b, err := s.Cluster.Get(r.Context(), hash)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(b) // a failed write means the client left
	return nil
}

func (s *Server) commit(w http.ResponseWriter, r *http.Request) error {
	var req CommitRequest
	if err := readJSON(w, r, maxManifest, &req); err != nil {
		return err
	}
	retain := time.Duration(req.RetainDays) * 24 * time.Hour
	if req.Source == "" {
		return badRequest("source is required")
	}
	if req.RetainDays < 0 || req.RetainDays > int(maxRetention/(24*time.Hour)) {
		return badRequest("retain_days must be between 0 and 3650")
	}
	snap, err := s.DB.Commit(r.Context(), req.Source, retain, req.Files)
	if err != nil {
		return err
	}
	if snap.Verdict.Suspicious {
		s.suspicious.WithLabelValues(snap.Source).Inc()
		slog.Warn("snapshot looks encrypted by ransomware", "snapshot", snap.ID, "source", snap.Source, "reason", snap.Verdict.Reason)
	}
	return writeJSON(w, http.StatusCreated, snap)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) error {
	l, err := s.DB.List(r.Context(), r.URL.Query().Get("source"))
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, l)
}

func snapshotID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return 0, badRequest("snapshot id must be a number")
	}
	return id, nil
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) error {
	id, err := snapshotID(r)
	if err != nil {
		return err
	}
	snap, err := s.DB.Get(r.Context(), id)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, snap)
}

func (s *Server) latestClean(w http.ResponseWriter, r *http.Request) error {
	snap, err := s.DB.LatestClean(r.Context(), r.PathValue("source"))
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, snap)
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) error {
	id, err := snapshotID(r)
	if err != nil {
		return err
	}
	if err := s.DB.Delete(r.Context(), id); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) repair(w http.ResponseWriter, r *http.Request) error {
	rep, err := s.Repair(r.Context())
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, rep)
}

func (s *Server) gc(w http.ResponseWriter, r *http.Request) error {
	rep, err := s.GC(r.Context())
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, rep)
}

// Repair brings every chunk back to full replication.
func (s *Server) Repair(ctx context.Context) (rep cluster.Report, err error) {
	err = s.DB.Maintain(ctx, func() error {
		wanted, err := s.DB.Chunks(ctx)
		if err != nil {
			return err
		}
		rep, err = s.Cluster.Repair(ctx, wanted, s.Grace, func(hash string, remove func()) error {
			return s.DB.PurgeOrphan(ctx, hash, remove)
		})
		s.repaired.Add(float64(rep.CopiesMade))
		return err
	})
	return rep, err
}

// GC removes chunks no snapshot uses.
func (s *Server) GC(ctx context.Context) (rep GCReport, err error) {
	err = s.DB.Maintain(ctx, func() error {
		rep.Chunks, rep.Bytes, err = s.DB.CollectGarbage(ctx, s.Grace, func(h string) { s.Cluster.Delete(ctx, h) })
		return err
	})
	return rep, err
}

// MaintainEvery repairs and collects garbage until ctx ends. It is safe on every coordinator:
// a database lock lets one run at a time.
func (s *Server) MaintainEvery(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if rep, err := s.Repair(ctx); err == nil {
			slog.Info("repair finished", "chunks", rep.Chunks, "copies_made", rep.CopiesMade, "lost", rep.Lost, "nodes_down", rep.NodesDown)
		} else if !errors.Is(err, meta.ErrBusy) {
			slog.Error("repair failed", "err", err)
		}
		if rep, err := s.GC(ctx); err == nil {
			slog.Info("gc finished", "chunks", rep.Chunks, "bytes", rep.Bytes)
		} else if !errors.Is(err, meta.ErrBusy) {
			slog.Error("gc failed", "err", err)
		}
	}
}

// totals reads the current state from the database each time Prometheus asks.
type totals struct {
	db *meta.DB
	cl *cluster.Cluster
}

var (
	descSnapshots = prometheus.NewDesc("strongroom_snapshots", "Snapshots kept.", nil, nil)
	descChunks    = prometheus.NewDesc("strongroom_chunks", "Unique chunks stored.", nil, nil)
	descLogical   = prometheus.NewDesc("strongroom_logical_bytes", "Bytes protected, before deduplication.", nil, nil)
	descUnique    = prometheus.NewDesc("strongroom_unique_bytes", "Bytes stored, before replication.", nil, nil)
	descNodes     = prometheus.NewDesc("strongroom_nodes_up", "Storage nodes that answer.", nil, nil)
)

func (t *totals) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descSnapshots, descChunks, descLogical, descUnique, descNodes} {
		ch <- d
	}
}

func (t *totals) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	gauge := func(d *prometheus.Desc, v int64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v))
	}
	gauge(descNodes, int64(t.cl.Healthy(ctx)))
	snaps, chunks, logical, unique, err := t.db.Totals(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(descSnapshots, err)
		return
	}
	gauge(descSnapshots, snaps)
	gauge(descChunks, chunks)
	gauge(descLogical, logical)
	gauge(descUnique, unique)
}
