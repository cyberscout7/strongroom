// Command coordinator serves the HTTP API and looks after the storage nodes.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cyberscout7/strongroom/internal/api"
	"github.com/cyberscout7/strongroom/internal/cluster"
	"github.com/cyberscout7/strongroom/internal/meta"
)

func main() {
	if err := run(); err != nil {
		slog.Error("coordinator stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var bad []error
	env := func(k, def string) string {
		v := os.Getenv(k)
		if v == "" {
			v = def
		}
		if v == "" {
			bad = append(bad, fmt.Errorf("%s is required", k))
		}
		return v
	}
	number := func(k, def string) int {
		n, err := strconv.Atoi(env(k, def))
		if err != nil {
			bad = append(bad, fmt.Errorf("%s: %w", k, err))
		}
		return n
	}
	duration := func(k, def string) time.Duration {
		d, err := time.ParseDuration(env(k, def))
		if err != nil || d <= 0 {
			bad = append(bad, fmt.Errorf("%s must be a positive duration", k))
		}
		return d
	}
	var (
		listen    = env("LISTEN", ":8080")
		dbURL     = env("DATABASE_URL", "")
		apiToken  = env("API_TOKEN", "")
		nodeToken = env("NODE_TOKEN", "")
		nodes     = strings.Split(env("NODES", ""), ",")
		replicas  = number("REPLICAS", "3")
		quorum    = number("WRITE_QUORUM", "2")
		grace     = duration("GC_GRACE", "24h")
		maintain  = duration("MAINTENANCE_INTERVAL", "10m")
	)
	if err := errors.Join(bad...); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	cl, err := cluster.Dial(nodes, replicas, quorum, nodeToken)
	if err != nil {
		return err
	}
	defer cl.Close()
	db, err := meta.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer db.Close()

	s := &api.Server{DB: db, Cluster: cl, Token: apiToken, Grace: grace}
	srv := &http.Server{Addr: listen, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go s.MaintainEvery(ctx, maintain)

	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	slog.Info("coordinator listening", "addr", listen, "nodes", nodes, "replicas", replicas, "quorum", quorum)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}
