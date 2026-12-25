// Command node is one storage node: chunks on local disk, served over gRPC.
package main

import (
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/cyberscout7/strongroom/internal/chunkstore"
	"github.com/cyberscout7/strongroom/internal/cluster"
	"github.com/cyberscout7/strongroom/internal/rpcauth"
	pb "github.com/cyberscout7/strongroom/proto"
	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		slog.Error("node stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	env := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}
	token := os.Getenv("NODE_TOKEN")
	if token == "" {
		slog.Error("NODE_TOKEN is required")
		os.Exit(2)
	}
	store, err := chunkstore.Open(env("DATA_DIR", "/data"))
	if err != nil {
		return err
	}
	lis, err := net.Listen("tcp", env("LISTEN", ":7070"))
	if err != nil {
		return err
	}
	srv := grpc.NewServer(append(rpcauth.ServerOptions(token), grpc.MaxRecvMsgSize(cluster.MaxMessage))...)
	pb.RegisterChunkStoreServer(srv, &chunkstore.Server{Store: store})

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
	go func() {
		<-stop
		srv.GracefulStop() // finish writes that are under way
	}()
	slog.Info("node listening", "addr", lis.Addr().String())
	return srv.Serve(lis)
}
