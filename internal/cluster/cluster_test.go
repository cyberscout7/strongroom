package cluster

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/cyberscout7/strongroom/internal/chunkstore"
	"github.com/cyberscout7/strongroom/internal/rpcauth"
	pb "github.com/cyberscout7/strongroom/proto"
	"google.golang.org/grpc"
)

func serve(t *testing.T) string {
	t.Helper()
	store, err := chunkstore.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(rpcauth.ServerOptions("t")...)
	pb.RegisterChunkStoreServer(srv, &chunkstore.Server{Store: store})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// silentNode accepts connections and never answers, like the address of a machine that vanished.
func silentNode(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	return lis.Addr().String()
}

func TestSilentNodeCostsOneTimeoutNotOnePerChunk(t *testing.T) {
	c, err := Dial([]string{serve(t), serve(t), silentNode(t)}, 3, 2, "t")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	start := time.Now()
	for i := range 20 {
		b := []byte{byte(i)}
		if err := c.Put(ctx, chunkstore.Hash(b), b); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Get(ctx, chunkstore.Hash(b)); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d > callTimeout+2*time.Second {
		t.Errorf("20 chunks took %v", d)
	}
}

func TestSilentNodesAreStillTriedWhenAQuorumNeedsThem(t *testing.T) {
	c, err := Dial([]string{serve(t), serve(t), serve(t)}, 3, 2, "t")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, n := range c.names {
		c.silent.Store(n, time.Now().Add(time.Hour)) // all wrongly suspected
	}
	b := []byte("x")
	if err := c.Put(context.Background(), chunkstore.Hash(b), b); err != nil {
		t.Errorf("put: %v", err)
	}
	if got := c.Healthy(context.Background()); got != 3 || c.resting(c.names[0]) {
		t.Errorf("healthy = %d; answering should clear the suspicion", got)
	}
}

func TestDialRejectsImpossibleSettings(t *testing.T) {
	for _, c := range []struct {
		nodes            []string
		replicas, quorum int
	}{
		{[]string{"a:1"}, 2, 1}, {[]string{"a:1", "b:1"}, 2, 3}, {[]string{"a:1"}, 1, 0}, {[]string{"a:1", "a:1"}, 2, 1},
	} {
		if _, err := Dial(c.nodes, c.replicas, c.quorum, "t"); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}
