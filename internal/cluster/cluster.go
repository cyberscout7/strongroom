// Package cluster stores each chunk on several nodes and hides node failures from its callers.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/cyberscout7/strongroom/internal/chunkstore"
	"github.com/cyberscout7/strongroom/internal/placement"
	"github.com/cyberscout7/strongroom/internal/rpcauth"
	pb "github.com/cyberscout7/strongroom/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// MaxMessage leaves room for a 1 MiB chunk plus framing.
const MaxMessage = 2 << 20

const callTimeout = 5 * time.Second

// repairWorkers copy chunks at the same time: enough to keep disks busy, few enough to leave
// room for backups.
const repairWorkers = 8

var ErrNoQuorum = errors.New("not enough storage nodes accepted the chunk")
var ErrUnavailable = errors.New("no storage node returned a good copy of the chunk")

// A node that did not answer is left alone for this long. When a machine or pod vanishes its
// address often goes silent instead of refusing, and every call would wait out callTimeout.
const coolDown = 10 * time.Second

type Cluster struct {
	silent   sync.Map // node name -> time.Time until which it is left alone
	names    []string
	nodes    map[string]pb.ChunkStoreClient
	conns    []*grpc.ClientConn
	replicas int
	quorum   int
}

// Dial prepares connections to every node. Nodes may be down: gRPC connects when they return.
func Dial(addrs []string, replicas, quorum int, token string) (*Cluster, error) {
	if quorum < 1 || quorum > replicas || replicas > len(addrs) {
		return nil, fmt.Errorf("need 1 <= quorum (%d) <= replicas (%d) <= nodes (%d)", quorum, replicas, len(addrs))
	}
	c := &Cluster{names: addrs, nodes: map[string]pb.ChunkStoreClient{}, replicas: replicas, quorum: quorum}
	for _, a := range addrs {
		conn, err := grpc.NewClient(a,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithPerRPCCredentials(rpcauth.Token(token)),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessage)))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.nodes[a] = pb.NewChunkStoreClient(conn)
	}
	if len(c.nodes) != len(addrs) {
		c.Close()
		return nil, errors.New("the same node is listed twice")
	}
	return c, nil
}

func (c *Cluster) Close() {
	for _, conn := range c.conns {
		conn.Close()
	}
}

// note records how a call to a node went, for resting to use.
func (c *Cluster) note(node string, err error) {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		c.silent.Store(node, time.Now().Add(coolDown))
	case codes.Canceled: // our caller gave up, which says nothing about the node
	default:
		c.silent.Delete(node)
	}
}

func (c *Cluster) resting(node string) bool {
	until, ok := c.silent.Load(node)
	return ok && time.Now().Before(until.(time.Time))
}

func (c *Cluster) putOne(ctx context.Context, node, hash string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.nodes[node].Put(ctx, &pb.PutRequest{Hash: hash, Data: data})
	c.note(node, err)
	return err
}

// Put writes to all replicas at once and succeeds if a quorum has the chunk on disk. It waits for
// every replica to answer or time out, so nothing is still writing after the caller moves on.
func (c *Cluster) Put(ctx context.Context, hash string, data []byte) error {
	targets := placement.Rank(c.names, hash)[:c.replicas]
	// Skip nodes that went silent, as long as the others can still make a quorum. Repair gives
	// the skipped nodes their copies later.
	if awake := slices.DeleteFunc(slices.Clone(targets), c.resting); len(awake) >= c.quorum {
		targets = awake
	}
	errs := make(chan error, len(targets))
	for _, n := range targets {
		go func() {
			err := c.putOne(ctx, n, hash, data)
			if err != nil {
				slog.Warn("replica write failed", "node", n, "chunk", hash[:12], "err", err)
			}
			errs <- err
		}()
	}
	ok := 0
	for range targets {
		if <-errs == nil {
			ok++
		}
	}
	if ok < c.quorum {
		return fmt.Errorf("%w: %d of %d, need %d", ErrNoQuorum, ok, c.replicas, c.quorum)
	}
	return nil
}

// Get tries nodes in rank order until one returns a copy that matches its hash. Nodes past the
// first R are tried too, because a chunk may not have moved yet after the node list changed.
func (c *Cluster) Get(ctx context.Context, hash string) ([]byte, error) {
	nodes := placement.Rank(c.names, hash)
	awake := slices.DeleteFunc(slices.Clone(nodes), c.resting)
	asleep := slices.DeleteFunc(nodes, func(n string) bool { return !c.resting(n) })
	for _, n := range append(awake, asleep...) { // silent nodes last, but not never
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		r, err := c.nodes[n].Get(cctx, &pb.GetRequest{Hash: hash})
		c.note(n, err)
		cancel()
		if err == nil && chunkstore.Hash(r.Data) == hash {
			return r.Data, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		slog.Warn("replica read failed, trying the next", "node", n, "chunk", hash[:12], "code", status.Code(err))
	}
	return nil, ErrUnavailable
}

// Delete removes the chunk from every node. A node that is down keeps its copy as an orphan,
// which Repair removes later.
func (c *Cluster) Delete(ctx context.Context, hash string) {
	for _, n := range c.names {
		if !c.resting(n) {
			c.deleteOne(ctx, n, hash)
		}
	}
}

func (c *Cluster) deleteOne(ctx context.Context, node, hash string) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.nodes[node].Delete(ctx, &pb.DeleteRequest{Hash: hash})
	c.note(node, err)
	if err != nil {
		slog.Warn("delete left an orphan", "node", node, "chunk", hash[:12], "err", err)
	}
}

// Report says what a repair pass found and did.
type Report struct {
	Chunks        int      `json:"chunks"`
	NodesDown     []string `json:"nodes_down"`
	CopiesMade    int      `json:"copies_made"`
	CopiesFailed  int      `json:"copies_failed"`
	Lost          int      `json:"lost"` // no good copy on any node that answered
	OrphansPurged int      `json:"orphans_purged"`
}

// Repair re-reads every chunk on every reachable node, then copies each wanted chunk to any of
// its replicas that lack a good copy. Chunks nobody wants are passed to purge once they are older
// than grace; purge must re-check that they are unwanted before calling remove.
func (c *Cluster) Repair(ctx context.Context, wanted []string, grace time.Duration,
	purge func(hash string, remove func()) error) (Report, error) {
	rep := Report{Chunks: len(wanted), NodesDown: []string{}}
	type listing struct {
		node string
		held map[string]time.Time
		err  error
	}
	results := make(chan listing, len(c.names))
	for _, n := range c.names {
		go func() {
			held, err := c.list(ctx, n)
			results <- listing{n, held, err}
		}()
	}
	held := map[string]map[string]time.Time{}
	for range c.names {
		l := <-results
		if l.err != nil {
			slog.Warn("repair: node did not list its chunks", "node", l.node, "err", l.err)
			rep.NodesDown = append(rep.NodesDown, l.node)
			continue
		}
		held[l.node] = l.held
	}

	want := make(map[string]bool, len(wanted))
	todo := make(chan string)
	var mu sync.Mutex // guards rep
	var wg sync.WaitGroup
	for range repairWorkers {
		wg.Go(func() {
			for h := range todo {
				made, failed, lost := c.replicate(ctx, h, held)
				mu.Lock()
				rep.CopiesMade += made
				rep.CopiesFailed += failed
				if lost {
					rep.Lost++
				}
				mu.Unlock()
			}
		})
	}
	for _, h := range wanted {
		if ctx.Err() != nil {
			break
		}
		want[h] = true
		todo <- h
	}
	close(todo)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return rep, err
	}

	cutoff := time.Now().Add(-grace)
	for n, chunks := range held {
		for h, modified := range chunks {
			if want[h] || !modified.Before(cutoff) {
				continue
			}
			if err := purge(h, func() { c.deleteOne(ctx, n, h); rep.OrphansPurged++ }); err != nil {
				return rep, err
			}
		}
	}
	return rep, nil
}

// replicate copies one chunk to those of its replicas that are up but do not hold it.
func (c *Cluster) replicate(ctx context.Context, hash string, held map[string]map[string]time.Time) (made, failed int, lost bool) {
	var data []byte
	for _, n := range placement.Rank(c.names, hash)[:c.replicas] {
		nodeHeld, up := held[n]
		if _, ok := nodeHeld[hash]; ok || !up {
			continue
		}
		if data == nil {
			var err error
			if data, err = c.Get(ctx, hash); err != nil {
				slog.Error("repair: chunk has no good copy", "chunk", hash)
				return made, failed, true
			}
		}
		if err := c.putOne(ctx, n, hash, data); err != nil {
			failed++
			continue
		}
		made++
	}
	return made, failed, false
}

func (c *Cluster) list(ctx context.Context, node string) (map[string]time.Time, error) {
	stream, err := c.nodes[node].List(ctx, &pb.ListRequest{Verify: true})
	if err != nil {
		return nil, err
	}
	held := map[string]time.Time{}
	for {
		i, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			c.note(node, nil)
			return held, nil
		}
		if err != nil {
			return nil, err
		}
		held[i.Hash] = time.Unix(i.ModifiedUnix, 0)
	}
}

// Healthy counts the nodes that answer. A lookup for a chunk that cannot exist is the ping.
func (c *Cluster) Healthy(ctx context.Context) int {
	probe := chunkstore.Hash([]byte("strongroom health probe"))
	up := make(chan bool, len(c.names))
	for _, n := range c.names {
		go func() {
			cctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_, err := c.nodes[n].Get(cctx, &pb.GetRequest{Hash: probe})
			c.note(n, err)
			up <- status.Code(err) == codes.NotFound || err == nil
		}()
	}
	n := 0
	for range c.names {
		if <-up {
			n++
		}
	}
	return n
}

// Writable reports whether enough nodes are up that every chunk can reach its quorum.
func (c *Cluster) Writable(ctx context.Context) bool {
	down := len(c.names) - c.Healthy(ctx)
	return down <= c.replicas-c.quorum
}
