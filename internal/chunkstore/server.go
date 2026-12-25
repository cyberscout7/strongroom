package chunkstore

import (
	"context"
	"errors"

	pb "github.com/cyberscout7/strongroom/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server exposes a Store over gRPC.
type Server struct {
	pb.UnimplementedChunkStoreServer
	Store *Store
}

func (s *Server) Put(_ context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	return &pb.PutResponse{}, toStatus(s.Store.Put(r.Hash, r.Data))
}

func (s *Server) Get(_ context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	b, err := s.Store.Get(r.Hash)
	return &pb.GetResponse{Data: b}, toStatus(err)
}

func (s *Server) Delete(_ context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	return &pb.DeleteResponse{}, toStatus(s.Store.Delete(r.Hash))
}

func (s *Server) List(r *pb.ListRequest, out grpc.ServerStreamingServer[pb.ChunkInfo]) error {
	return toStatus(s.Store.List(r.Verify, func(i Info) error {
		return out.Send(&pb.ChunkInfo{Hash: i.Hash, Size: i.Size, ModifiedUnix: i.Modified.Unix()})
	}))
}

func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ErrCorrupt):
		return status.Error(codes.DataLoss, err.Error())
	case errors.Is(err, ErrBadHash):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
