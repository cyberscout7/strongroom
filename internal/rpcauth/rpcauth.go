// Package rpcauth protects the storage nodes with a shared token: they accept deletes, so an
// open port would let anyone on the network destroy backups.
package rpcauth

import (
	"context"
	"crypto/subtle"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const key = "x-strongroom-token"

// Token is sent with every call a client makes.
type Token string

func (t Token) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{key: string(t)}, nil
}

// RequireTransportSecurity is false because nodes speak plaintext gRPC on a private network.
func (t Token) RequireTransportSecurity() bool { return false }

func check(ctx context.Context, token string) error {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get(key); len(v) == 1 && subtle.ConstantTimeCompare([]byte(v[0]), []byte(token)) == 1 {
		return nil
	}
	return status.Error(codes.Unauthenticated, "missing or wrong token")
}

func ServerOptions(token string) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			if err := check(ctx, token); err != nil {
				return nil, err
			}
			return h(ctx, req)
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if err := check(ss.Context(), token); err != nil {
				return err
			}
			return h(srv, ss)
		}),
	}
}
