package auth

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"highload-sis2/internal/apperr"
)

func UnaryServerInterceptor(secret []byte) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		var header string
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if v := md.Get("authorization"); len(v) > 0 {
				header = v[0]
			}
		}
		ctx, err := Authenticate(ctx, secret, header)
		if err != nil {
			return nil, apperr.ToGRPC(err)
		}
		return next(ctx, req)
	}
}
