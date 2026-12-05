package resilience

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func isRead(fullMethod string) bool {
	m := fullMethod[strings.LastIndex(fullMethod, "/")+1:]
	return strings.HasPrefix(m, "Get") || strings.HasPrefix(m, "List")
}

func BulkheadInterceptor(b *Bulkhead) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		release, ok := b.Acquire(!isRead(info.FullMethod))
		if !ok {
			_ = grpc.SetHeader(ctx, metadata.Pairs("retry-after", "1"))
			return nil, status.Error(codes.Unavailable, "server is busy")
		}
		defer release()
		return next(ctx, req)
	}
}

func RateLimitInterceptor(rl *RateLimiter, userID func(context.Context) (int64, bool)) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		id, ok := userID(ctx)
		if !ok {
			return next(ctx, req)
		}
		if d := rl.Allow(ctx, id); !d.Allowed {
			return nil, status.Error(codes.ResourceExhausted, "too many requests")
		}
		return next(ctx, req)
	}
}
