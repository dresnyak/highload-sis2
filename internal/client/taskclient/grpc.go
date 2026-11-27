package taskclient

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

const ServiceConfig = `{
  "methodConfig": [{
    "name": [
      {"service": "tasktracker.v1.TaskService", "method": "GetTask"},
      {"service": "tasktracker.v1.TaskService", "method": "ListTasks"},
      {"service": "tasktracker.v1.TaskService", "method": "CreateTask"},
      {"service": "tasktracker.v1.TaskService", "method": "DeleteTask"}
    ],
    "retryPolicy": {
      "maxAttempts": 3,
      "initialBackoff": "0.02s",
      "maxBackoff": "0.2s",
      "backoffMultiplier": 2,
      "retryableStatusCodes": ["UNAVAILABLE"]
    }
  }]
}`

func Dial(addr string, counter *AttemptCounter) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		// MOCK: plaintext inside the docker network. In production: TLS / mTLS.
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(ServiceConfig),
	}
	if counter != nil {
		opts = append(opts, grpc.WithStatsHandler(counter))
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("grpc dial %s: %w", addr, err)
	}
	return conn, nil
}

func WithToken(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

type AttemptCounter struct {
	attempts atomic.Int64
}

func (c *AttemptCounter) Attempts() int64 { return c.attempts.Load() }

func (c *AttemptCounter) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (c *AttemptCounter) HandleRPC(_ context.Context, s stats.RPCStats) {

	if b, ok := s.(*stats.Begin); ok && b.IsClient() {
		c.attempts.Add(1)
	}
}

func (c *AttemptCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (c *AttemptCounter) HandleConn(context.Context, stats.ConnStats) {}
