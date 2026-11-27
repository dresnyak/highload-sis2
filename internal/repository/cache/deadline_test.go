package cache

import (
	"context"
	"testing"
	"time"
)

func TestRedisCtxTakesEarlierDeadline(t *testing.T) {
	long, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rctx, rcancel := redisCtx(long)
	defer rcancel()
	if d, _ := rctx.Deadline(); time.Until(d) > commandTimeout {
		t.Fatalf("redis deadline %v away, want at most %v", time.Until(d), commandTimeout)
	}

	short, cancel2 := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel2()
	want, _ := short.Deadline()
	rctx2, rcancel2 := redisCtx(short)
	defer rcancel2()
	if got, _ := rctx2.Deadline(); !got.Equal(want) {
		t.Fatalf("redis deadline %v, want the request deadline %v", got, want)
	}
}
