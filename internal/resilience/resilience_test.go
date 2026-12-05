package resilience

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func deadRedis() *redis.Client {
	return redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 50 * time.Millisecond, MaxRetries: -1})
}

func TestRateLimiterFailsOpenToLocalLimit(t *testing.T) {
	br := NewRedisBreaker(DefaultRedisBreaker(), quiet, nil)
	rl := NewRateLimiter(DefaultRate(), deadRedis(), br)
	ctx := context.Background()

	allowed := 0
	start := time.Now()
	for range 100 {
		if rl.Allow(ctx, 7).Allowed {
			allowed++
		}
	}
	refill := int(time.Since(start).Seconds()*float64(DefaultRate().PerSecond)) + 1
	if allowed < DefaultRate().Burst || allowed > DefaultRate().Burst+refill {
		t.Fatalf("allowed %d of 100 requests, want burst %d plus at most %d refilled", allowed, DefaultRate().Burst, refill)
	}
	if br.State() != gobreaker.StateOpen {
		t.Fatalf("breaker state %v, want open after repeated Redis failures", br.State())
	}
	if !rl.Allow(ctx, 8).Allowed {
		t.Fatal("another user must not be limited by user 7's budget")
	}
}

func TestBreakerIgnoresCacheMisses(t *testing.T) {
	br := NewRedisBreaker(DefaultRedisBreaker(), quiet, nil)
	for range 50 {
		_, _ = br.Execute(func() (struct{}, error) { return struct{}{}, redis.Nil })
	}
	if br.State() != gobreaker.StateClosed {
		t.Fatalf("cache misses opened the breaker: %v", br.State())
	}
}

func TestBulkheadRejectsWhenFull(t *testing.T) {
	b := NewBulkhead(2, 1)
	r1, ok1 := b.Acquire(false)
	r2, ok2 := b.Acquire(false)
	_, ok3 := b.Acquire(false)
	if !ok1 || !ok2 || ok3 {
		t.Fatalf("reads: got %v %v %v, want true true false", ok1, ok2, ok3)
	}
	w1, okw := b.Acquire(true)
	if !okw {
		t.Fatal("writes must have their own compartment")
	}
	r1()
	if _, ok := b.Acquire(false); !ok {
		t.Fatal("a released slot must be reusable")
	}
	r2()
	w1()
}
