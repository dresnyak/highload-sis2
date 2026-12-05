package resilience

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/go-redis/redis_rate/v10"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
	"golang.org/x/time/rate"
)

type RateConfig struct {
	PerSecond    int
	Burst        int
	RedisTimeout time.Duration
	MaxLocalKeys int
}

func DefaultRate() RateConfig {
	return RateConfig{PerSecond: 20, Burst: 40, RedisTimeout: 20 * time.Millisecond, MaxLocalKeys: 100_000}
}

var (
	metricRateRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ratelimit_rejected_total", Help: "Requests rejected by the per-user rate limiter.",
	}, []string{"backend"})
	metricRateFallback = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ratelimit_local_fallback_total", Help: "Decisions taken by the local limiter because Redis was unavailable.",
	})
)

type Decision struct {
	Allowed    bool
	RetryAfter time.Duration
}

type RateLimiter struct {
	cfg     RateConfig
	redis   *redis_rate.Limiter
	limit   redis_rate.Limit
	breaker *gobreaker.CircuitBreaker[struct{}]

	mu    sync.Mutex
	local map[int64]*rate.Limiter
}

func NewRateLimiter(cfg RateConfig, rdb *redis.Client, br *gobreaker.CircuitBreaker[struct{}]) *RateLimiter {
	rl := &RateLimiter{
		cfg:     cfg,
		limit:   redis_rate.Limit{Rate: cfg.PerSecond, Burst: cfg.Burst, Period: time.Second},
		breaker: br,
		local:   map[int64]*rate.Limiter{},
	}
	if rdb != nil {
		rl.redis = redis_rate.NewLimiter(rdb)
	}
	return rl
}

func (rl *RateLimiter) Allow(ctx context.Context, userID int64) Decision {
	if rl.redis != nil {
		if d, err := rl.allowRedis(ctx, userID); err == nil {
			if !d.Allowed {
				metricRateRejected.WithLabelValues("redis").Inc()
			}
			return d
		}
		metricRateFallback.Inc()
	}
	d := rl.allowLocal(userID)
	if !d.Allowed {
		metricRateRejected.WithLabelValues("local").Inc()
	}
	return d
}

func (rl *RateLimiter) allowRedis(ctx context.Context, userID int64) (Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, rl.cfg.RedisTimeout)
	defer cancel()
	var res *redis_rate.Result
	call := func() (struct{}, error) {
		var err error
		res, err = rl.redis.Allow(ctx, "rl:u:"+strconv.FormatInt(userID, 10), rl.limit)
		return struct{}{}, err
	}
	var err error
	if rl.breaker != nil {
		_, err = rl.breaker.Execute(call)
	} else {
		_, err = call()
	}
	if err != nil {
		return Decision{}, err
	}
	if res == nil {
		return Decision{}, errors.New("rate limiter: empty result")
	}
	return Decision{Allowed: res.Allowed > 0, RetryAfter: res.RetryAfter}, nil
}

func (rl *RateLimiter) allowLocal(userID int64) Decision {
	rl.mu.Lock()
	lim, ok := rl.local[userID]
	if !ok {
		if len(rl.local) >= rl.cfg.MaxLocalKeys {
			rl.local = map[int64]*rate.Limiter{}
		}
		lim = rate.NewLimiter(rate.Limit(rl.cfg.PerSecond), rl.cfg.Burst)
		rl.local[userID] = lim
	}
	rl.mu.Unlock()
	r := lim.Reserve()
	if delay := r.Delay(); delay > 0 {
		r.Cancel()
		return Decision{Allowed: false, RetryAfter: delay}
	}
	return Decision{Allowed: true}
}
