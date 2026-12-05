package resilience

import (
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"

	"highload-sis2/internal/metrics"
)

type BreakerConfig struct {
	MinRequests  uint32
	FailureRatio float64
	Window       time.Duration
	OpenFor      time.Duration
	HalfOpenMax  uint32
}

func DefaultRedisBreaker() BreakerConfig {
	return BreakerConfig{
		MinRequests:  20,
		FailureRatio: 0.5,
		Window:       10 * time.Second,
		OpenFor:      5 * time.Second,
		HalfOpenMax:  5,
	}
}

func NewRedisBreaker(cfg BreakerConfig, log *slog.Logger, onClose func()) *gobreaker.CircuitBreaker[struct{}] {
	metrics.BreakerState.WithLabelValues("redis").Set(0)
	return gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        "redis",
		MaxRequests: cfg.HalfOpenMax,
		Interval:    cfg.Window,
		Timeout:     cfg.OpenFor,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			return c.Requests >= cfg.MinRequests &&
				float64(c.TotalFailures)/float64(c.Requests) >= cfg.FailureRatio
		},
		IsSuccessful: func(err error) bool {
			return err == nil || errors.Is(err, redis.Nil)
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			metrics.BreakerState.WithLabelValues(name).Set(float64(to))
			log.Warn("breaker state changed", "name", name, "from", from.String(), "to", to.String())
			if to == gobreaker.StateClosed && onClose != nil {
				go onClose()
			}
		},
	})
}
