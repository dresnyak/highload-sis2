package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sony/gobreaker/v2"

	"highload-sis2/internal/metrics"
)

const (
	qTryLock    = `SELECT pg_try_advisory_lock($1)`
	qUnlock     = `SELECT pg_advisory_unlock($1)`
	qPing       = `SELECT 1`
	qFetchBatch = `SELECT id, message_key, payload FROM outbox ORDER BY id LIMIT $1`
	qDeleteIDs  = `DELETE FROM outbox WHERE id = ANY($1)`
	qBacklog    = `SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) FROM outbox`
)

const LockKey int64 = 0x7461736b72656c61

type Record struct {
	ID      int64
	Key     []byte
	Payload []byte
}

type Publisher interface {
	Publish(ctx context.Context, recs []Record) error
}

type Config struct {
	DSN            string
	BatchSize      int
	IdleWait       time.Duration
	StandbyWait    time.Duration
	PublishTimeout time.Duration
	BreakerTrip    uint32
	BreakerOpen    time.Duration
	BreakerMaxWait time.Duration
}

func DefaultConfig(dsn string) Config {
	return Config{
		DSN:            dsn,
		BatchSize:      500,
		IdleWait:       50 * time.Millisecond,
		StandbyWait:    time.Second,
		PublishTimeout: 5 * time.Second,
		BreakerTrip:    5,
		BreakerOpen:    2 * time.Second,
		BreakerMaxWait: 30 * time.Second,
	}
}

var (
	metricLeader = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "relay_is_leader", Help: "1 if this relay holds the outbox lock.",
	})
	metricBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "relay_publish_batch_size", Help: "Records per published batch.",
		Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500},
	})
	metricPublishDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "relay_publish_duration_seconds", Help: "Time to publish one batch to Kafka.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	})
	metricPublishErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "relay_publish_errors_total", Help: "Failed batch publications.",
	})
	metricPublished = promauto.NewCounter(prometheus.CounterOpts{
		Name: "relay_published_total", Help: "Records published and deleted from the outbox.",
	})
	metricOutboxRows = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_rows", Help: "Rows waiting in the outbox.",
	})
	metricOutboxAge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_oldest_age_seconds", Help: "Age of the oldest outbox row.",
	})
)

type Relay struct {
	cfg     Config
	pub     Publisher
	log     *slog.Logger
	breaker *gobreaker.CircuitBreaker[struct{}]
	openFor time.Duration
}

func New(cfg Config, pub Publisher, log *slog.Logger) *Relay {
	r := &Relay{cfg: cfg, pub: pub, log: log, openFor: cfg.BreakerOpen}
	r.breaker = gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        "kafka",
		MaxRequests: 1,
		Timeout:     cfg.BreakerOpen,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			return c.ConsecutiveFailures >= cfg.BreakerTrip
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			metrics.BreakerState.WithLabelValues(name).Set(float64(to))
			switch {
			case from == gobreaker.StateHalfOpen && to == gobreaker.StateOpen:
				r.openFor = min(r.openFor*2, cfg.BreakerMaxWait)
			case to == gobreaker.StateClosed:
				r.openFor = cfg.BreakerOpen
			}
			log.Warn("kafka breaker state changed", "from", from.String(), "to", to.String())
		},
	})
	metrics.BreakerState.WithLabelValues("kafka").Set(0)
	return r
}

func (r *Relay) BreakerState() gobreaker.State {
	return r.breaker.State()
}

func (r *Relay) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		conn, err := pgx.Connect(ctx, r.cfg.DSN)
		if err != nil {
			r.log.Warn("relay: connect failed", "err", err)
			sleep(ctx, r.cfg.StandbyWait)
			continue
		}
		var leader bool
		if err := conn.QueryRow(ctx, qTryLock, LockKey).Scan(&leader); err != nil {
			r.log.Warn("relay: lock query failed", "err", err)
		}
		if !leader {
			_ = conn.Close(context.Background())
			sleep(ctx, r.cfg.StandbyWait)
			continue
		}

		r.log.Info("relay: became leader")
		metricLeader.Set(1)
		err = r.lead(ctx, conn)
		metricLeader.Set(0)
		r.release(conn)
		if err != nil && ctx.Err() == nil {
			r.log.Warn("relay: lost leadership", "err", err)
		}
	}
	return nil
}

func (r *Relay) release(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = conn.Exec(ctx, qUnlock, LockKey)
	_ = conn.Close(ctx)
}

func (r *Relay) lead(ctx context.Context, conn *pgx.Conn) error {
	lastBacklog := time.Time{}
	for ctx.Err() == nil {
		work := context.WithoutCancel(ctx)
		if _, err := conn.Exec(work, qPing); err != nil {
			return fmt.Errorf("leader connection lost: %w", err)
		}
		if time.Since(lastBacklog) >= 5*time.Second {
			r.observeBacklog(work, conn)
			lastBacklog = time.Now()
		}

		recs, err := fetchBatch(work, conn, r.cfg.BatchSize)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			sleep(ctx, r.cfg.IdleWait)
			continue
		}

		if err := r.publish(work, recs); err != nil {
			metricPublishErrors.Inc()
			wait := r.cfg.IdleWait
			if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
				wait = r.openFor
			}
			r.log.Warn("relay: publish failed, batch stays in outbox", "err", err, "retry_in", wait)
			sleep(ctx, wait)
			continue
		}

		if err := deleteBatch(work, conn, recs); err != nil {
			return err
		}
		metricPublished.Add(float64(len(recs)))
	}
	return nil
}

func (r *Relay) publish(ctx context.Context, recs []Record) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	defer cancel()
	start := time.Now()
	_, err := r.breaker.Execute(func() (struct{}, error) {
		return struct{}{}, r.pub.Publish(ctx, recs)
	})
	if err == nil {
		metricBatchSize.Observe(float64(len(recs)))
		metricPublishDuration.Observe(time.Since(start).Seconds())
	}
	return err
}

func (r *Relay) observeBacklog(ctx context.Context, conn *pgx.Conn) {
	var rows int64
	var age float64
	if err := conn.QueryRow(ctx, qBacklog).Scan(&rows, &age); err == nil {
		metricOutboxRows.Set(float64(rows))
		metricOutboxAge.Set(age)
	}
}

func fetchBatch(ctx context.Context, conn *pgx.Conn, limit int) ([]Record, error) {
	rows, err := conn.Query(ctx, qFetchBatch, limit)
	if err != nil {
		return nil, fmt.Errorf("fetch outbox batch: %w", err)
	}
	recs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Record, error) {
		var rec Record
		err := row.Scan(&rec.ID, &rec.Key, &rec.Payload)
		return rec, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan outbox batch: %w", err)
	}
	return recs, nil
}

func deleteBatch(ctx context.Context, conn *pgx.Conn, recs []Record) error {
	ids := make([]int64, len(recs))
	for i, rec := range recs {
		ids[i] = rec.ID
	}
	if _, err := conn.Exec(ctx, qDeleteIDs, ids); err != nil {
		return fmt.Errorf("delete published outbox rows: %w", err)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
