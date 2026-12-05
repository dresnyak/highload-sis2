package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"highload-sis2/internal/history"
	"highload-sis2/internal/kafka"
	"highload-sis2/internal/metrics"
	taskrepo "highload-sis2/internal/repository/task"
)

const (
	partitionsBack  = 1
	partitionsAhead = 7
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("history-consumer stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	dsn := os.Getenv("PRIMARY_DSN")
	if dsn == "" {
		return errors.New("PRIMARY_DSN is not set")
	}
	brokers := kafka.Brokers(envOr("KAFKA_BROKERS", "localhost:9092"))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := taskrepo.NewPool(ctx, dsn, 4)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := history.NewStore(pool)
	if err := store.EnsurePartitions(ctx, time.Now(), partitionsBack, partitionsAhead); err != nil {
		return err
	}
	go func() {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				if err := store.EnsurePartitions(ctx, now, partitionsBack, partitionsAhead); err != nil {
					log.Warn("ensure history partitions", "err", err)
				}
			}
		}
	}()

	consumer := history.New(history.DefaultConfig(), store, log)
	opts := append(history.GroupOpts(consumer), kafka.ProducerOpts()...)
	cl, err := kafka.NewClient(brokers, opts...)
	if err != nil {
		return err
	}
	consumer.Attach(cl)

	admin := metrics.NewAdmin(envOr("ADMIN_ADDR", ":8081"), pool.Ping)
	admin.Start(log)

	log.Info("history-consumer started", "brokers", brokers, "group", history.Group)
	err = consumer.Run(ctx)

	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if lerr := cl.LeaveGroupContext(closeCtx); lerr != nil {
		log.Warn("leave group", "err", lerr)
	}
	cl.Close()
	_ = admin.Shutdown(closeCtx)
	log.Info("history-consumer stopped")
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
