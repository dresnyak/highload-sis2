package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"highload-sis2/internal/events"
	"highload-sis2/internal/kafka"
	"highload-sis2/internal/metrics"
	"highload-sis2/internal/outbox/relay"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("outbox-relay stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	dsn := os.Getenv("RELAY_DATABASE_URL")
	if dsn == "" {
		return errors.New("RELAY_DATABASE_URL is not set")
	}
	brokers := kafka.Brokers(envOr("KAFKA_BROKERS", "localhost:9092"))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cl, err := kafka.NewClient(brokers, kafka.ProducerOpts()...)
	if err != nil {
		return err
	}
	defer cl.Close()

	admin := metrics.NewAdmin(envOr("ADMIN_ADDR", ":8081"), nil)
	admin.Start(log)

	rl := relay.New(relay.DefaultConfig(dsn), relay.NewKafkaPublisher(cl, events.Topic), log)
	log.Info("outbox-relay started", "brokers", brokers)
	err = rl.Run(ctx)

	flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = cl.Flush(flushCtx)
	_ = admin.Shutdown(flushCtx)
	log.Info("outbox-relay stopped")
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
