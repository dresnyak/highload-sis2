package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"highload-sis2/internal/events"
	"highload-sis2/internal/kafka"
)

func main() {
	brokers := flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:9092"), "comma-separated brokers")
	count := flag.Int("n", 1, "how many broken messages to write")
	flag.Parse()

	cl, err := kafka.NewClient(kafka.Brokers(*brokers), kafka.ProducerOpts()...)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range *count {
		rec := &kgo.Record{
			Topic: events.Topic,
			Key:   []byte("poison"),
			Value: []byte(fmt.Sprintf("poison message %d at %s", i, time.Now().Format(time.RFC3339Nano))),
		}
		if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
			fmt.Fprintln(os.Stderr, "produce:", err)
			os.Exit(1)
		}
		fmt.Printf("wrote poison message to %s partition %d offset %d\n", rec.Topic, rec.Partition, rec.Offset)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
