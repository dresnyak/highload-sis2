package relay

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"highload-sis2/internal/events"
)

type KafkaPublisher struct {
	cl    *kgo.Client
	topic string
}

func NewKafkaPublisher(cl *kgo.Client, topic string) *KafkaPublisher {
	return &KafkaPublisher{cl: cl, topic: topic}
}

func (p *KafkaPublisher) Publish(ctx context.Context, recs []Record) error {
	out := make([]*kgo.Record, len(recs))
	for i, rec := range recs {
		typ := "unknown"
		if ev, err := events.Decode(rec.Payload); err == nil {
			typ = events.TypeName(ev.GetType())
		}
		out[i] = &kgo.Record{
			Topic: p.topic,
			Key:   rec.Key,
			Value: rec.Payload,
			Headers: []kgo.RecordHeader{
				{Key: "event_type", Value: []byte(typ)},
				{Key: "schema", Value: []byte(events.SchemaName)},
			},
		}
	}
	if err := p.cl.ProduceSync(ctx, out...).FirstErr(); err != nil {
		return fmt.Errorf("produce %d records: %w", len(out), err)
	}
	return nil
}
