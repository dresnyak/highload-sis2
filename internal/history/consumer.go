package history

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/events"
)

const Group = "task-history"

type Config struct {
	MaxPollRecords   int
	PermanentRetries int
	BackoffStart     time.Duration
	BackoffMax       time.Duration
	LagInterval      time.Duration
}

func DefaultConfig() Config {
	return Config{
		MaxPollRecords:   500,
		PermanentRetries: 3,
		BackoffStart:     100 * time.Millisecond,
		BackoffMax:       30 * time.Second,
		LagInterval:      10 * time.Second,
	}
}

var (
	metricLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "event_e2e_latency_seconds",
		Help:    "Time from the task change (occurred_at) to its row in task_history.",
		Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	})
	metricRecords = promauto.NewCounter(prometheus.CounterOpts{
		Name: "consumer_records_total", Help: "Records processed.",
	})
	metricDuplicates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "consumer_duplicates_total", Help: "Events skipped because they were already recorded.",
	})
	metricDLQ = promauto.NewCounter(prometheus.CounterOpts{
		Name: "consumer_dlq_total", Help: "Records sent to the dead letter queue.",
	})
	metricBatch = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "consumer_batch_duration_seconds", Help: "Time to store one partition batch.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	})
	metricPaused = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "consumer_paused", Help: "1 while partitions are paused because of a transient error.",
	})
	metricLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "consumer_lag", Help: "Records between the committed and the end offset.",
	}, []string{"partition"})
)

type Consumer struct {
	cfg   Config
	cl    *kgo.Client
	store *Store
	log   *slog.Logger

	mu      sync.Mutex
	pending map[int32]*kgo.Record
}

func GroupOpts(c *Consumer) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(Group),
		kgo.ConsumeTopics(events.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, _ map[string][]int32) {
			c.commitPending(ctx)
		}),
	}
}

func New(cfg Config, store *Store, log *slog.Logger) *Consumer {
	return &Consumer{cfg: cfg, store: store, log: log, pending: map[int32]*kgo.Record{}}
}

func (c *Consumer) Attach(cl *kgo.Client) { c.cl = cl }

func (c *Consumer) Run(ctx context.Context) error {
	go c.reportLag(ctx)
	for {
		fetches := c.cl.PollRecords(ctx, c.cfg.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.cl.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			c.log.Warn("consumer: fetch error", "topic", topic, "partition", p, "err", err)
		})
		work := context.WithoutCancel(ctx)
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			c.processPartition(work, ctx, p)
		})
		c.commitPending(work)
		c.cl.AllowRebalance()
	}
}

func (c *Consumer) commitPending(ctx context.Context) {
	c.mu.Lock()
	recs := make([]*kgo.Record, 0, len(c.pending))
	for _, r := range c.pending {
		recs = append(recs, r)
	}
	c.pending = map[int32]*kgo.Record{}
	c.mu.Unlock()
	if len(recs) == 0 {
		return
	}
	if err := c.cl.CommitRecords(ctx, recs...); err != nil {
		c.log.Warn("consumer: commit failed, records will be redelivered", "err", err)
	}
}

func (c *Consumer) markDone(r *kgo.Record) {
	c.mu.Lock()
	c.pending[r.Partition] = r
	c.mu.Unlock()
}

type item struct {
	rec      *kgo.Record
	ev       *taskv1.TaskEvent
	attempts int
	reason   string
}

func (c *Consumer) processPartition(work, stop context.Context, p kgo.FetchTopicPartition) {
	items := make([]*item, 0, len(p.Records))
	for _, rec := range p.Records {
		it := &item{rec: rec}
		for it.attempts < c.cfg.PermanentRetries {
			it.attempts++
			ev, err := events.Decode(rec.Value)
			if err == nil {
				it.ev = ev
				break
			}
			it.reason = err.Error()
		}
		items = append(items, it)
	}

	for {
		valid := make([]*item, 0, len(items))
		for _, it := range items {
			if it.ev != nil {
				valid = append(valid, it)
			}
		}
		outcomes, err := c.storeWithRetry(work, stop, p.Topic, p.Partition, valid)
		if err != nil {
			return
		}
		retry := false
		for i, it := range valid {
			switch outcomes[i] {
			case Inserted:
				metricLatency.Observe(time.Since(it.ev.GetOccurredAt().AsTime()).Seconds())
				it.ev = nil
				it.reason = ""
			case Duplicate:
				metricDuplicates.Inc()
				it.ev = nil
				it.reason = ""
			case Failed:
				it.ev = nil
			case VersionConflict:
				it.attempts++
				it.reason = fmt.Sprintf("version %d of task %d is already recorded by another event", it.ev.GetVersion(), it.ev.GetTaskId())
				if it.attempts < c.cfg.PermanentRetries {
					retry = true
				} else {
					it.ev = nil
				}
			}
		}
		if !retry {
			break
		}
	}

	for _, it := range items {
		if it.reason != "" {
			if err := c.toDLQ(work, it); err != nil {
				c.log.Error("consumer: DLQ write failed, partition will be redelivered", "err", err)
				return
			}
		}
	}
	metricRecords.Add(float64(len(items)))
	c.markDone(p.Records[len(p.Records)-1])
}

func (c *Consumer) storeWithRetry(work, stop context.Context, topic string, partition int32, items []*item) ([]Outcome, error) {
	if len(items) == 0 {
		return nil, nil
	}
	evs := make([]*taskv1.TaskEvent, len(items))
	for i, it := range items {
		evs[i] = it.ev
	}
	backoff := c.cfg.BackoffStart
	paused := false
	defer func() {
		if paused {
			c.cl.ResumeFetchPartitions(map[string][]int32{topic: {partition}})
			metricPaused.Set(0)
		}
	}()
	for {
		start := time.Now()
		outcomes, err := c.store.InsertBatch(work, evs)
		if err == nil {
			metricBatch.Observe(time.Since(start).Seconds())
			return outcomes, nil
		}
		if IsPermanent(err) {
			return c.storeOneByOne(work, items)
		}
		if !paused {
			c.cl.PauseFetchPartitions(map[string][]int32{topic: {partition}})
			metricPaused.Set(1)
			paused = true
		}
		c.log.Warn("consumer: transient error, partition paused", "partition", partition, "err", err, "retry_in", backoff)
		select {
		case <-stop.Done():
			return nil, stop.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.cfg.BackoffMax)
	}
}

func (c *Consumer) storeOneByOne(ctx context.Context, items []*item) ([]Outcome, error) {
	out := make([]Outcome, len(items))
	for i, it := range items {
		res, err := c.store.InsertBatch(ctx, []*taskv1.TaskEvent{it.ev})
		switch {
		case err == nil:
			out[i] = res[0]
		case IsPermanent(err):
			it.attempts = c.cfg.PermanentRetries
			it.reason = err.Error()
			out[i] = Failed
		default:
			return nil, err
		}
	}
	return out, nil
}

func (c *Consumer) toDLQ(ctx context.Context, it *item) error {
	rec := &kgo.Record{
		Topic: events.DLQTopic,
		Key:   it.rec.Key,
		Value: it.rec.Value,
		Headers: append(append([]kgo.RecordHeader(nil), it.rec.Headers...),
			kgo.RecordHeader{Key: "dlq_reason", Value: []byte(it.reason)},
			kgo.RecordHeader{Key: "original_topic", Value: []byte(it.rec.Topic)},
			kgo.RecordHeader{Key: "original_partition", Value: []byte(strconv.Itoa(int(it.rec.Partition)))},
			kgo.RecordHeader{Key: "original_offset", Value: []byte(strconv.FormatInt(it.rec.Offset, 10))},
			kgo.RecordHeader{Key: "attempts", Value: []byte(strconv.Itoa(it.attempts))},
			kgo.RecordHeader{Key: "failed_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		),
	}
	if err := c.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("produce to DLQ: %w", err)
	}
	metricDLQ.Inc()
	c.log.Warn("consumer: record sent to DLQ", "partition", it.rec.Partition, "offset", it.rec.Offset, "reason", it.reason)
	return nil
}

func (c *Consumer) reportLag(ctx context.Context) {
	adm := kadm.NewClient(c.cl)
	t := time.NewTicker(c.cfg.LagInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		lags, err := adm.Lag(ctx, Group)
		if err != nil {
			continue
		}
		for _, g := range lags {
			for _, parts := range g.Lag {
				for p, l := range parts {
					if l.Err == nil {
						metricLag.WithLabelValues(strconv.Itoa(int(p))).Set(float64(l.Lag))
					}
				}
			}
		}
	}
}
