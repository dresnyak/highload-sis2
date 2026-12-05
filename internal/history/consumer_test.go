package history

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/events"
	"highload-sis2/internal/kafka"
	"highload-sis2/internal/testinfra"
)

type env struct {
	pool   *pgxpool.Pool
	broker string
	prod   *kgo.Client
}

func setup(t *testing.T) env {
	t.Helper()
	pool := testinfra.Postgres(t)
	broker := testinfra.Kafka(t)
	testinfra.CreateTopics(t, broker, map[string]int32{events.Topic: 3, events.DLQTopic: 1})
	if err := NewStore(pool).EnsurePartitions(context.Background(), time.Now(), 1, 1); err != nil {
		t.Fatal(err)
	}
	prod, err := kafka.NewClient([]string{broker}, kafka.ProducerOpts()...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	return env{pool: pool, broker: broker, prod: prod}
}

func (e env) start(t *testing.T) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.BackoffMax = 200 * time.Millisecond
	c := New(cfg, NewStore(e.pool), slog.New(slog.NewTextHandler(io.Discard, nil)))
	opts := append(GroupOpts(c), kafka.ProducerOpts()...)
	opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	cl, err := kafka.NewClient([]string{e.broker}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	c.Attach(cl)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done; cl.Close() })
}

func (e env) send(t *testing.T, key string, value []byte) {
	t.Helper()
	rec := &kgo.Record{Topic: events.Topic, Key: []byte(key), Value: value}
	if err := e.prod.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func event(t *testing.T, taskID, version int64) (*taskv1.TaskEvent, []byte) {
	t.Helper()
	ev := &taskv1.TaskEvent{
		EventId:    uuid.Must(uuid.NewV7()).String(),
		Type:       taskv1.EventType_EVENT_TYPE_UPDATED,
		UserId:     42,
		TaskId:     taskID,
		Version:    version,
		OccurredAt: timestamppb.Now(),
	}
	b, err := proto.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return ev, b
}

func historyRows(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM task_history`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func dlqRecords(t *testing.T, broker string, want int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(events.DLQTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out []*kgo.Record
	for len(out) < want {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("DLQ has %d records, want %d", len(out), want)
		}
		out = append(out, f.Records()...)
	}
	return out
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func TestDuplicateEventIsStoredOnce(t *testing.T) {
	e := setup(t)
	before := testutil.ToFloat64(metricDuplicates)
	_, b := event(t, 1, 1)
	e.send(t, "42", b)
	e.send(t, "42", b)
	_, next := event(t, 1, 2)
	e.send(t, "42", next)
	e.start(t)

	waitFor(t, "two history rows", func() bool { return historyRows(t, e.pool) == 2 })
	waitFor(t, "duplicate counted", func() bool { return testutil.ToFloat64(metricDuplicates)-before == 1 })
}

func TestPoisonMessageGoesToDLQ(t *testing.T) {
	e := setup(t)
	e.send(t, "42", []byte("definitely not protobuf"))
	_, good := event(t, 2, 1)
	e.send(t, "42", good)
	e.start(t)

	waitFor(t, "the good event after the poison one", func() bool { return historyRows(t, e.pool) == 1 })
	recs := dlqRecords(t, e.broker, 1)
	r := recs[0]
	if string(r.Value) != "definitely not protobuf" || header(r, "original_topic") != events.Topic ||
		header(r, "attempts") != "3" || header(r, "dlq_reason") == "" || header(r, "original_offset") == "" {
		t.Fatalf("unexpected DLQ record: value=%q headers=%v", r.Value, r.Headers)
	}
}

func TestVersionConflictGoesToDLQ(t *testing.T) {
	e := setup(t)
	_, first := event(t, 3, 1)
	_, other := event(t, 3, 1)
	e.send(t, "42", first)
	e.send(t, "42", other)
	e.start(t)

	recs := dlqRecords(t, e.broker, 1)
	if historyRows(t, e.pool) != 1 || header(recs[0], "dlq_reason") == "" {
		t.Fatalf("want one stored version and one DLQ record, got %d rows", historyRows(t, e.pool))
	}
}

func TestTransientDatabaseErrorIsRetriedNotDLQed(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	lock, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(ctx, `LOCK TABLE task_history IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	dlqBefore := testutil.ToFloat64(metricDLQ)

	_, b := event(t, 4, 1)
	e.send(t, "42", b)
	e.start(t)
	waitFor(t, "partition paused", func() bool { return testutil.ToFloat64(metricPaused) == 1 })

	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "event stored after the database recovers", func() bool { return historyRows(t, e.pool) == 1 })
	if got := testutil.ToFloat64(metricDLQ) - dlqBefore; got != 0 {
		t.Fatalf("%v records went to the DLQ because of a transient error", got)
	}
}
