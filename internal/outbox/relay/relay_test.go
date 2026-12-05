package relay_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sony/gobreaker/v2"
	"github.com/twmb/franz-go/pkg/kgo"

	"highload-sis2/internal/events"
	"highload-sis2/internal/kafka"
	"highload-sis2/internal/model"
	"highload-sis2/internal/outbox/relay"
	taskrepo "highload-sis2/internal/repository/task"
	"highload-sis2/internal/testinfra"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type fakePublisher struct {
	mu      sync.Mutex
	got     []relay.Record
	failing bool
	calls   int
}

func (f *fakePublisher) Publish(_ context.Context, recs []relay.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failing {
		return errors.New("broker is down")
	}
	f.got = append(f.got, recs...)
	return nil
}

func (f *fakePublisher) published() []relay.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]relay.Record(nil), f.got...)
}

func (f *fakePublisher) setFailing(v bool) {
	f.mu.Lock()
	f.failing = v
	f.mu.Unlock()
}

func testConfig(dsn string) relay.Config {
	cfg := relay.DefaultConfig(dsn)
	cfg.StandbyWait = 100 * time.Millisecond
	cfg.BreakerOpen = 200 * time.Millisecond
	cfg.BreakerMaxWait = 400 * time.Millisecond
	return cfg
}

func createTasks(t *testing.T, pool *pgxpool.Pool, user int64, n int) {
	t.Helper()
	repo := taskrepo.NewRepo(pool, pool)
	for range n {
		in := model.CreateInput{Title: "t", IdempotencyKey: uuid.NewString()}
		if _, _, err := repo.Create(context.Background(), user, uuid.MustParse(in.IdempotencyKey), in, in.RequestHash()); err != nil {
			t.Fatal(err)
		}
	}
}

func outboxRows(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func startRelay(t *testing.T, cfg relay.Config, pub relay.Publisher) (*relay.Relay, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rl := relay.New(cfg, pub, quiet)
	done := make(chan struct{})
	go func() { _ = rl.Run(ctx); close(done) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return rl, stop
}

func TestRelayPublishesInOrderAndDeletes(t *testing.T) {
	pool := testinfra.Postgres(t)
	createTasks(t, pool, 1, 30)
	createTasks(t, pool, 2, 30)
	pub := &fakePublisher{}
	startRelay(t, testConfig(pool.Config().ConnString()), pub)

	waitFor(t, "outbox drained", func() bool { return outboxRows(t, pool) == 0 })
	got := pub.published()
	if len(got) != 60 {
		t.Fatalf("published %d records, want 60", len(got))
	}
	for i := 1; i < len(got); i++ {
		if got[i].ID <= got[i-1].ID {
			t.Fatalf("records out of outbox order at %d: %d after %d", i, got[i].ID, got[i-1].ID)
		}
	}
}

func TestOnlyOneRelayPublishesAndStandbyTakesOver(t *testing.T) {
	pool := testinfra.Postgres(t)
	cfg := testConfig(pool.Config().ConnString())
	first, second := &fakePublisher{}, &fakePublisher{}
	_, stopFirst := startRelay(t, cfg, first)
	waitFor(t, "first relay takes the lock", func() bool {
		createTasks(t, pool, 1, 1)
		return len(first.published()) > 0
	})
	startRelay(t, cfg, second)

	createTasks(t, pool, 1, 20)
	waitFor(t, "outbox drained", func() bool { return outboxRows(t, pool) == 0 })
	if n := len(second.published()); n != 0 {
		t.Fatalf("standby published %d records while the leader was alive", n)
	}

	stopFirst()
	createTasks(t, pool, 1, 10)
	waitFor(t, "standby publishes after the leader stops", func() bool {
		return outboxRows(t, pool) == 0 && len(second.published()) >= 10
	})
}

func TestRelayKeepsRowsWhileKafkaIsDown(t *testing.T) {
	pool := testinfra.Postgres(t)
	pub := &fakePublisher{failing: true}
	relay, _ := startRelay(t, testConfig(pool.Config().ConnString()), pub)
	createTasks(t, pool, 1, 25)

	waitFor(t, "breaker opens", func() bool { return relay.BreakerState() == gobreaker.StateOpen })
	if n := outboxRows(t, pool); n != 25 {
		t.Fatalf("outbox has %d rows while Kafka is down, want 25", n)
	}

	pub.setFailing(false)
	waitFor(t, "backlog published after recovery", func() bool { return outboxRows(t, pool) == 0 })
	if n := len(pub.published()); n != 25 {
		t.Fatalf("published %d records after recovery, want 25", n)
	}
	waitFor(t, "breaker closes", func() bool { return relay.BreakerState() == gobreaker.StateClosed })
}

func TestRelayKeepsPerUserOrderInKafka(t *testing.T) {
	pool := testinfra.Postgres(t)
	broker := testinfra.Kafka(t)
	testinfra.CreateTopics(t, broker, map[string]int32{events.Topic: 12})

	for range 5 {
		createTasks(t, pool, 1, 10)
		createTasks(t, pool, 2, 10)
	}
	cl, err := kafka.NewClient([]string{broker}, kafka.ProducerOpts()...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	startRelay(t, testConfig(pool.Config().ConnString()), relay.NewKafkaPublisher(cl, events.Topic))
	waitFor(t, "outbox drained", func() bool { return outboxRows(t, pool) == 0 })

	consumer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(events.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	lastTask := map[string]int64{}
	partitionOf := map[string]int32{}
	received := 0
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for received < 100 {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("received %d of 100 events", received)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			received++
			ev, err := events.Decode(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			key := string(r.Key)
			if p, ok := partitionOf[key]; ok && p != r.Partition {
				t.Fatalf("user %s split across partitions %d and %d", key, p, r.Partition)
			}
			partitionOf[key] = r.Partition
			if ev.GetTaskId() <= lastTask[key] {
				t.Fatalf("user %s: task %d after %d, order broken", key, ev.GetTaskId(), lastTask[key])
			}
			lastTask[key] = ev.GetTaskId()
		})
	}
}
