package task_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/apperr"
	"highload-sis2/internal/events"
	"highload-sis2/internal/model"
	taskrepo "highload-sis2/internal/repository/task"
	"highload-sis2/internal/testinfra"
)

func outboxEvents(t *testing.T, pool *pgxpool.Pool) []*taskv1.TaskEvent {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []*taskv1.TaskEvent
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			t.Fatal(err)
		}
		ev, err := events.Decode(b)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM `+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEveryRealChangeWritesOneEvent(t *testing.T) {
	pool := testinfra.Postgres(t)
	repo := taskrepo.NewRepo(pool, pool)
	ctx := context.Background()
	in := model.CreateInput{Title: "t", IdempotencyKey: uuid.NewString()}
	key := uuid.MustParse(in.IdempotencyKey)

	created, isNew, err := repo.Create(ctx, 7, key, in, in.RequestHash())
	if err != nil || !isNew {
		t.Fatalf("create: %v new=%v", err, isNew)
	}
	if _, isNew, err := repo.Create(ctx, 7, key, in, in.RequestHash()); err != nil || isNew {
		t.Fatalf("replay: %v new=%v", err, isNew)
	}

	status := model.StatusCompleted
	if _, err := repo.Update(ctx, 7, model.UpdateInput{ID: created.ID, ExpectedVersion: 1, Status: &status}); err != nil {
		t.Fatal(err)
	}
	_, err = repo.Update(ctx, 7, model.UpdateInput{ID: created.ID, ExpectedVersion: 1, Status: &status})
	if apperr.KindOf(err) != apperr.KindVersionConflict {
		t.Fatalf("stale update: %v", err)
	}

	for range 2 {
		if _, err := repo.SoftDelete(ctx, 7, created.ID); err != nil {
			t.Fatal(err)
		}
	}

	evs := outboxEvents(t, pool)
	want := []struct {
		typ     taskv1.EventType
		version int64
	}{
		{taskv1.EventType_EVENT_TYPE_CREATED, 1},
		{taskv1.EventType_EVENT_TYPE_UPDATED, 2},
		{taskv1.EventType_EVENT_TYPE_DELETED, 3},
	}
	if len(evs) != len(want) {
		t.Fatalf("outbox has %d events, want %d (replay, 412 and repeated delete must not add events)", len(evs), len(want))
	}
	for i, w := range want {
		if evs[i].GetType() != w.typ || evs[i].GetVersion() != w.version || evs[i].GetTaskId() != created.ID {
			t.Fatalf("event %d = %v v%d, want %v v%d", i, evs[i].GetType(), evs[i].GetVersion(), w.typ, w.version)
		}
	}
	if got := evs[1].GetChangedFields(); len(got) != 1 || got[0] != "status" {
		t.Fatalf("changed fields = %v, want [status]", got)
	}
}

func TestOutboxFailureRollsBackTask(t *testing.T) {
	pool := testinfra.Postgres(t)
	repo := taskrepo.NewRepo(pool, pool)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `
		CREATE FUNCTION fail_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'outbox is broken'; END $$;
		CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION fail_outbox();`)
	if err != nil {
		t.Fatal(err)
	}

	in := model.CreateInput{Title: "t", IdempotencyKey: uuid.NewString()}
	if _, _, err := repo.Create(ctx, 7, uuid.MustParse(in.IdempotencyKey), in, in.RequestHash()); err == nil {
		t.Fatal("create must fail when the outbox insert fails")
	}
	if n := count(t, pool, "tasks"); n != 0 {
		t.Fatalf("tasks has %d rows: the task was committed without its event", n)
	}
	if n := count(t, pool, "outbox"); n != 0 {
		t.Fatalf("outbox has %d rows", n)
	}
}
