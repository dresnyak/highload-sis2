package history

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/events"
	"highload-sis2/internal/model"
	taskrepo "highload-sis2/internal/repository/task"
	"highload-sis2/internal/testinfra"
)

func TestVerifyFindsGapsAndDuplicates(t *testing.T) {
	pool := testinfra.Postgres(t)
	ctx := context.Background()
	store := NewStore(pool)
	if err := store.EnsurePartitions(ctx, time.Now(), 1, 1); err != nil {
		t.Fatal(err)
	}
	since := time.Now().Add(-time.Minute)
	repo := taskrepo.NewRepo(pool, pool)

	var ids []int64
	for range 3 {
		in := model.CreateInput{Title: "t", IdempotencyKey: uuid.NewString()}
		task, _, err := repo.Create(ctx, 9, uuid.MustParse(in.IdempotencyKey), in, in.RequestHash())
		if err != nil {
			t.Fatal(err)
		}
		status := model.StatusInProgress
		if _, err := repo.Update(ctx, 9, model.UpdateInput{ID: task.ID, ExpectedVersion: 1, Status: &status}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}

	rows, err := pool.Query(ctx, `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var evs []*taskv1.TaskEvent
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			t.Fatal(err)
		}
		ev, err := events.Decode(b)
		if err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}
	rows.Close()
	if _, err := store.InsertBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM outbox`); err != nil {
		t.Fatal(err)
	}

	rep, err := Verify(ctx, pool, since)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() || rep.Tasks != 3 {
		t.Fatalf("clean history must verify: %s", rep)
	}

	if _, err := pool.Exec(ctx, `DELETE FROM task_history WHERE task_id = $1 AND version = 1`, ids[0]); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO task_history (event_id, task_id, user_id, version, event_type, occurred_at)
		SELECT $2, task_id, user_id, version, event_type, occurred_at + interval '1 millisecond'
		FROM task_history WHERE task_id = $1 AND version = 2`, ids[1], uuid.Must(uuid.NewV7()))
	if err != nil {
		t.Fatal(err)
	}

	rep, err = Verify(ctx, pool, since)
	if err != nil {
		t.Fatal(err)
	}
	if rep.OK() || rep.Gaps != 1 || rep.Duplicates != 1 || len(rep.Bad) != 2 {
		t.Fatalf("want 1 gap and 1 duplicate, got %s bad=%v", rep, rep.Bad)
	}
}
