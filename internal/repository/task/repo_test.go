package task_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"highload-sis2/internal/model"
	taskrepo "highload-sis2/internal/repository/task"
	"highload-sis2/internal/testinfra"
)

func TestDeadlineKeepsConnection(t *testing.T) {
	pool := testinfra.Postgres(t)
	created := pool.Stat().NewConnsCount()

	for range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		start := time.Now()
		_, err := pool.Exec(ctx, `SELECT pg_sleep(5)`)
		cancel()
		if err == nil {
			t.Fatal("query past the deadline must fail")
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("canceled query took %v: the server did not stop it", d)
		}
	}
	if _, err := pool.Exec(context.Background(), `SELECT 1`); err != nil {
		t.Fatalf("pool is not usable after canceled queries: %v", err)
	}
	if got := pool.Stat().NewConnsCount() - created; got != 0 {
		t.Fatalf("%d new connections after canceled queries, want 0", got)
	}
}

func TestCanceledWriteKeepsConnection(t *testing.T) {
	pool := testinfra.Postgres(t)
	repo := taskrepo.NewRepo(pool, pool)
	bg := context.Background()
	if _, err := pool.Exec(bg, `SELECT 1`); err != nil {
		t.Fatal(err)
	}
	created := pool.Stat().NewConnsCount()

	lock, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(bg, `LOCK TABLE tasks IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		ctx, cancel := context.WithTimeout(bg, 30*time.Millisecond)
		in := model.CreateInput{Title: "t", IdempotencyKey: uuid.NewString()}
		_, _, err := repo.Create(ctx, 1, uuid.MustParse(in.IdempotencyKey), in, in.RequestHash())
		cancel()
		if err == nil {
			t.Fatal("create must fail while the table is locked")
		}
	}
	if err := lock.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(bg, `SELECT 1`); err != nil {
		t.Fatalf("pool is not usable after canceled transactions: %v", err)
	}
	if got := pool.Stat().NewConnsCount() - created; got > 1 {
		t.Fatalf("%d new connections after canceled transactions, want at most 1 (the lock holder)", got)
	}
}
