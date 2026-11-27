package task_test

import (
	"context"
	"testing"
	"time"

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
