package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"highload-sis2/internal/model"
	"highload-sis2/migrations"
)

var indexes = []struct{ name, ddl string }{
	{"uq_tasks_idem", `CREATE UNIQUE INDEX uq_tasks_idem ON tasks (user_id, client_request_id)`},
	{"idx_tasks_user_priority", `CREATE INDEX idx_tasks_user_priority ON tasks (user_id, priority DESC, id DESC) WHERE deleted_at IS NULL`},
	{"idx_tasks_user_created", `CREATE INDEX idx_tasks_user_created ON tasks (user_id, created_at DESC, id DESC) WHERE deleted_at IS NULL`},
}

const (
	qTruncate      = `TRUNCATE tasks RESTART IDENTITY`
	qDropIndex     = `DROP INDEX IF EXISTS `
	qVacuumAnalyze = `VACUUM ANALYZE tasks`
	qVerifyIDs     = `SELECT min(id), max(id), count(*) FROM tasks`
	qTableSize     = `SELECT pg_size_pretty(pg_total_relation_size('tasks'))`
)

var copyColumns = []string{"user_id", "title", "description", "status", "priority",
	"client_request_id", "request_hash", "created_at", "updated_at"}

const lorem = "Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor " +
	"incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam, quis nostrud exercitation " +
	"ullamco laboris nisi ut aliquip ex ea commodo consequat. Duis aute irure dolor in reprehenderit in " +
	"voluptate velit esse cillum dolore eu fugiat nulla pariatur."

func main() {
	users := flag.Int("users", 1_000_000, "number of users (NFR-3: only the default counts)")
	per := flag.Int("tasks-per-user", 10, "tasks per user (only the default counts)")
	flag.Parse()

	dsn := os.Getenv("PRIMARY_DSN")
	if dsn == "" {
		dsn = "postgres://tasks:tasks@localhost:55432/tasks?sslmode=disable"
	}
	if err := run(context.Background(), dsn, *users, *per); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, dsn string, users, per int) error {
	if err := migrations.Up(ctx, dsn); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}

	cfg.RuntimeParams["statement_timeout"] = "0"
	cfg.RuntimeParams["synchronous_commit"] = "off"
	cfg.RuntimeParams["maintenance_work_mem"] = "512MB"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close(ctx)

	start := time.Now()
	step := func(name string, f func() error) error {
		t := time.Now()
		if err := f(); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		log.Printf("%-16s %v", name, time.Since(t).Round(time.Millisecond))
		return nil
	}

	exec := func(sql string) func() error {
		return func() error { _, err := conn.Exec(ctx, sql); return err }
	}
	if err := step("truncate", exec(qTruncate)); err != nil {
		return err
	}
	for _, ix := range indexes {
		if err := step("drop "+ix.name, exec(qDropIndex+ix.name)); err != nil {
			return err
		}
	}

	var copied int64
	if err := step("copy", func() error {
		copied, err = conn.CopyFrom(ctx, pgx.Identifier{"tasks"}, copyColumns, newRows(users, per))
		return err
	}); err != nil {
		return err
	}

	for _, ix := range indexes {
		if err := step("create "+ix.name, exec(ix.ddl)); err != nil {
			return err
		}
	}

	if err := step("vacuum analyze", exec(qVacuumAnalyze)); err != nil {
		return err
	}

	var minID, maxID, count int64
	if err := conn.QueryRow(ctx, qVerifyIDs).Scan(&minID, &maxID, &count); err != nil {
		return fmt.Errorf("verify: %w", err)
	}
	want := int64(users) * int64(per)
	if count != want || minID != 1 || maxID != want {
		return fmt.Errorf("ids are not deterministic: count=%d min=%d max=%d, want 1..%d", count, minID, maxID, want)
	}
	var size string
	if err := conn.QueryRow(ctx, qTableSize).Scan(&size); err != nil {
		return fmt.Errorf("table size: %w", err)
	}
	fmt.Printf("seeded %d tasks for %d users in %v, table with indexes: %s\n",
		copied, users, time.Since(start).Round(time.Second), size)
	fmt.Printf("task ids of user u: (u-1)*%d+1 .. u*%d\n", per, per)
	return nil
}

type rows struct {
	users, per int
	u, i       int
	rnd        *rand.Rand
	now        time.Time
	row        []any
}

func newRows(users, per int) *rows {

	return &rows{users: users, per: per, u: 1, i: 0,
		rnd: rand.New(rand.NewPCG(1, 2)), now: time.Now()}
}

func (r *rows) Next() bool {
	r.i++
	if r.i > r.per {
		r.i = 1
		r.u++
	}
	if r.u > r.users {
		return false
	}
	in := model.CreateInput{
		Title:    fmt.Sprintf("Task %d of user %d", r.i, r.u),
		Priority: int32(r.rnd.IntN(4)),
	}
	if r.rnd.IntN(2) == 0 {
		in.Description = strings.Repeat(lorem, 2)[:260]
	}

	created := r.now.Add(-time.Duration(r.rnd.Int64N(int64(180 * 24 * time.Hour))))
	r.row = []any{int64(r.u), in.Title, in.Description, status(r.rnd.IntN(10)), in.Priority,
		uuid.New(), in.RequestHash(), created, created}
	return true
}

func status(n int) string {
	switch {
	case n < 5:
		return string(model.StatusPlanned)
	case n < 8:
		return string(model.StatusInProgress)
	default:
		return string(model.StatusCompleted)
	}
}

func (r *rows) Values() ([]any, error) { return r.row, nil }
func (r *rows) Err() error             { return nil }
