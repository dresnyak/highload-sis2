package history

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const qVerify = `
WITH changed AS (
    SELECT id, version, created_at >= $1 AS created_after
    FROM tasks
    WHERE updated_at >= $1
), h AS (
    SELECT task_id, count(*) AS n, count(DISTINCT version) AS d, min(version) AS lo, max(version) AS hi
    FROM task_history
    WHERE occurred_at >= $1 AND task_id IN (SELECT id FROM changed)
    GROUP BY task_id
)
SELECT c.id, c.version, c.created_after,
       COALESCE(h.n, 0), COALESCE(h.d, 0), COALESCE(h.lo, 0), COALESCE(h.hi, 0)
FROM changed c LEFT JOIN h ON h.task_id = c.id`

const qOutboxLeft = `SELECT count(*) FROM outbox`

type Report struct {
	Since      time.Time
	Tasks      int
	Gaps       int64
	Duplicates int64
	OutboxRows int64
	Bad        []int64
}

func (r Report) OK() bool {
	return r.Gaps == 0 && r.Duplicates == 0 && r.OutboxRows == 0
}

func (r Report) String() string {
	status := "OK"
	if !r.OK() {
		status = "FAIL"
	}
	return fmt.Sprintf("since=%s tasks=%d gaps=%d duplicates=%d outbox_rows=%d result=%s",
		r.Since.UTC().Format(time.RFC3339), r.Tasks, r.Gaps, r.Duplicates, r.OutboxRows, status)
}

func Verify(ctx context.Context, pool *pgxpool.Pool, since time.Time) (Report, error) {
	rep := Report{Since: since}
	rows, err := pool.Query(ctx, qVerify, since)
	if err != nil {
		return rep, fmt.Errorf("verify query: %w", err)
	}
	type row struct {
		id, version            int64
		createdAfter           bool
		n, distinct, low, high int64
	}
	all, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		err := r.Scan(&x.id, &x.version, &x.createdAfter, &x.n, &x.distinct, &x.low, &x.high)
		return x, err
	})
	if err != nil {
		return rep, fmt.Errorf("verify scan: %w", err)
	}
	for _, x := range all {
		rep.Tasks++
		dups := x.n - x.distinct
		var gaps int64
		if x.distinct == 0 {
			gaps = 1
		} else {
			low := x.low
			if x.createdAfter {
				low = 1
			}
			gaps = (x.version - low + 1) - x.distinct
			if x.high > x.version {
				gaps += x.high - x.version
			}
		}
		if gaps > 0 || dups > 0 {
			rep.Bad = append(rep.Bad, x.id)
		}
		rep.Gaps += max(gaps, 0)
		rep.Duplicates += dups
	}
	if err := pool.QueryRow(ctx, qOutboxLeft).Scan(&rep.OutboxRows); err != nil {
		return rep, fmt.Errorf("count outbox: %w", err)
	}
	return rep, nil
}
