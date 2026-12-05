package history

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/events"
)

const qInsert = `
INSERT INTO task_history (event_id, task_id, user_id, version, event_type, changed_fields, status, priority, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT DO NOTHING
RETURNING event_id`

const qSameEvent = `
SELECT EXISTS (SELECT 1 FROM task_history WHERE event_id = $1 AND occurred_at = $2)`

const qCreatePartition = `
CREATE TABLE IF NOT EXISTS %s PARTITION OF task_history FOR VALUES FROM ('%s') TO ('%s')`

type Outcome int

const (
	Inserted Outcome = iota
	Duplicate
	VersionConflict
	Failed
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) InsertBatch(ctx context.Context, evs []*taskv1.TaskEvent) ([]Outcome, error) {
	out := make([]Outcome, len(evs))
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, ev := range evs {
			batch.Queue(qInsert, ev.GetEventId(), ev.GetTaskId(), ev.GetUserId(), ev.GetVersion(),
				events.TypeName(ev.GetType()), changed(ev), status(ev), priority(ev), ev.GetOccurredAt().AsTime())
		}
		results := tx.SendBatch(ctx, batch)
		var notInserted []int
		for i := range evs {
			var id string
			err := results.QueryRow().Scan(&id)
			switch {
			case err == nil:
				out[i] = Inserted
			case errors.Is(err, pgx.ErrNoRows):
				notInserted = append(notInserted, i)
			default:
				_ = results.Close()
				return fmt.Errorf("insert history row: %w", err)
			}
		}
		if err := results.Close(); err != nil {
			return fmt.Errorf("insert history batch: %w", err)
		}
		for _, i := range notInserted {
			var same bool
			if err := tx.QueryRow(ctx, qSameEvent, evs[i].GetEventId(), evs[i].GetOccurredAt().AsTime()).Scan(&same); err != nil {
				return fmt.Errorf("classify skipped history row: %w", err)
			}
			out[i] = VersionConflict
			if same {
				out[i] = Duplicate
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func IsPermanent(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		class := pgErr.Code[:2]
		return class == "22" || class == "23"
	}
	return false
}

func (s *Store) EnsurePartitions(ctx context.Context, now time.Time, back, ahead int) error {
	day := now.UTC().Truncate(24 * time.Hour)
	for d := -back; d <= ahead; d++ {
		from := day.AddDate(0, 0, d)
		to := from.AddDate(0, 0, 1)
		name := "task_history_" + from.Format("20060102")
		sql := fmt.Sprintf(qCreatePartition, name, from.Format(time.RFC3339), to.Format(time.RFC3339))
		if _, err := s.pool.Exec(ctx, sql); err != nil {
			return fmt.Errorf("create partition %s: %w", name, err)
		}
	}
	return nil
}

func changed(ev *taskv1.TaskEvent) []string {
	if f := ev.GetChangedFields(); f != nil {
		return f
	}
	return []string{}
}

func status(ev *taskv1.TaskEvent) *string {
	if ev.GetSnapshot() == nil {
		return nil
	}
	var s string
	switch ev.GetSnapshot().GetStatus() {
	case taskv1.TaskStatus_TASK_STATUS_PLANNED:
		s = "planned"
	case taskv1.TaskStatus_TASK_STATUS_IN_PROGRESS:
		s = "in_progress"
	case taskv1.TaskStatus_TASK_STATUS_COMPLETED:
		s = "completed"
	default:
		return nil
	}
	return &s
}

func priority(ev *taskv1.TaskEvent) *int16 {
	if ev.GetSnapshot() == nil {
		return nil
	}
	p := int16(ev.GetSnapshot().GetPriority())
	return &p
}
