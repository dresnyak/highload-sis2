package task

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgxpool"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/apperr"
	"highload-sis2/internal/events"
	"highload-sis2/internal/model"
	"highload-sis2/internal/outbox"
)

const (
	statementTimeout = 80 * time.Millisecond
	cancelGrace      = time.Second
)

func NewPool(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = strconv.Itoa(int(statementTimeout.Milliseconds()))
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}

	cfg.MinConns = cfg.MaxConns / 2
	cfg.ConnConfig.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.CancelRequestContextWatcherHandler{Conn: c, DeadlineDelay: cancelGrace}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}

type Repo struct {
	primary *pgxpool.Pool

	replica *pgxpool.Pool
}

func NewRepo(primary, replica *pgxpool.Pool) *Repo {
	return &Repo{primary: primary, replica: replica}
}

func scanTask(row pgx.Row) (model.Task, error) {
	var t model.Task
	var status string
	err := row.Scan(&t.ID, &t.UserID, &t.Title, &t.Description,
		&status, &t.Priority, &t.Version, &t.CreatedAt, &t.UpdatedAt)
	t.Status = model.Status(status)
	return t, err
}

func checkDeadline(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("skip query: %w", err)
	}
	return nil
}

func (r *Repo) pool(fromPrimary bool) *pgxpool.Pool {
	if fromPrimary {
		return r.primary
	}
	return r.replica
}

func (r *Repo) Create(ctx context.Context, userID int64, key uuid.UUID, in model.CreateInput, reqHash []byte) (model.Task, bool, error) {
	if err := checkDeadline(ctx); err != nil {
		return model.Task{}, false, err
	}
	var t model.Task
	created := false
	err := pgx.BeginFunc(ctx, r.primary, func(tx pgx.Tx) error {
		var err error
		t, err = scanTask(tx.QueryRow(ctx, qCreate, userID, in.Title, in.Description, in.Priority, key, reqHash))
		if err == nil {
			created = true
			return writeEvent(ctx, tx, taskv1.EventType_EVENT_TYPE_CREATED, t, nil)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("insert task: %w", err)
		}
		var storedHash []byte
		var status string
		err = tx.QueryRow(ctx, qGetByIdempotencyKey, userID, key).
			Scan(&t.ID, &t.UserID, &t.Title, &t.Description,
				&status, &t.Priority, &t.Version, &t.CreatedAt, &t.UpdatedAt, &storedHash)
		if err != nil {
			return fmt.Errorf("select task by idempotency key: %w", err)
		}
		t.Status = model.Status(status)
		if string(storedHash) != string(reqHash) {
			return apperr.New(apperr.KindIdempotencyMismatch,
				"idempotency key was already used with a different request body")
		}
		return nil
	})
	if err != nil {
		return model.Task{}, false, err
	}
	return t, created, nil
}

func writeEvent(ctx context.Context, tx pgx.Tx, typ taskv1.EventType, t model.Task, changed []string) error {
	ev, err := events.New(typ, t, changed)
	if err != nil {
		return err
	}
	return outbox.Insert(ctx, tx, ev)
}

func changedFields(in model.UpdateInput) []string {
	var fields []string
	if in.Title != nil {
		fields = append(fields, "title")
	}
	if in.Description != nil {
		fields = append(fields, "description")
	}
	if in.Status != nil {
		fields = append(fields, "status")
	}
	if in.Priority != nil {
		fields = append(fields, "priority")
	}
	return fields
}

func (r *Repo) Get(ctx context.Context, fromPrimary bool, userID, id int64) (model.Task, error) {
	if err := checkDeadline(ctx); err != nil {
		return model.Task{}, err
	}
	t, err := scanTask(r.pool(fromPrimary).QueryRow(ctx, qGet, userID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Task{}, apperr.New(apperr.KindNotFound, "task %d not found", id)
	}
	if err != nil {
		return model.Task{}, fmt.Errorf("get task: %w", err)
	}
	return t, nil
}

func (r *Repo) Update(ctx context.Context, userID int64, in model.UpdateInput) (model.Task, error) {
	if err := checkDeadline(ctx); err != nil {
		return model.Task{}, err
	}
	var status *string
	if in.Status != nil {
		s := string(*in.Status)
		status = &s
	}

	var t model.Task
	err := pgx.BeginFunc(ctx, r.primary, func(tx pgx.Tx) error {
		var err error
		t, err = scanTask(tx.QueryRow(ctx, qUpdate,
			userID, in.ID, in.ExpectedVersion, in.Title, in.Description, status, in.Priority))
		if err == nil {
			return writeEvent(ctx, tx, taskv1.EventType_EVENT_TYPE_UPDATED, t, changedFields(in))
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("update task: %w", err)
		}
		var exists bool
		if err := tx.QueryRow(ctx, qLiveExists, userID, in.ID).Scan(&exists); err != nil {
			return fmt.Errorf("check task after failed update: %w", err)
		}
		if !exists {
			return apperr.New(apperr.KindNotFound, "task %d not found", in.ID)
		}
		return apperr.New(apperr.KindVersionConflict,
			"task %d was modified concurrently: expected version %d", in.ID, in.ExpectedVersion)
	})
	if err != nil {
		return model.Task{}, err
	}
	return t, nil
}

func (r *Repo) SoftDelete(ctx context.Context, userID, id int64) (changed bool, err error) {
	if err := checkDeadline(ctx); err != nil {
		return false, err
	}
	err = pgx.BeginFunc(ctx, r.primary, func(tx pgx.Tx) error {
		t, err := scanTask(tx.QueryRow(ctx, qSoftDelete, userID, id))
		if err == nil {
			changed = true
			return writeEvent(ctx, tx, taskv1.EventType_EVENT_TYPE_DELETED, t, nil)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("soft delete task: %w", err)
		}
		var exists bool
		if err := tx.QueryRow(ctx, qAnyExists, userID, id).Scan(&exists); err != nil {
			return fmt.Errorf("check task after delete: %w", err)
		}
		if !exists {
			return apperr.New(apperr.KindNotFound, "task %d not found", id)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}

func (r *Repo) List(ctx context.Context, fromPrimary bool, f model.ListFilter) (model.ListResult, error) {
	if err := checkDeadline(ctx); err != nil {
		return model.ListResult{}, err
	}

	var statuses []string
	for _, st := range f.Statuses {
		statuses = append(statuses, string(st))
	}

	args := []any{f.UserID, statuses, f.PageSize + 1}

	var query string
	if f.Cursor == "" {
		query = qListByPriority
		if f.SortBy == model.SortByCreatedAt {
			query = qListByCreated
		}
	} else {
		c, err := model.DecodeCursor(f.Cursor)
		if err != nil {
			return model.ListResult{}, err
		}
		if c.Sort != f.SortBy {
			return model.ListResult{}, apperr.New(apperr.KindInvalid, "page token belongs to a different sort order")
		}
		if f.SortBy == model.SortByPriority {
			query = qListByPriorityAfter
			args = append(args, c.Priority, c.ID)
		} else {
			query = qListByCreatedAfter
			args = append(args, c.CreatedAtTime(), c.ID)
		}
	}

	rows, err := r.pool(fromPrimary).Query(ctx, query, args...)
	if err != nil {
		return model.ListResult{}, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	tasks := make([]model.Task, 0, f.PageSize+1)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return model.ListResult{}, fmt.Errorf("scan task: %w", err)
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return model.ListResult{}, fmt.Errorf("list tasks: %w", err)
	}

	var res model.ListResult
	if len(tasks) > f.PageSize {
		tasks = tasks[:f.PageSize]
		res.NextCursor = model.EncodeCursor(f.SortBy, tasks[len(tasks)-1])
	}
	res.Tasks = tasks
	return res, nil
}
