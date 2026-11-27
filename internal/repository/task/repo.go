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

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/model"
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

	t, err := scanTask(r.primary.QueryRow(ctx, qCreate,
		userID, in.Title, in.Description, in.Priority, key, reqHash))
	if err == nil {
		return t, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return model.Task{}, false, fmt.Errorf("insert task: %w", err)
	}

	var storedHash []byte
	var status string
	err = r.primary.QueryRow(ctx, qGetByIdempotencyKey, userID, key).
		Scan(&t.ID, &t.UserID, &t.Title, &t.Description,
			&status, &t.Priority, &t.Version, &t.CreatedAt, &t.UpdatedAt, &storedHash)
	if err != nil {
		return model.Task{}, false, fmt.Errorf("select task by idempotency key: %w", err)
	}
	t.Status = model.Status(status)
	if string(storedHash) != string(reqHash) {
		return model.Task{}, false, apperr.New(apperr.KindIdempotencyMismatch,
			"idempotency key was already used with a different request body")
	}
	return t, false, nil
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

	t, err := scanTask(r.primary.QueryRow(ctx, qUpdate,
		userID, in.ID, in.ExpectedVersion, in.Title, in.Description, status, in.Priority))
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return model.Task{}, fmt.Errorf("update task: %w", err)
	}

	var exists bool
	err = r.primary.QueryRow(ctx, qLiveExists, userID, in.ID).Scan(&exists)
	if err != nil {
		return model.Task{}, fmt.Errorf("check task after failed update: %w", err)
	}
	if !exists {
		return model.Task{}, apperr.New(apperr.KindNotFound, "task %d not found", in.ID)
	}
	return model.Task{}, apperr.New(apperr.KindVersionConflict,
		"task %d was modified concurrently: expected version %d", in.ID, in.ExpectedVersion)
}

func (r *Repo) SoftDelete(ctx context.Context, userID, id int64) (changed bool, err error) {
	if err := checkDeadline(ctx); err != nil {
		return false, err
	}
	tag, err := r.primary.Exec(ctx, qSoftDelete, userID, id)
	if err != nil {
		return false, fmt.Errorf("soft delete task: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}

	var exists bool
	err = r.primary.QueryRow(ctx, qAnyExists, userID, id).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check task after delete: %w", err)
	}
	if !exists {
		return false, apperr.New(apperr.KindNotFound, "task %d not found", id)
	}
	return false, nil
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
