package grpcserver_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/client/taskclient"
	"highload-sis2/internal/fault"
	"highload-sis2/internal/repository/cache"
	taskrepo "highload-sis2/internal/repository/task"
	"highload-sis2/internal/service/auth"
	"highload-sis2/internal/service/task"
	"highload-sis2/internal/testinfra"
	"highload-sis2/internal/transport/grpcserver"
)

var secret = []byte("test-secret")

func sequence(vals ...float64) func() float64 {
	var mu sync.Mutex
	return func() float64 {
		mu.Lock()
		defer mu.Unlock()
		if len(vals) == 0 {
			return 0.99
		}
		v := vals[0]
		vals = vals[1:]
		return v
	}
}

type env struct {
	client  taskv1.TaskServiceClient
	counter *taskclient.AttemptCounter
	pool    *pgxpool.Pool
}

func start(t *testing.T, faults fault.Config, withCache bool) env {
	t.Helper()
	pool := testinfra.Postgres(t)
	repo := taskrepo.NewRepo(pool, pool)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := cache.New(nil, repo, false, log)
	if withCache {
		c = cache.New(testinfra.Redis(t), repo, true, log)
	}
	svc := task.NewService(repo, c, c)

	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(
		faults.UnaryServerInterceptor(),
		auth.UnaryServerInterceptor(secret),
	))
	taskv1.RegisterTaskServiceServer(srv, grpcserver.NewTaskServer(svc))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	counter := &taskclient.AttemptCounter{}
	conn, err := taskclient.Dial(lis.Addr().String(), counter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return env{client: taskv1.NewTaskServiceClient(conn), counter: counter, pool: pool}
}

func userCtx(t *testing.T, user int64, timeout time.Duration) context.Context {
	t.Helper()
	token, err := auth.Issue(secret, user, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	return taskclient.WithToken(ctx, token)
}

func countTasks(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM tasks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRetryOnUnavailableSucceeds(t *testing.T) {

	e := start(t, fault.Config{UnavailableRate: 0.5, Rand: sequence(0, 0, 0.99)}, false)

	_, err := e.client.ListTasks(userCtx(t, 1, 2*time.Second), &taskv1.ListTasksRequest{})
	if err != nil {
		t.Fatalf("client must succeed after retries: %v", err)
	}
	if got := e.counter.Attempts(); got != 3 {
		t.Fatalf("attempts = %d, want 3 (two retries)", got)
	}
}

func TestCreateRetriedAfterCommitCreatesOneTask(t *testing.T) {

	e := start(t, fault.Config{AfterCommitRate: 0.5, Rand: sequence(0)}, true)
	ctx := userCtx(t, 1, 2*time.Second)

	if _, err := e.client.ListTasks(ctx, &taskv1.ListTasksRequest{}); err != nil {
		t.Fatal(err)
	}
	callsBefore := e.counter.Attempts()

	created, err := e.client.CreateTask(ctx, &taskv1.CreateTaskRequest{
		Title: "survives a lost response", IdempotencyKey: uuid.NewString(),
	})
	if err != nil {
		t.Fatalf("retry with the same idempotency key must succeed: %v", err)
	}
	if got := e.counter.Attempts() - callsBefore; got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
	if n := countTasks(t, e.pool); n != 1 {
		t.Fatalf("rows in db = %d, want exactly 1", n)
	}

	list, err := e.client.ListTasks(ctx, &taskv1.ListTasksRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.GetTasks()) != 1 || list.GetTasks()[0].GetId() != created.GetId() {
		t.Fatalf("list after create = %v, want the created task (stale cache?)", list.GetTasks())
	}
}

func TestDeadlineExceededIsNotRetriedAndSkipsDatabase(t *testing.T) {
	e := start(t, fault.Config{Delay: 150 * time.Millisecond}, false)
	acquiredBefore := e.pool.Stat().AcquireCount()

	_, err := e.client.GetTask(userCtx(t, 1, 100*time.Millisecond), &taskv1.GetTaskRequest{Id: 1})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("got %v, want DEADLINE_EXCEEDED", err)
	}
	if got := e.counter.Attempts(); got != 1 {
		t.Fatalf("attempts = %d, want 1: DEADLINE_EXCEEDED must not be retried", got)
	}

	time.Sleep(100 * time.Millisecond)
	if got := e.pool.Stat().AcquireCount(); got != acquiredBefore {
		t.Fatalf("database was called %d times after the deadline", got-acquiredBefore)
	}
}

func TestUpdateIsNotRetried(t *testing.T) {
	e := start(t, fault.Config{UnavailableRate: 1}, false)
	title := "x"
	_, err := e.client.UpdateTask(userCtx(t, 1, time.Second), &taskv1.UpdateTaskRequest{
		Id: 1, ExpectedVersion: 1, Title: &title,
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v, want UNAVAILABLE", err)
	}
	if got := e.counter.Attempts(); got != 1 {
		t.Fatalf("attempts = %d, want 1: UpdateTask is not in the retry policy", got)
	}
}

func TestGRPCErrors(t *testing.T) {
	e := start(t, fault.Config{}, false)

	_, err := e.client.ListTasks(context.Background(), &taskv1.ListTasksRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no token: %v, want UNAUTHENTICATED", err)
	}

	owner := userCtx(t, 1, time.Second)
	created, err := e.client.CreateTask(owner, &taskv1.CreateTaskRequest{Title: "t", IdempotencyKey: uuid.NewString()})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.client.GetTask(userCtx(t, 2, time.Second), &taskv1.GetTaskRequest{Id: created.GetId()})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("other user's task: %v, want NOT_FOUND", err)
	}
	status1 := taskv1.TaskStatus_TASK_STATUS_COMPLETED
	_, err = e.client.UpdateTask(owner, &taskv1.UpdateTaskRequest{Id: created.GetId(), ExpectedVersion: 7, Status: &status1})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("stale version: %v, want ABORTED", err)
	}
	_, err = e.client.CreateTask(owner, &taskv1.CreateTaskRequest{Title: "t", IdempotencyKey: "not-a-uuid"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad key: %v, want INVALID_ARGUMENT", err)
	}
	for range 2 {
		if _, err := e.client.DeleteTask(owner, &taskv1.DeleteTaskRequest{Id: created.GetId()}); err != nil {
			t.Fatalf("delete must be idempotent: %v", err)
		}
	}
}
