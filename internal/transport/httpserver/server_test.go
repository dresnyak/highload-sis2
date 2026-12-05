package httpserver_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"

	"highload-sis2/internal/client/taskclient"
	"highload-sis2/internal/fault"
	"highload-sis2/internal/repository/cache"
	taskrepo "highload-sis2/internal/repository/task"
	userrepo "highload-sis2/internal/repository/user"
	"highload-sis2/internal/service/auth"
	"highload-sis2/internal/service/task"
	"highload-sis2/internal/service/user"
	"highload-sis2/internal/testinfra"
	"highload-sis2/internal/transport/httpserver"
)

var secret = []byte("test-secret")

func newServer(t *testing.T) *httptest.Server {
	srv, _ := newServerWithFaults(t, fault.Config{})
	return srv
}

func newServerWithFaults(t *testing.T, faults fault.Config) (*httptest.Server, *pgxpool.Pool) {
	t.Helper()
	pool := testinfra.Postgres(t)
	repo := taskrepo.NewRepo(pool, pool)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := cache.New(nil, repo, false, log)
	svc := task.NewService(repo, c, c)
	users, err := user.NewService(userrepo.NewRepo(pool), user.BcryptHasher{Cost: bcrypt.MinCost}, secret, user.DefaultTokenTTL)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(httpserver.New(svc, users, secret, httpserver.Options{Faults: faults}, log))
	t.Cleanup(srv.Close)
	return srv, pool
}

func do(t *testing.T, method, url string, user int64, body string, headers ...string) (*http.Response, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if user > 0 {
		token, _ := auth.Issue(secret, user, time.Hour)
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func TestRESTContract(t *testing.T) {
	srv := newServer(t)
	key := uuid.NewString()
	body := `{"title":"report","description":"draft","priority":2}`

	resp, created := do(t, "POST", srv.URL+"/v1/tasks", 1, body, "Idempotency-Key", key)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d %v", resp.StatusCode, created)
	}
	resp, again := do(t, "POST", srv.URL+"/v1/tasks", 1, body, "Idempotency-Key", key)
	if resp.StatusCode != http.StatusOK || again["id"] != created["id"] {
		t.Fatalf("retry: %d %v, want 200 with same id", resp.StatusCode, again)
	}
	resp, _ = do(t, "POST", srv.URL+"/v1/tasks", 1, `{"title":"other"}`, "Idempotency-Key", key)
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("same key, other body: %d, want 422", resp.StatusCode)
	}
	resp, _ = do(t, "POST", srv.URL+"/v1/tasks", 1, body)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing Idempotency-Key: %d, want 400", resp.StatusCode)
	}

	id := strconv.FormatFloat(created["id"].(float64), 'f', 0, 64)
	resp, _ = do(t, "PATCH", srv.URL+"/v1/tasks/"+id, 1, `{"status":"completed"}`, "If-Match", `"1"`)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") != `"2"` {
		t.Fatalf("patch: %d etag=%s", resp.StatusCode, resp.Header.Get("ETag"))
	}
	resp, _ = do(t, "PATCH", srv.URL+"/v1/tasks/"+id, 1, `{"title":null}`, "If-Match", `"2"`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("title: null: %d, want 400", resp.StatusCode)
	}
	resp, cleared := do(t, "PATCH", srv.URL+"/v1/tasks/"+id, 1, `{"description":null}`, "If-Match", `"2"`)
	if resp.StatusCode != http.StatusOK || cleared["description"] != "" || cleared["title"] != "report" {
		t.Fatalf("description: null must clear only the description: %d %v", resp.StatusCode, cleared)
	}
	resp, problem := do(t, "PATCH", srv.URL+"/v1/tasks/"+id, 1, `{"status":"planned"}`, "If-Match", `"1"`)
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("stale patch: %d, want 412", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" || problem["status"] != float64(412) {
		t.Fatalf("error is not RFC 7807: %s %v", ct, problem)
	}

	for range 2 {
		resp, _ = do(t, "DELETE", srv.URL+"/v1/tasks/"+id, 1, "")
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("delete: %d, want 204", resp.StatusCode)
		}
	}

	resp, _ = do(t, "GET", srv.URL+"/v1/tasks/"+id, 2, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("other user's task: %d, want 404", resp.StatusCode)
	}
	resp, _ = do(t, "GET", srv.URL+"/v1/tasks", 0, "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d, want 401", resp.StatusCode)
	}
}

func TestRESTRetryAfterCommit(t *testing.T) {
	first := true
	srv, pool := newServerWithFaults(t, fault.Config{AfterCommitRate: 0.5, Rand: func() float64 {
		if first {
			first = false
			return 0
		}
		return 0.99
	}})
	token, _ := auth.Issue(secret, 1, time.Hour)
	header := http.Header{
		"Authorization":   {"Bearer " + token},
		"Idempotency-Key": {uuid.NewString()},
		"Content-Type":    {"application/json"},
	}
	res, err := taskclient.DoREST(context.Background(), http.DefaultClient, "POST", srv.URL+"/v1/tasks",
		[]byte(`{"title":"once"}`), header)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != http.StatusOK || res.Attempts != 2 {
		t.Fatalf("status=%d attempts=%d, want 200 after 2 attempts", res.Status, res.Attempts)
	}
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM tasks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}
