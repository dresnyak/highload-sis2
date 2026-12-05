package httpserver

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"highload-sis2/internal/resilience"
)

func TestBulkheadAnswers503Immediately(t *testing.T) {
	b := resilience.NewBulkhead(1, 1)
	release := make(chan struct{})
	var started sync.WaitGroup
	started.Add(1)
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started.Done()
		<-release
	})
	h := &Handler{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	mw := bulkheadMiddleware(b, h.writeError, slow)

	go mw.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/tasks", nil))
	started.Wait()

	rec := httptest.NewRecorder()
	start := time.Now()
	mw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tasks", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("got %d retry-after=%q, want 503 with Retry-After: 1", rec.Code, rec.Header().Get("Retry-After"))
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("rejection took %v, it must not queue", d)
	}
	close(release)
}
