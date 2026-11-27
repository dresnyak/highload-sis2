package fault

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const createTaskMethod = "/tasktracker.v1.TaskService/CreateTask"

type Config struct {
	UnavailableRate float64

	AfterCommitRate float64

	Delay time.Duration

	Rand func() float64
}

func FromEnv() (Config, error) {
	var c Config
	var err error
	if c.UnavailableRate, err = rateEnv("FAULT_UNAVAILABLE_RATE"); err != nil {
		return c, err
	}
	if c.AfterCommitRate, err = rateEnv("FAULT_AFTER_COMMIT_RATE"); err != nil {
		return c, err
	}
	if v := os.Getenv("FAULT_DELAY_MS"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms < 0 {
			return c, fmt.Errorf("FAULT_DELAY_MS: want a non-negative integer, got %q", v)
		}
		c.Delay = time.Duration(ms) * time.Millisecond
	}
	return c, nil
}

func rateEnv(key string) (float64, error) {
	v := os.Getenv(key)
	if v == "" {
		return 0, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 || f > 1 {
		return 0, fmt.Errorf("%s: want a number in [0,1], got %q", key, v)
	}
	return f, nil
}

func (c Config) Enabled() bool {
	return c.UnavailableRate > 0 || c.AfterCommitRate > 0 || c.Delay > 0
}

func (c Config) roll(rate float64) bool {
	if rate <= 0 {
		return false
	}
	r := c.Rand
	if r == nil {
		r = rand.Float64
	}
	return r() < rate
}

func (c Config) before(ctx context.Context) (unavailable bool, err error) {
	if c.Delay > 0 {
		t := time.NewTimer(c.Delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return c.roll(c.UnavailableRate), nil
}

func (c Config) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		unavailable, err := c.before(ctx)
		if err != nil {
			return nil, status.FromContextError(err).Err()
		}
		if unavailable {
			return nil, status.Error(codes.Unavailable, "injected fault: unavailable")
		}
		resp, err := next(ctx, req)
		if err == nil && info.FullMethod == createTaskMethod && c.roll(c.AfterCommitRate) {

			return nil, status.Error(codes.Unavailable, "injected fault: response lost after commit")
		}
		return resp, err
	}
}

func (c Config) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unavailable, err := c.before(r.Context())
		if err != nil {
			http.Error(w, "deadline exceeded", http.StatusGatewayTimeout)
			return
		}
		if unavailable {
			http.Error(w, "injected fault: unavailable", http.StatusServiceUnavailable)
			return
		}
		if c.AfterCommitRate <= 0 || r.Method != http.MethodPost || r.URL.Path != "/v1/tasks" {
			next.ServeHTTP(w, r)
			return
		}

		rec := &recorder{header: http.Header{}, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		if rec.code < 300 && c.roll(c.AfterCommitRate) {
			http.Error(w, "injected fault: response lost after commit", http.StatusServiceUnavailable)
			return
		}
		for k, v := range rec.header {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.code)
		_, _ = w.Write(rec.body.Bytes())
	})
}

type recorder struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header         { return r.header }
func (r *recorder) WriteHeader(code int)        { r.code = code }
func (r *recorder) Write(b []byte) (int, error) { return r.body.Write(b) }
