package httpserver

import (
	"math"
	"net/http"
	"strconv"

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/resilience"
	"highload-sis2/internal/service/auth"
)

type errorWriter func(w http.ResponseWriter, r *http.Request, err error)

func authMiddleware(secret []byte, writeErr errorWriter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, err := auth.Authenticate(r.Context(), secret, r.Header.Get("Authorization"))
		if err != nil {
			writeErr(w, r, err)
			return
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func rateLimitMiddleware(rl *resilience.RateLimiter, writeErr errorWriter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userID, _ := auth.UserID(r.Context())
		d := rl.Allow(r.Context(), userID)
		if !d.Allowed {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(max(d.RetryAfter.Seconds(), 1)))))
			writeErr(w, r, apperr.New(apperr.KindRateLimited, "too many requests"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func bulkheadMiddleware(b *resilience.Bulkhead, writeErr errorWriter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write := r.Method != http.MethodGet && r.Method != http.MethodHead
		release, ok := b.Acquire(write)
		if !ok {
			w.Header().Set("Retry-After", "1")
			writeErr(w, r, apperr.New(apperr.KindUnavailable, "server is busy"))
			return
		}
		defer release()
		next.ServeHTTP(w, r)
	})
}
