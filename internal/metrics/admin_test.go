package metrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadyzDependsOnlyOnItsCheck(t *testing.T) {
	dbUp := true
	a := NewAdmin(":0", func(context.Context) error {
		if !dbUp {
			return errors.New("postgres is down")
		}
		return nil
	})
	code := func() int {
		rec := httptest.NewRecorder()
		a.srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return rec.Code
	}
	if code() != http.StatusOK {
		t.Fatal("ready with PostgreSQL up (Redis and Kafka are not checked at all)")
	}
	dbUp = false
	if code() != http.StatusServiceUnavailable {
		t.Fatal("must not be ready without PostgreSQL")
	}
	dbUp = true
	a.SetNotReady()
	if code() != http.StatusServiceUnavailable {
		t.Fatal("must stop being ready on shutdown")
	}
	rec := httptest.NewRecorder()
	a.srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusOK {
		t.Fatal("livez must not depend on anything")
	}
}
