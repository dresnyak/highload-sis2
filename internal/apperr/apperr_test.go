package apperr

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMapping(t *testing.T) {
	cases := []struct {
		err      error
		grpcCode codes.Code
		httpCode int
	}{
		{New(KindInvalid, "x"), codes.InvalidArgument, http.StatusBadRequest},
		{New(KindIdempotencyMismatch, "x"), codes.InvalidArgument, http.StatusUnprocessableEntity},
		{New(KindUnauthenticated, "x"), codes.Unauthenticated, http.StatusUnauthorized},
		{New(KindNotFound, "x"), codes.NotFound, http.StatusNotFound},
		{New(KindVersionConflict, "x"), codes.Aborted, http.StatusPreconditionFailed},
		{New(KindAlreadyExists, "x"), codes.AlreadyExists, http.StatusConflict},
		{New(KindRateLimited, "x"), codes.ResourceExhausted, http.StatusTooManyRequests},
		{fmt.Errorf("query: %w", context.DeadlineExceeded), codes.DeadlineExceeded, http.StatusGatewayTimeout},
		{New(KindUnavailable, "down"), codes.Unavailable, http.StatusServiceUnavailable},
		{status.Error(codes.Unavailable, "down"), codes.Unavailable, http.StatusServiceUnavailable},
		{fmt.Errorf("boom"), codes.Internal, http.StatusInternalServerError},
	}
	for _, c := range cases {
		if got := status.Code(ToGRPC(c.err)); got != c.grpcCode {
			t.Errorf("%v: grpc %v, want %v", c.err, got, c.grpcCode)
		}
		if got := HTTPStatus(KindOf(c.err)); got != c.httpCode {
			t.Errorf("%v: http %d, want %d", c.err, got, c.httpCode)
		}
	}
}
