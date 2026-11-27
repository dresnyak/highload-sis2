package taskclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"time"
)

const (
	MaxAttempts       = 3
	InitialBackoff    = 20 * time.Millisecond
	MaxBackoff        = 200 * time.Millisecond
	BackoffMultiplier = 2
)

type RESTResult struct {
	Status   int
	Body     []byte
	Header   http.Header
	Attempts int
}

func DoREST(ctx context.Context, hc *http.Client, method, url string, body []byte, header http.Header) (RESTResult, error) {
	var res RESTResult
	backoff := InitialBackoff
	for attempt := 1; ; attempt++ {
		res.Attempts = attempt
		status, respBody, respHeader, err := doOnce(ctx, hc, method, url, body, header)
		retryable := isRetryableNetErr(err) || status == http.StatusServiceUnavailable
		if !retryable || attempt == MaxAttempts {
			res.Status, res.Body, res.Header = status, respBody, respHeader
			return res, err
		}

		sleep := time.Duration(rand.Int64N(int64(backoff)))
		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return res, fmt.Errorf("retry backoff: %w", ctx.Err())
		}
		backoff = min(backoff*BackoffMultiplier, MaxBackoff)
	}
}

func doOnce(ctx context.Context, hc *http.Client, method, url string, body []byte, header http.Header) (int, []byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, fmt.Errorf("build request: %w", err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("%s %s: %w", method, url, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, resp.Header, fmt.Errorf("read body: %w", err)
	}
	return resp.StatusCode, b, resp.Header, nil
}

func isRetryableNetErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	var te interface{ Timeout() bool }
	if errors.As(err, &te) && te.Timeout() {
		return false
	}
	return true
}
