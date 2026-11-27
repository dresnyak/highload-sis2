package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/client/taskclient"
	"highload-sis2/internal/service/auth"
)

type config struct {
	protocol, op         string
	concurrency          int
	requests, warmup     int
	users, perUser       int
	grpcAddr, httpURL    string
	timeout              time.Duration
	label, csvPath       string
	secret               []byte
	listUsers, listTasks int
}

func main() {
	var c config
	flag.StringVar(&c.protocol, "protocol", "grpc", "grpc | rest")
	flag.StringVar(&c.op, "op", "get", "get | list | create")
	flag.IntVar(&c.concurrency, "concurrency", 16, "parallel workers")
	flag.IntVar(&c.requests, "requests", 20000, "measured calls")
	flag.IntVar(&c.warmup, "warmup", 2000, "calls before measuring (not recorded)")
	flag.IntVar(&c.users, "users", 1_000_000, "seeded users (cmd/seed)")
	flag.IntVar(&c.perUser, "tasks-per-user", 10, "seeded tasks per user (cmd/seed)")
	flag.StringVar(&c.grpcAddr, "grpc-addr", "localhost:9090", "gRPC address (nginx)")
	flag.StringVar(&c.httpURL, "http-url", "http://localhost:8080", "REST base URL (nginx)")

	flag.DurationVar(&c.timeout, "timeout", 100*time.Millisecond, "deadline per call (SLO budget)")
	flag.StringVar(&c.label, "label", "cache=on", "free-form run label for the report")
	flag.StringVar(&c.csvPath, "csv", "", "append a result row to this CSV")
	flag.Parse()

	c.listUsers, c.listTasks = 100, 50

	c.secret = []byte(os.Getenv("JWT_SECRET"))
	if len(c.secret) == 0 {
		log.Fatal("JWT_SECRET is not set")
	}
	if err := run(context.Background(), c); err != nil {
		log.Fatal(err)
	}
}

type result struct {
	err        error
	attempts   int
	sent, recv int
	recvGzip   int
}

type caller interface {
	call(ctx context.Context, u int64, token string) result
	attempts() int64
}

func run(ctx context.Context, c config) error {
	var cl caller
	switch c.protocol {
	case "grpc":
		g, err := newGRPCCaller(c)
		if err != nil {
			return err
		}
		defer g.close()
		cl = g
	case "rest":
		cl = newRESTCaller(c)
	default:
		return fmt.Errorf("unknown protocol %q", c.protocol)
	}

	if c.op == "list" {
		if err := prepareListUsers(ctx, c); err != nil {
			return fmt.Errorf("prepare list users: %w", err)
		}
	}

	if c.warmup > 0 {
		if _, err := drive(ctx, c, cl, c.warmup); err != nil {
			return fmt.Errorf("warm-up: %w", err)
		}
	}
	attemptsBefore := cl.attempts()
	s, err := drive(ctx, c, cl, c.requests)
	if err != nil {
		return err
	}
	if c.protocol == "grpc" {
		s.attempts = cl.attempts() - attemptsBefore
	}
	return report(c, s)
}

type summary struct {
	hist                       *hdrhistogram.Histogram
	errors, attempts           int64
	sent, recv, gzip, gzipN, n int64
	elapsed                    time.Duration
	firstErr                   error
}

func drive(ctx context.Context, c config, cl caller, n int) (summary, error) {
	s := summary{hist: hdrhistogram.New(1, int64(10*time.Second/time.Microsecond), 3)}
	var mu sync.Mutex
	var next atomic.Int64
	var wg sync.WaitGroup

	start := time.Now()
	for range c.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := hdrhistogram.New(1, int64(10*time.Second/time.Microsecond), 3)
			var errs, attempts, sent, recv, gz, gzN int64
			var firstErr error
			for next.Add(1) <= int64(n) {
				u := pickUser(c)

				token, _ := auth.Issue(c.secret, u, time.Hour)
				callCtx, cancel := context.WithTimeout(ctx, c.timeout)
				t0 := time.Now()
				r := cl.call(callCtx, u, token)
				lat := time.Since(t0)
				cancel()

				_ = local.RecordValue(lat.Microseconds())
				attempts += int64(r.attempts)
				sent += int64(r.sent)
				recv += int64(r.recv)
				if r.recvGzip > 0 {
					gz += int64(r.recvGzip)
					gzN++
				}
				if r.err != nil {
					errs++
					if firstErr == nil {
						firstErr = r.err
					}
				}
			}
			mu.Lock()
			s.hist.Merge(local)
			s.errors += errs
			s.attempts += attempts
			s.sent += sent
			s.recv += recv
			s.gzip += gz
			s.gzipN += gzN
			if s.firstErr == nil {
				s.firstErr = firstErr
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	s.elapsed = time.Since(start)
	s.n = int64(n)
	if s.errors == s.n {
		return s, fmt.Errorf("every call failed, first error: %w", s.firstErr)
	}
	return s, nil
}

func pickUser(c config) int64 {
	if c.op == "list" {
		return listUserID(1 + rand.IntN(c.listUsers))
	}
	return int64(1 + rand.IntN(c.users))
}

func seededTaskID(c config, u int64) int64 {
	return (u-1)*int64(c.perUser) + 1 + int64(rand.IntN(c.perUser))
}

func listUserID(i int) int64 { return 10_000_000 + int64(i) }

func ms(us int64) string { return strconv.FormatFloat(float64(us)/1000, 'f', 3, 64) }

var csvHeader = []string{"protocol", "op", "concurrency", "label", "requests", "errors", "retries",
	"p50_ms", "p95_ms", "p99_ms", "max_ms", "rps", "req_bytes", "resp_bytes", "resp_gzip_bytes"}

func report(c config, s summary) error {
	retries := max(s.attempts-s.n, 0)
	rps := float64(s.n) / s.elapsed.Seconds()
	gzip := ""
	if s.gzipN > 0 {
		gzip = strconv.FormatInt(s.gzip/s.gzipN, 10)
	}
	row := []string{c.protocol, c.op, strconv.Itoa(c.concurrency), c.label,
		strconv.FormatInt(s.n, 10), strconv.FormatInt(s.errors, 10), strconv.FormatInt(retries, 10),
		ms(s.hist.ValueAtQuantile(50)), ms(s.hist.ValueAtQuantile(95)), ms(s.hist.ValueAtQuantile(99)),
		ms(s.hist.Max()), strconv.FormatFloat(rps, 'f', 0, 64),
		strconv.FormatInt(s.sent/s.n, 10), strconv.FormatInt(s.recv/s.n, 10), gzip}

	fmt.Printf("%s %s c=%d %s: n=%d err=%d retries=%d p50=%sms p95=%sms p99=%sms max=%sms rps=%s req=%sB resp=%sB gzip=%sB\n",
		row[0], row[1], c.concurrency, c.label, s.n, s.errors, retries, row[7], row[8], row[9], row[10], row[11], row[12], row[13], gzip)
	if s.firstErr != nil {
		fmt.Printf("  first error: %v\n", s.firstErr)
	}
	if c.csvPath == "" {
		return nil
	}

	_, statErr := os.Stat(c.csvPath)
	f, err := os.OpenFile(c.csvPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open csv: %w", err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if errors.Is(statErr, os.ErrNotExist) {
		_ = w.Write(csvHeader)
	}
	_ = w.Write(row)
	w.Flush()
	if err := w.Error(); err != nil {
		return fmt.Errorf("write csv: %w", err)
	}
	return nil
}

func prepareListUsers(ctx context.Context, c config) error {
	conn, err := taskclient.Dial(c.grpcAddr, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := taskv1.NewTaskServiceClient(conn)
	for i := 1; i <= c.listUsers; i++ {
		u := listUserID(i)
		token, err := auth.Issue(c.secret, u, time.Hour)
		if err != nil {
			return err
		}
		for n := 1; n <= c.listTasks; n++ {
			callCtx, cancel := context.WithTimeout(taskclient.WithToken(ctx, token), 2*time.Second)
			_, err := client.CreateTask(callCtx, newCreateRequest(benchKey(u, n), n))
			cancel()
			if err != nil {
				return fmt.Errorf("create list task for user %d: %w", u, err)
			}
		}
	}
	return nil
}

func newClientHTTP(concurrency int) *http.Client {
	return &http.Client{Transport: &http.Transport{
		MaxIdleConns:        concurrency * 2,
		MaxIdleConnsPerHost: concurrency * 2,
		IdleConnTimeout:     90 * time.Second,

		DisableCompression: true,
	}}
}
