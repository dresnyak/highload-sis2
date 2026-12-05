package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"highload-sis2/internal/history"
)

func main() {
	since := flag.String("since", "", "RFC3339 start of the experiment (required)")
	flag.Parse()
	if *since == "" {
		fmt.Fprintln(os.Stderr, "pass -since <RFC3339>")
		os.Exit(2)
	}
	from, err := time.Parse(time.RFC3339, *since)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bad -since:", err)
		os.Exit(2)
	}
	dsn := os.Getenv("PRIMARY_DSN")
	if dsn == "" {
		dsn = "postgres://tasks:tasks@localhost:55432/tasks?sslmode=disable"
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(2)
	}
	defer pool.Close()

	rep, err := history.Verify(ctx, pool, from)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Println(rep)
	if len(rep.Bad) > 0 {
		fmt.Printf("first bad task ids: %v\n", rep.Bad[:min(len(rep.Bad), 20)])
	}
	if !rep.OK() {
		os.Exit(1)
	}
}
