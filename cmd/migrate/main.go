package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"highload-sis2/migrations"
)

func main() {
	dsn := os.Getenv("PRIMARY_DSN")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "PRIMARY_DSN is not set")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := migrations.Up(ctx, dsn); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("migrations applied")
}
