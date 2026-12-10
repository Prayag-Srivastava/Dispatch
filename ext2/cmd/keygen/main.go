// Command keygen creates an API key and prints it ONCE.
//
//	go run ./cmd/keygen -name local
//
// Only the key's SHA-256 hash is stored, so if you lose the printed key you
// must create a new one.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/config"
	"github.com/Prayag-Srivastava/dispatch/internal/db"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

func main() {
	name := flag.String("name", "", "a label for the key, e.g. the client's name")
	flag.Parse()
	if *name == "" {
		fmt.Fprintln(os.Stderr, "usage: keygen -name <label>")
		os.Exit(2)
	}

	cfg := config.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := db.Connect(ctx, cfg.DatabaseURL, 2) // a one-shot tool needs few connections
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	key, err := store.New(pool).CreateAPIKey(ctx, *name)
	if err != nil {
		slog.Error("create api key", "err", err)
		os.Exit(1)
	}
	// Only the key goes to stdout, so scripts can do KEY=$(go run ./cmd/keygen -name x).
	fmt.Println(key)
}
