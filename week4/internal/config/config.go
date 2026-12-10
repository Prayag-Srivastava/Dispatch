// Package config reads all settings from environment variables.
//
// "12-factor" style: the same binary runs on your laptop, in Docker and in
// production; only the environment changes. Nothing is read from files.
package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds every setting the API and worker need.
type Config struct {
	DatabaseURL  string
	HTTPAddr     string
	Concurrency  int // worker goroutines per process (Week 2)
	LeaseSeconds int // how long a claimed job is leased (Weeks 2-3)
	JobTimeout   time.Duration
}

// Load reads configuration from environment variables (12-factor style).
// Missing or invalid values fall back to sensible local-development defaults.
func Load() Config {
	return Config{
		DatabaseURL:  getenv("DATABASE_URL", "postgres://dispatch:dispatch@localhost:5432/dispatch?sslmode=disable"),
		HTTPAddr:     getenv("HTTP_ADDR", ":8080"),
		Concurrency:  getint("WORKER_CONCURRENCY", 10),
		LeaseSeconds: getint("LEASE_SECONDS", 30),
		JobTimeout:   time.Duration(getint("JOB_TIMEOUT_SECONDS", 60)) * time.Second,
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// getint returns def when the variable is unset OR not a number, so a typo
// like LEASE_SECONDS=3o doesn't crash the program (it just uses the default).
func getint(key string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return n
	}
	return def
}
