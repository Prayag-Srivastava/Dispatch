// Package config reads all settings from environment variables.
//
// "12-factor" style: the same binary runs on your laptop, in Docker and in
// production; only the environment changes. Nothing is read from files.
package config

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Config holds every setting the API and worker need.
type Config struct {
	DatabaseURL  string
	HTTPAddr     string
	Concurrency  int // worker goroutines per process (Week 2)
	LeaseSeconds int // how long a claimed job is leased (Weeks 2-3)
	JobTimeout   time.Duration

	// WorkerQueues (Extension 1) is the raw WORKER_QUEUES value, e.g.
	// "critical:5,default:3,low:1". Empty means one pool for "default" with
	// Concurrency goroutines. Turn it into pools with ParseQueues.
	WorkerQueues string

	// ListenNotify (Extension 2): workers LISTEN for new jobs instead of
	// polling quickly. LISTEN_NOTIFY=false turns it off (e.g. behind
	// PgBouncer in transaction mode, where LISTEN doesn't work, or to
	// measure the difference).
	ListenNotify bool

	// Rate limiting per API key (Extension 7): a token bucket of
	// RATE_LIMIT_CAPACITY tokens refilled at RATE_LIMIT_PER_SECOND per
	// second. RATE_LIMIT_PER_SECOND=0 turns it off.
	RateLimitCapacity  float64
	RateLimitPerSecond float64
}

// QueuePool is one worker pool: a queue name and how many goroutines serve it.
type QueuePool struct {
	Name        string
	Concurrency int
}

// queueName is what a queue may be called: short, no spaces or commas (a
// comma would break WORKER_QUEUES). The API uses the same rule.
var queueName = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)

// ValidQueueName reports whether s can be used as a queue name.
func ValidQueueName(s string) bool { return queueName.MatchString(s) }

// ParseQueues turns "critical:5,default:3,low:1" into pools. An empty string
// means one "default" pool with defaultConcurrency goroutines.
//
// It returns an error instead of guessing, because a typo here ("crtical")
// would make workers silently ignore a whole queue, and its jobs would wait
// forever. Better to refuse to start.
func ParseQueues(s string, defaultConcurrency int) ([]QueuePool, error) {
	if strings.TrimSpace(s) == "" {
		return []QueuePool{{Name: "default", Concurrency: defaultConcurrency}}, nil
	}
	var pools []QueuePool
	seen := map[string]bool{}
	for _, part := range strings.Split(s, ",") {
		name, num, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("WORKER_QUEUES: %q is not name:count", part)
		}
		if !ValidQueueName(name) {
			return nil, fmt.Errorf("WORKER_QUEUES: bad queue name %q", name)
		}
		n, err := strconv.Atoi(num)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("WORKER_QUEUES: count for %q must be a positive number, got %q", name, num)
		}
		if seen[name] {
			return nil, fmt.Errorf("WORKER_QUEUES: queue %q listed twice", name)
		}
		seen[name] = true
		pools = append(pools, QueuePool{Name: name, Concurrency: n})
	}
	return pools, nil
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
		WorkerQueues: os.Getenv("WORKER_QUEUES"),
		ListenNotify: os.Getenv("LISTEN_NOTIFY") != "false",

		RateLimitCapacity:  getfloat("RATE_LIMIT_CAPACITY", 100),
		RateLimitPerSecond: getfloat("RATE_LIMIT_PER_SECOND", 20),
	}
}

// getfloat is getint for decimal numbers (a refill rate can be 0.5/s).
func getfloat(key string, def float64) float64 {
	if f, err := strconv.ParseFloat(os.Getenv(key), 64); err == nil {
		return f
	}
	return def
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
