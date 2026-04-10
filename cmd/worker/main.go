package main

import (
	"context"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/distributed-queue/internal/queue"
	"github.com/distributed-queue/internal/store"
	"github.com/distributed-queue/internal/worker"
	"github.com/distributed-queue/pkg/logger"
)

func main() {
	log, err := logger.New(env("LOG_LEVEL", "info"))
	if err != nil {
		panic(err)
	}
	defer log.Sync() //nolint:errcheck

	rdb := redis.NewClient(&redis.Options{
		Addr:     env("REDIS_ADDR", "localhost:6379"),
		Password: env("REDIS_PASSWORD", ""),
	})

	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal("redis ping failed", zap.Error(err))
	}
	log.Info("connected to redis", zap.String("addr", env("REDIS_ADDR", "localhost:6379")))

	concurrency := envInt("WORKER_CONCURRENCY", 5)
	rateLimit := envFloat("WORKER_RATE_LIMIT", 10.0) // jobs per second per worker
	prefix := env("WORKER_ID_PREFIX", hostname())

	q := queue.NewRedisQueue(rdb)
	s := store.NewRedisStore(rdb)
	reg := worker.NewRegistry()

	pool := worker.NewPool(worker.PoolConfig{
		Concurrency:    concurrency,
		RateLimit:      rateLimit,
		WorkerIDPrefix: prefix,
	}, q, s, reg, log)

	pool.Start(ctx)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down worker pool…")
	pool.Stop()
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envFloat(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}

func hostname() string {
	h, _ := os.Hostname()
	if h == "" {
		return "worker"
	}
	return h
}
