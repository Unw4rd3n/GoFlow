package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"goflow/internal/config"
	"goflow/internal/db"
	"goflow/internal/queue"
	"goflow/internal/repository"
	"goflow/internal/worker"
)

func main() {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pgPool, err := db.NewPostgresPool(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("postgres init failed: %v", err)
	}
	defer pgPool.Close()

	redisClient := queue.NewRedisClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	defer redisClient.Close()
	redisQueue := queue.NewRedisQueue(redisClient, cfg.QueueName)
	if err := redisQueue.Ping(ctx); err != nil {
		log.Fatalf("redis ping failed: %v", err)
	}

	repo := repository.New(pgPool)
	runner := worker.NewRunner(repo, redisQueue, cfg.WorkerConcurrency, cfg.WorkerPopTimeout)

	log.Printf("worker started concurrency=%d", cfg.WorkerConcurrency)
	if err := runner.Run(ctx); err != nil {
		log.Printf("worker stopped: %v", err)
	}
}
