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
	"goflow/internal/scheduler"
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
	engine := scheduler.NewEngine(repo, redisQueue, cfg.SchedulerInterval)

	log.Printf("scheduler started interval=%s", cfg.SchedulerInterval)
	if err := engine.Run(ctx); err != nil {
		log.Printf("scheduler stopped: %v", err)
	}
}
