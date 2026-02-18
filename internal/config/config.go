package config

import (
	"log"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr           string
	DatabaseURL        string
	RedisAddr          string
	RedisPassword      string
	RedisDB            int
	QueueName          string
	SchedulerInterval  time.Duration
	WorkerConcurrency  int
	WorkerPopTimeout   time.Duration
	UIEnabled          bool
	SSEPollInterval    time.Duration
	ShutdownGraceDelay time.Duration
}

func Load() Config {
	cfg := Config{
		HTTPAddr:           getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL:        getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/goflow?sslmode=disable"),
		RedisAddr:          getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:      getEnv("REDIS_PASSWORD", ""),
		RedisDB:            getEnvInt("REDIS_DB", 0),
		QueueName:          getEnv("REDIS_QUEUE_NAME", "goflow:tasks"),
		SchedulerInterval:  getEnvDuration("SCHEDULER_INTERVAL", 2*time.Second),
		WorkerConcurrency:  getEnvInt("WORKER_CONCURRENCY", 4),
		WorkerPopTimeout:   getEnvDuration("WORKER_POP_TIMEOUT", 5*time.Second),
		UIEnabled:          getEnvBool("UI_ENABLED", true),
		SSEPollInterval:    getEnvDuration("SSE_POLL_INTERVAL", 1*time.Second),
		ShutdownGraceDelay: getEnvDuration("SHUTDOWN_GRACE_DELAY", 10*time.Second),
	}

	if cfg.WorkerConcurrency <= 0 {
		cfg.WorkerConcurrency = 1
	}

	return cfg
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Printf("invalid int env %s=%q: %v", key, v, err)
		return fallback
	}
	return n
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		log.Printf("invalid duration env %s=%q: %v", key, v, err)
		return fallback
	}
	return d
}

func getEnvBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		log.Printf("invalid bool env %s=%q: %v", key, v, err)
		return fallback
	}
	return b
}
