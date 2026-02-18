package scheduler

import (
	"context"
	"log"
	"time"

	"goflow/internal/queue"
	"goflow/internal/repository"
)

type Engine struct {
	repo     *repository.Repository
	queue    *queue.RedisQueue
	interval time.Duration
}

func NewEngine(repo *repository.Repository, queue *queue.RedisQueue, interval time.Duration) *Engine {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	return &Engine{repo: repo, queue: queue, interval: interval}
}

func (e *Engine) Run(ctx context.Context) error {
	ticker := time.NewTicker(e.interval)
	defer ticker.Stop()

	for {
		if err := e.Tick(ctx); err != nil {
			log.Printf("scheduler tick error: %v", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (e *Engine) Tick(ctx context.Context) error {
	ready, err := e.repo.FindReadyRunTasks(ctx, 200)
	if err != nil {
		return err
	}

	for _, task := range ready {
		updated, err := e.repo.MarkTaskQueued(ctx, task.RunID, task.TaskID)
		if err != nil {
			log.Printf("mark queued failed run=%s task=%s err=%v", task.RunID, task.TaskID, err)
			continue
		}
		if !updated {
			continue
		}

		err = e.queue.Enqueue(ctx, queue.TaskMessage{
			RunID:  task.RunID.String(),
			TaskID: task.TaskID.String(),
		})
		if err != nil {
			log.Printf("queue enqueue failed run=%s task=%s err=%v", task.RunID, task.TaskID, err)
			_ = e.repo.RevertQueuedToPending(ctx, task.RunID, task.TaskID)
		}
	}

	if _, err := e.repo.MarkBlockedTasksSkipped(ctx); err != nil {
		log.Printf("mark blocked as skipped failed: %v", err)
	}

	if _, err := e.repo.FinalizeRuns(ctx); err != nil {
		log.Printf("finalize runs failed: %v", err)
	}

	return nil
}
