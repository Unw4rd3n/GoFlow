package worker

import (
	"context"
	"fmt"
	"log"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"

	"goflow/internal/executor"
	"goflow/internal/queue"
	"goflow/internal/repository"
)

type Runner struct {
	repo        *repository.Repository
	queue       *queue.RedisQueue
	concurrency int
	popTimeout  time.Duration
}

func NewRunner(repo *repository.Repository, queue *queue.RedisQueue, concurrency int, popTimeout time.Duration) *Runner {
	if concurrency <= 0 {
		concurrency = 1
	}
	if popTimeout <= 0 {
		popTimeout = 5 * time.Second
	}
	return &Runner{repo: repo, queue: queue, concurrency: concurrency, popTimeout: popTimeout}
}

func (r *Runner) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(r.concurrency)

	for i := 0; i < r.concurrency; i++ {
		id := i + 1
		go func(workerID int) {
			defer wg.Done()
			r.loop(ctx, workerID)
		}(id)
	}

	<-ctx.Done()
	wg.Wait()
	return ctx.Err()
}

func (r *Runner) loop(ctx context.Context, workerID int) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		msg, err := r.queue.Dequeue(ctx, r.popTimeout)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("worker=%d dequeue error: %v", workerID, err)
			continue
		}
		if msg == nil {
			continue
		}

		if err := r.handleMessage(ctx, msg, workerID); err != nil {
			log.Printf("worker=%d handle message error: %v", workerID, err)
		}
	}
}

func (r *Runner) handleMessage(ctx context.Context, msg *queue.TaskMessage, workerID int) error {
	runID, err := uuid.Parse(msg.RunID)
	if err != nil {
		return fmt.Errorf("parse run id: %w", err)
	}
	taskID, err := uuid.Parse(msg.TaskID)
	if err != nil {
		return fmt.Errorf("parse task id: %w", err)
	}

	claimed, err := r.repo.ClaimQueuedTask(ctx, runID, taskID)
	if err != nil {
		return fmt.Errorf("claim queued task: %w", err)
	}
	if !claimed {
		return nil
	}

	spec, err := r.repo.GetExecutionSpec(ctx, runID, taskID)
	if err != nil {
		if err == repository.ErrNotFound {
			return nil
		}
		return fmt.Errorf("get execution spec: %w", err)
	}

	result := executor.Execute(ctx, spec.TaskType, spec.Payload, spec.TimeoutSeconds)
	logLines := append([]string{}, result.Lines...)
	if result.Err != nil {
		logLines = append(logLines, "error: "+result.Err.Error())
	}
	if len(logLines) > 0 {
		if err := r.repo.AppendLogs(ctx, runID, taskID, logLines); err != nil {
			log.Printf("append logs failed run=%s task=%s err=%v", runID, taskID, err)
		}
	}

	if result.Err == nil {
		if err := r.repo.MarkTaskSuccess(ctx, runID, taskID); err != nil {
			return fmt.Errorf("mark task success: %w", err)
		}
		log.Printf("worker=%d task success run=%s task=%s attempt=%d", workerID, runID, taskID, spec.Attempt)
		return nil
	}

	if spec.Attempt < spec.MaxAttempts {
		backoff := backoffDuration(spec.Attempt)
		nextRetry := time.Now().Add(backoff)
		if err := r.repo.MarkTaskRetryPending(ctx, runID, taskID, result.Err.Error(), nextRetry); err != nil {
			return fmt.Errorf("mark task retry pending: %w", err)
		}
		log.Printf("worker=%d task retry run=%s task=%s attempt=%d/%d backoff=%s", workerID, runID, taskID, spec.Attempt, spec.MaxAttempts, backoff)
		return nil
	}

	if err := r.repo.MarkTaskFailed(ctx, runID, taskID, result.Err.Error()); err != nil {
		return fmt.Errorf("mark task failed: %w", err)
	}
	log.Printf("worker=%d task failed run=%s task=%s attempt=%d/%d", workerID, runID, taskID, spec.Attempt, spec.MaxAttempts)
	return nil
}

func backoffDuration(attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}
	seconds := math.Pow(2, float64(attempt-1))
	if seconds > 300 {
		seconds = 300
	}
	return time.Duration(seconds) * time.Second
}
