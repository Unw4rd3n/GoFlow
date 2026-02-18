package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"goflow/internal/model"
)

var ErrNotFound = errors.New("not found")

type Repository struct {
	db *pgxpool.Pool
}

func New(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

type CreateTaskInput struct {
	PipelineID     uuid.UUID
	Name           string
	TaskType       string
	Payload        []byte
	Deps           []uuid.UUID
	MaxAttempts    int
	TimeoutSeconds int
}

type ReadyTask struct {
	RunID  uuid.UUID
	TaskID uuid.UUID
}

type ExecutionSpec struct {
	RunID          uuid.UUID
	TaskID         uuid.UUID
	TaskType       string
	Payload        []byte
	MaxAttempts    int
	TimeoutSeconds int
	Attempt        int
}

func (r *Repository) CreatePipeline(ctx context.Context, name string) (*model.Pipeline, error) {
	var p model.Pipeline
	err := r.db.QueryRow(ctx, `
		INSERT INTO pipelines(name)
		VALUES ($1)
		RETURNING id, name, created_at`, name).Scan(&p.ID, &p.Name, &p.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("insert pipeline: %w", err)
	}
	return &p, nil
}

func (r *Repository) ListPipelines(ctx context.Context) ([]model.Pipeline, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, name, created_at
		FROM pipelines
		ORDER BY created_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	defer rows.Close()

	pipelines := make([]model.Pipeline, 0)
	for rows.Next() {
		var p model.Pipeline
		if err := rows.Scan(&p.ID, &p.Name, &p.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan pipeline: %w", err)
		}
		pipelines = append(pipelines, p)
	}
	return pipelines, rows.Err()
}

func (r *Repository) GetPipeline(ctx context.Context, id uuid.UUID) (*model.Pipeline, error) {
	var p model.Pipeline
	err := r.db.QueryRow(ctx, `
		SELECT id, name, created_at
		FROM pipelines
		WHERE id = $1`, id).Scan(&p.ID, &p.Name, &p.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	return &p, nil
}

func (r *Repository) DeletePipeline(ctx context.Context, id uuid.UUID) error {
	tag, err := r.db.Exec(ctx, `DELETE FROM pipelines WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete pipeline: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *Repository) CreateTask(ctx context.Context, in CreateTaskInput) (*model.Task, error) {
	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin tx create task: %w", err)
	}
	defer tx.Rollback(ctx)

	var pipelineExists int
	if err := tx.QueryRow(ctx, `SELECT 1 FROM pipelines WHERE id = $1`, in.PipelineID).Scan(&pipelineExists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("pipeline not found")
		}
		return nil, fmt.Errorf("check pipeline exists: %w", err)
	}

	if len(in.Deps) > 0 {
		var count int
		err := tx.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM tasks
			WHERE pipeline_id = $1 AND id = ANY($2)
		`, in.PipelineID, in.Deps).Scan(&count)
		if err != nil {
			return nil, fmt.Errorf("check deps: %w", err)
		}
		if count != len(in.Deps) {
			return nil, fmt.Errorf("some deps do not belong to pipeline")
		}
	}

	maxAttempts := in.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	timeoutSeconds := in.TimeoutSeconds
	if timeoutSeconds <= 0 {
		timeoutSeconds = 30
	}

	var task model.Task
	err = tx.QueryRow(ctx, `
		INSERT INTO tasks (pipeline_id, name, type, payload, max_attempts, timeout_seconds)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING id, pipeline_id, name, type, payload, max_attempts, timeout_seconds, created_at
	`, in.PipelineID, in.Name, in.TaskType, in.Payload, maxAttempts, timeoutSeconds).
		Scan(&task.ID, &task.PipelineID, &task.Name, &task.Type, &task.Payload, &task.MaxAttempts, &task.TimeoutSeconds, &task.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("insert task: %w", err)
	}

	if len(in.Deps) > 0 {
		for _, depID := range in.Deps {
			if depID == task.ID {
				return nil, fmt.Errorf("task cannot depend on itself")
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO task_deps(task_id, depends_on_task_id)
				VALUES ($1, $2)
			`, task.ID, depID); err != nil {
				return nil, fmt.Errorf("insert task dep: %w", err)
			}
		}
		task.Deps = in.Deps
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit create task: %w", err)
	}
	return &task, nil
}

func (r *Repository) ListTasksByPipeline(ctx context.Context, pipelineID uuid.UUID) ([]model.Task, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, pipeline_id, name, type, payload, max_attempts, timeout_seconds, created_at
		FROM tasks
		WHERE pipeline_id = $1
		ORDER BY created_at ASC`, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	tasks := make([]model.Task, 0)
	taskIDs := make([]uuid.UUID, 0)
	for rows.Next() {
		var t model.Task
		if err := rows.Scan(&t.ID, &t.PipelineID, &t.Name, &t.Type, &t.Payload, &t.MaxAttempts, &t.TimeoutSeconds, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}
		tasks = append(tasks, t)
		taskIDs = append(taskIDs, t.ID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return tasks, nil
	}

	depRows, err := r.db.Query(ctx, `
		SELECT task_id, depends_on_task_id
		FROM task_deps
		WHERE task_id = ANY($1)
	`, taskIDs)
	if err != nil {
		return nil, fmt.Errorf("list task deps: %w", err)
	}
	defer depRows.Close()

	depMap := make(map[uuid.UUID][]uuid.UUID)
	for depRows.Next() {
		var taskID uuid.UUID
		var depID uuid.UUID
		if err := depRows.Scan(&taskID, &depID); err != nil {
			return nil, fmt.Errorf("scan dep row: %w", err)
		}
		depMap[taskID] = append(depMap[taskID], depID)
	}
	if err := depRows.Err(); err != nil {
		return nil, err
	}

	for i := range tasks {
		tasks[i].Deps = depMap[tasks[i].ID]
	}

	return tasks, nil
}

func (r *Repository) CreateRun(ctx context.Context, pipelineID uuid.UUID) (*model.Run, error) {
	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin tx create run: %w", err)
	}
	defer tx.Rollback(ctx)

	var run model.Run
	err = tx.QueryRow(ctx, `
		INSERT INTO runs(pipeline_id, status)
		VALUES($1, 'running')
		RETURNING id, pipeline_id, status, created_at, finished_at
	`, pipelineID).Scan(&run.ID, &run.PipelineID, &run.Status, &run.CreatedAt, &run.FinishedAt)
	if err != nil {
		return nil, fmt.Errorf("insert run: %w", err)
	}

	tag, err := tx.Exec(ctx, `
		INSERT INTO run_tasks(run_id, task_id, status)
		SELECT $1, id, 'pending'
		FROM tasks
		WHERE pipeline_id = $2
	`, run.ID, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("insert run tasks: %w", err)
	}

	if tag.RowsAffected() == 0 {
		err = tx.QueryRow(ctx, `
			UPDATE runs
			SET status = 'success', finished_at = NOW()
			WHERE id = $1
			RETURNING status, finished_at
		`, run.ID).Scan(&run.Status, &run.FinishedAt)
		if err != nil {
			return nil, fmt.Errorf("finish empty run: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit create run: %w", err)
	}
	return &run, nil
}

func (r *Repository) GetRun(ctx context.Context, runID uuid.UUID) (*model.Run, error) {
	var run model.Run
	err := r.db.QueryRow(ctx, `
		SELECT id, pipeline_id, status, created_at, finished_at
		FROM runs
		WHERE id = $1
	`, runID).Scan(&run.ID, &run.PipelineID, &run.Status, &run.CreatedAt, &run.FinishedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get run: %w", err)
	}
	return &run, nil
}

func (r *Repository) ListRunTasks(ctx context.Context, runID uuid.UUID) ([]model.RunTask, error) {
	rows, err := r.db.Query(ctx, `
		SELECT rt.run_id, rt.task_id, t.name, rt.status, rt.attempt, rt.last_error, rt.started_at, rt.finished_at, rt.next_retry_at
		FROM run_tasks rt
		JOIN tasks t ON t.id = rt.task_id
		WHERE rt.run_id = $1
		ORDER BY t.created_at ASC
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("list run tasks: %w", err)
	}
	defer rows.Close()

	items := make([]model.RunTask, 0)
	for rows.Next() {
		var rt model.RunTask
		if err := rows.Scan(&rt.RunID, &rt.TaskID, &rt.TaskName, &rt.Status, &rt.Attempt, &rt.LastError, &rt.StartedAt, &rt.FinishedAt, &rt.NextRetryAt); err != nil {
			return nil, fmt.Errorf("scan run task: %w", err)
		}
		items = append(items, rt)
	}
	return items, rows.Err()
}

func (r *Repository) ListTaskLogs(ctx context.Context, runID, taskID uuid.UUID, limit int) ([]model.LogLine, error) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}

	rows, err := r.db.Query(ctx, `
		SELECT id, run_id, task_id, ts, line
		FROM logs
		WHERE run_id = $1 AND task_id = $2
		ORDER BY id DESC
		LIMIT $3
	`, runID, taskID, limit)
	if err != nil {
		return nil, fmt.Errorf("list logs: %w", err)
	}
	defer rows.Close()

	logs := make([]model.LogLine, 0)
	for rows.Next() {
		var l model.LogLine
		if err := rows.Scan(&l.ID, &l.RunID, &l.TaskID, &l.TS, &l.Line); err != nil {
			return nil, fmt.Errorf("scan log: %w", err)
		}
		logs = append(logs, l)
	}
	return logs, rows.Err()
}

func (r *Repository) ListRunsByPipeline(ctx context.Context, pipelineID uuid.UUID, limit int) ([]model.Run, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := r.db.Query(ctx, `
		SELECT id, pipeline_id, status, created_at, finished_at
		FROM runs
		WHERE pipeline_id = $1
		ORDER BY created_at DESC
		LIMIT $2
	`, pipelineID, limit)
	if err != nil {
		return nil, fmt.Errorf("list runs by pipeline: %w", err)
	}
	defer rows.Close()

	items := make([]model.Run, 0)
	for rows.Next() {
		var run model.Run
		if err := rows.Scan(&run.ID, &run.PipelineID, &run.Status, &run.CreatedAt, &run.FinishedAt); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		items = append(items, run)
	}
	return items, rows.Err()
}

func (r *Repository) FindReadyRunTasks(ctx context.Context, limit int) ([]ReadyTask, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := r.db.Query(ctx, `
		SELECT rt.run_id, rt.task_id
		FROM run_tasks rt
		JOIN runs r ON r.id = rt.run_id
		WHERE r.status = 'running'
		  AND rt.status = 'pending'
		  AND (rt.next_retry_at IS NULL OR rt.next_retry_at <= NOW())
		  AND NOT EXISTS (
		    SELECT 1
		    FROM task_deps td
		    JOIN run_tasks dep
		      ON dep.run_id = rt.run_id
		     AND dep.task_id = td.depends_on_task_id
		    WHERE td.task_id = rt.task_id
		      AND dep.status <> 'success'
		  )
		ORDER BY rt.run_id
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("find ready run tasks: %w", err)
	}
	defer rows.Close()

	items := make([]ReadyTask, 0)
	for rows.Next() {
		var item ReadyTask
		if err := rows.Scan(&item.RunID, &item.TaskID); err != nil {
			return nil, fmt.Errorf("scan ready run task: %w", err)
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (r *Repository) MarkTaskQueued(ctx context.Context, runID, taskID uuid.UUID) (bool, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE run_tasks
		SET status = 'queued'
		WHERE run_id = $1
		  AND task_id = $2
		  AND status = 'pending'
	`, runID, taskID)
	if err != nil {
		return false, fmt.Errorf("mark task queued: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Repository) RevertQueuedToPending(ctx context.Context, runID, taskID uuid.UUID) error {
	_, err := r.db.Exec(ctx, `
		UPDATE run_tasks
		SET status = 'pending'
		WHERE run_id = $1
		  AND task_id = $2
		  AND status = 'queued'
	`, runID, taskID)
	if err != nil {
		return fmt.Errorf("revert task to pending: %w", err)
	}
	return nil
}

func (r *Repository) MarkBlockedTasksSkipped(ctx context.Context) (int64, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE run_tasks rt
		SET status = 'skipped',
		    finished_at = NOW(),
		    last_error = 'skipped: dependency failed'
		FROM runs r
		WHERE r.id = rt.run_id
		  AND r.status = 'running'
		  AND rt.status = 'pending'
		  AND EXISTS (
		      SELECT 1
		      FROM task_deps td
		      JOIN run_tasks dep
		        ON dep.run_id = rt.run_id
		       AND dep.task_id = td.depends_on_task_id
		      WHERE td.task_id = rt.task_id
		        AND dep.status IN ('failed', 'skipped')
		  )
	`)
	if err != nil {
		return 0, fmt.Errorf("mark blocked tasks skipped: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (r *Repository) FinalizeRuns(ctx context.Context) (int64, error) {
	rows, err := r.db.Query(ctx, `
		SELECT r.id,
		       COUNT(*) FILTER (WHERE rt.status = 'failed') AS failed_count,
		       COUNT(*) FILTER (WHERE rt.status IN ('pending', 'queued', 'running')) AS active_count
		FROM runs r
		JOIN run_tasks rt ON rt.run_id = r.id
		WHERE r.status = 'running'
		GROUP BY r.id
	`)
	if err != nil {
		return 0, fmt.Errorf("query running runs for finalize: %w", err)
	}
	defer rows.Close()

	var updated int64
	for rows.Next() {
		var runID uuid.UUID
		var failedCount int64
		var activeCount int64
		if err := rows.Scan(&runID, &failedCount, &activeCount); err != nil {
			return updated, fmt.Errorf("scan finalize row: %w", err)
		}
		if activeCount > 0 {
			continue
		}

		status := model.RunStatusSuccess
		if failedCount > 0 {
			status = model.RunStatusFailed
		}
		tag, err := r.db.Exec(ctx, `
			UPDATE runs
			SET status = $2,
			    finished_at = NOW()
			WHERE id = $1
			  AND status = 'running'
		`, runID, status)
		if err != nil {
			return updated, fmt.Errorf("update run status: %w", err)
		}
		updated += tag.RowsAffected()
	}
	if err := rows.Err(); err != nil {
		return updated, err
	}

	return updated, nil
}

func (r *Repository) ClaimQueuedTask(ctx context.Context, runID, taskID uuid.UUID) (bool, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE run_tasks rt
		SET status = 'running',
		    attempt = rt.attempt + 1,
		    started_at = NOW(),
		    finished_at = NULL,
		    next_retry_at = NULL
		FROM runs r
		WHERE rt.run_id = $1
		  AND rt.task_id = $2
		  AND rt.status = 'queued'
		  AND r.id = rt.run_id
		  AND r.status = 'running'
	`, runID, taskID)
	if err != nil {
		return false, fmt.Errorf("claim queued task: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Repository) GetExecutionSpec(ctx context.Context, runID, taskID uuid.UUID) (*ExecutionSpec, error) {
	var spec ExecutionSpec
	err := r.db.QueryRow(ctx, `
		SELECT rt.run_id, rt.task_id, t.type, t.payload, t.max_attempts, t.timeout_seconds, rt.attempt
		FROM run_tasks rt
		JOIN tasks t ON t.id = rt.task_id
		JOIN runs r ON r.id = rt.run_id
		WHERE rt.run_id = $1
		  AND rt.task_id = $2
		  AND rt.status = 'running'
		  AND r.status = 'running'
	`, runID, taskID).
		Scan(&spec.RunID, &spec.TaskID, &spec.TaskType, &spec.Payload, &spec.MaxAttempts, &spec.TimeoutSeconds, &spec.Attempt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get execution spec: %w", err)
	}
	return &spec, nil
}

func (r *Repository) MarkTaskSuccess(ctx context.Context, runID, taskID uuid.UUID) error {
	_, err := r.db.Exec(ctx, `
		UPDATE run_tasks
		SET status = 'success',
		    finished_at = NOW(),
		    last_error = NULL,
		    next_retry_at = NULL
		WHERE run_id = $1
		  AND task_id = $2
		  AND status = 'running'
	`, runID, taskID)
	if err != nil {
		return fmt.Errorf("mark task success: %w", err)
	}
	return nil
}

func (r *Repository) MarkTaskRetryPending(ctx context.Context, runID, taskID uuid.UUID, errText string, nextRetryAt time.Time) error {
	_, err := r.db.Exec(ctx, `
		UPDATE run_tasks
		SET status = 'pending',
		    finished_at = NOW(),
		    last_error = $3,
		    next_retry_at = $4
		WHERE run_id = $1
		  AND task_id = $2
		  AND status = 'running'
	`, runID, taskID, errText, nextRetryAt)
	if err != nil {
		return fmt.Errorf("mark task retry pending: %w", err)
	}
	return nil
}

func (r *Repository) MarkTaskFailed(ctx context.Context, runID, taskID uuid.UUID, errText string) error {
	_, err := r.db.Exec(ctx, `
		UPDATE run_tasks
		SET status = 'failed',
		    finished_at = NOW(),
		    last_error = $3,
		    next_retry_at = NULL
		WHERE run_id = $1
		  AND task_id = $2
		  AND status = 'running'
	`, runID, taskID, errText)
	if err != nil {
		return fmt.Errorf("mark task failed: %w", err)
	}
	return nil
}

func (r *Repository) AppendLogs(ctx context.Context, runID, taskID uuid.UUID, lines []string) error {
	if len(lines) == 0 {
		return nil
	}

	batch := &pgx.Batch{}
	queued := 0
	for _, line := range lines {
		if line == "" {
			continue
		}
		batch.Queue(`
			INSERT INTO logs(run_id, task_id, line)
			VALUES($1, $2, $3)
		`, runID, taskID, line)
		queued++
	}
	if queued == 0 {
		return nil
	}

	br := r.db.SendBatch(ctx, batch)
	defer br.Close()
	for i := 0; i < queued; i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("append log line: %w", err)
		}
	}
	return nil
}

func (r *Repository) GetRunSnapshot(ctx context.Context, runID uuid.UUID) (*model.Run, []model.RunTask, error) {
	run, err := r.GetRun(ctx, runID)
	if err != nil {
		return nil, nil, err
	}
	tasks, err := r.ListRunTasks(ctx, runID)
	if err != nil {
		return nil, nil, err
	}
	return run, tasks, nil
}
