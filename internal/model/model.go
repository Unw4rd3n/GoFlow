package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	RunStatusRunning = "running"
	RunStatusSuccess = "success"
	RunStatusFailed  = "failed"
)

const (
	TaskStatusPending = "pending"
	TaskStatusQueued  = "queued"
	TaskStatusRunning = "running"
	TaskStatusSuccess = "success"
	TaskStatusFailed  = "failed"
	TaskStatusSkipped = "skipped"
)

type Pipeline struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

type Task struct {
	ID             uuid.UUID       `json:"id"`
	PipelineID     uuid.UUID       `json:"pipeline_id"`
	Name           string          `json:"name"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	CreatedAt      time.Time       `json:"created_at"`
	Deps           []uuid.UUID     `json:"deps,omitempty"`
}

type Run struct {
	ID         uuid.UUID  `json:"id"`
	PipelineID uuid.UUID  `json:"pipeline_id"`
	Status     string     `json:"status"`
	CreatedAt  time.Time  `json:"created_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

type RunTask struct {
	RunID       uuid.UUID  `json:"run_id"`
	TaskID      uuid.UUID  `json:"task_id"`
	TaskName    string     `json:"task_name"`
	Status      string     `json:"status"`
	Attempt     int        `json:"attempt"`
	LastError   *string    `json:"last_error,omitempty"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	FinishedAt  *time.Time `json:"finished_at,omitempty"`
	NextRetryAt *time.Time `json:"next_retry_at,omitempty"`
}

type LogLine struct {
	ID     int64     `json:"id"`
	RunID  uuid.UUID `json:"run_id"`
	TaskID uuid.UUID `json:"task_id"`
	TS     time.Time `json:"ts"`
	Line   string    `json:"line"`
}
