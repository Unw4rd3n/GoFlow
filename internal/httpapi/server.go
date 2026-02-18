package httpapi

import (
	"context"
	"crypto/sha1"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"goflow/internal/config"
	"goflow/internal/executor"
	"goflow/internal/repository"
)

//go:embed assets/*
var assetsFS embed.FS

type Server struct {
	repo *repository.Repository
	cfg  config.Config
}

func NewServer(repo *repository.Repository, cfg config.Config) *Server {
	return &Server{repo: repo, cfg: cfg}
}

func (s *Server) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Get("/health", s.handleHealth)
	r.Handle("/metrics", promhttp.Handler())

	r.Get("/swagger", s.handleSwaggerUI)
	r.Get("/swagger/openapi.yaml", s.handleOpenAPI)

	if s.cfg.UIEnabled {
		sub, _ := fs.Sub(assetsFS, "assets")
		r.Handle("/ui/*", http.StripPrefix("/ui/", http.FileServer(http.FS(sub))))
		r.Get("/", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/ui/index.html", http.StatusTemporaryRedirect)
		})
	}

	r.Route("/pipelines", func(r chi.Router) {
		r.Post("/", s.handleCreatePipeline)
		r.Get("/", s.handleListPipelines)
		r.Get("/{pipelineID}", s.handleGetPipeline)
		r.Delete("/{pipelineID}", s.handleDeletePipeline)
		r.Post("/{pipelineID}/tasks", s.handleCreateTask)
		r.Get("/{pipelineID}/tasks", s.handleListTasks)
		r.Post("/{pipelineID}/runs", s.handleCreateRun)
		r.Get("/{pipelineID}/runs", s.handleListRunsByPipeline)
	})

	r.Route("/runs", func(r chi.Router) {
		r.Get("/{runID}", s.handleGetRun)
		r.Get("/{runID}/tasks", s.handleListRunTasks)
		r.Get("/{runID}/tasks/{taskID}/logs", s.handleListTaskLogs)
		r.Get("/{runID}/events", s.handleRunEvents)
	})

	return r
}

type createPipelineRequest struct {
	Name string `json:"name"`
}

type createTaskRequest struct {
	Name           string          `json:"name"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Deps           []uuid.UUID     `json:"deps"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds int             `json:"timeout_seconds"`
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "ts": time.Now().UTC()})
}

func (s *Server) handleSwaggerUI(w http.ResponseWriter, r *http.Request) {
	const page = `<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>GoFlow API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = () => {
      window.ui = SwaggerUIBundle({
        url: '/swagger/openapi.yaml',
        dom_id: '#swagger-ui'
      });
    };
  </script>
</body>
</html>`
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(page))
}

func (s *Server) handleOpenAPI(w http.ResponseWriter, r *http.Request) {
	data, err := assetsFS.ReadFile("assets/openapi.yaml")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "cannot read openapi spec")
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(data)
}

func (s *Server) handleCreatePipeline(w http.ResponseWriter, r *http.Request) {
	var req createPipelineRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json")
		return
	}
	if strings.TrimSpace(req.Name) == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}

	pipeline, err := s.repo.CreatePipeline(r.Context(), req.Name)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, pipeline)
}

func (s *Server) handleListPipelines(w http.ResponseWriter, r *http.Request) {
	pipelines, err := s.repo.ListPipelines(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, pipelines)
}

func (s *Server) handleGetPipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := parseUUIDPath(w, r, "pipelineID")
	if !ok {
		return
	}
	pipeline, err := s.repo.GetPipeline(r.Context(), pipelineID)
	if err != nil {
		if err == repository.ErrNotFound {
			writeError(w, http.StatusNotFound, "pipeline not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, pipeline)
}

func (s *Server) handleDeletePipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := parseUUIDPath(w, r, "pipelineID")
	if !ok {
		return
	}
	if err := s.repo.DeletePipeline(r.Context(), pipelineID); err != nil {
		if err == repository.ErrNotFound {
			writeError(w, http.StatusNotFound, "pipeline not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := parseUUIDPath(w, r, "pipelineID")
	if !ok {
		return
	}
	var req createTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json")
		return
	}

	if err := validateCreateTaskRequest(req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	task, err := s.repo.CreateTask(r.Context(), repository.CreateTaskInput{
		PipelineID:     pipelineID,
		Name:           req.Name,
		TaskType:       req.Type,
		Payload:        req.Payload,
		Deps:           req.Deps,
		MaxAttempts:    req.MaxAttempts,
		TimeoutSeconds: req.TimeoutSeconds,
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, task)
}

func validateCreateTaskRequest(req createTaskRequest) error {
	if strings.TrimSpace(req.Name) == "" {
		return errors.New("name is required")
	}
	if req.Type != "http" && req.Type != "shell" {
		return errors.New("type must be one of: http, shell")
	}
	if len(req.Payload) == 0 {
		return errors.New("payload is required")
	}

	switch req.Type {
	case "http":
		var p executor.HTTPPayload
		if err := json.Unmarshal(req.Payload, &p); err != nil {
			return fmt.Errorf("invalid http payload: %w", err)
		}
		if strings.TrimSpace(p.URL) == "" {
			return errors.New("payload.url is required")
		}
	case "shell":
		var p executor.ShellPayload
		if err := json.Unmarshal(req.Payload, &p); err != nil {
			return fmt.Errorf("invalid shell payload: %w", err)
		}
		if strings.TrimSpace(p.Cmd) == "" {
			return errors.New("payload.cmd is required")
		}
	}

	if req.MaxAttempts < 0 {
		return errors.New("max_attempts must be >= 0")
	}
	if req.TimeoutSeconds < 0 {
		return errors.New("timeout_seconds must be >= 0")
	}
	return nil
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := parseUUIDPath(w, r, "pipelineID")
	if !ok {
		return
	}
	tasks, err := s.repo.ListTasksByPipeline(r.Context(), pipelineID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

func (s *Server) handleCreateRun(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := parseUUIDPath(w, r, "pipelineID")
	if !ok {
		return
	}

	run, err := s.repo.CreateRun(r.Context(), pipelineID)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"run_id": run.ID, "status": run.Status})
}

func (s *Server) handleListRunsByPipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := parseUUIDPath(w, r, "pipelineID")
	if !ok {
		return
	}
	limit := parseLimit(r, 20)
	runs, err := s.repo.ListRunsByPipeline(r.Context(), pipelineID, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, runs)
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	runID, ok := parseUUIDPath(w, r, "runID")
	if !ok {
		return
	}
	run, err := s.repo.GetRun(r.Context(), runID)
	if err != nil {
		if err == repository.ErrNotFound {
			writeError(w, http.StatusNotFound, "run not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (s *Server) handleListRunTasks(w http.ResponseWriter, r *http.Request) {
	runID, ok := parseUUIDPath(w, r, "runID")
	if !ok {
		return
	}
	tasks, err := s.repo.ListRunTasks(r.Context(), runID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

func (s *Server) handleListTaskLogs(w http.ResponseWriter, r *http.Request) {
	runID, ok := parseUUIDPath(w, r, "runID")
	if !ok {
		return
	}
	taskID, ok := parseUUIDPath(w, r, "taskID")
	if !ok {
		return
	}
	limit := parseLimit(r, 200)
	logs, err := s.repo.ListTaskLogs(r.Context(), runID, taskID, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, logs)
}

func (s *Server) handleRunEvents(w http.ResponseWriter, r *http.Request) {
	runID, ok := parseUUIDPath(w, r, "runID")
	if !ok {
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ticker := time.NewTicker(s.cfg.SSEPollInterval)
	defer ticker.Stop()

	ctx := r.Context()
	lastHash := ""

	send := func(event string, data any) {
		payload, _ := json.Marshal(data)
		_, _ = fmt.Fprintf(w, "event: %s\n", event)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", payload)
		flusher.Flush()
	}

	send("hello", map[string]string{"status": "connected"})

	for {
		run, tasks, err := s.repo.GetRunSnapshot(ctx, runID)
		if err != nil {
			if err == repository.ErrNotFound {
				send("error", map[string]string{"error": "run not found"})
				return
			}
			send("error", map[string]string{"error": err.Error()})
			return
		}

		snapshot := map[string]any{
			"run":   run,
			"tasks": tasks,
			"ts":    time.Now().UTC(),
		}
		raw, _ := json.Marshal(snapshot)
		h := sha1.Sum(raw)
		hash := hex.EncodeToString(h[:])
		if hash != lastHash {
			lastHash = hash
			send("snapshot", snapshot)
		}

		if run.Status == "success" || run.Status == "failed" {
			send("done", map[string]string{"status": run.Status})
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func parseUUIDPath(w http.ResponseWriter, r *http.Request, key string) (uuid.UUID, bool) {
	raw := chi.URLParam(r, key)
	id, err := uuid.Parse(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid %s", key))
		return uuid.Nil, false
	}
	return id, true
}

func parseLimit(r *http.Request, fallback int) int {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}

func (s *Server) Run(ctx context.Context) error {
	httpServer := &http.Server{
		Addr:    s.cfg.HTTPAddr,
		Handler: s.Router(),
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- httpServer.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownGraceDelay)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
		return ctx.Err()
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
