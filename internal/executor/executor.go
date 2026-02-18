package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"
)

type HTTPPayload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

type ShellPayload struct {
	Cmd  string            `json:"cmd"`
	Args []string          `json:"args"`
	Env  map[string]string `json:"env"`
}

type Result struct {
	Lines []string
	Err   error
}

func Execute(ctx context.Context, taskType string, payload []byte, timeoutSeconds int) Result {
	if timeoutSeconds <= 0 {
		timeoutSeconds = 30
	}
	taskCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
	defer cancel()

	switch taskType {
	case "shell":
		return executeShell(taskCtx, payload)
	case "http":
		return executeHTTP(taskCtx, payload)
	default:
		return Result{Err: fmt.Errorf("unsupported task type: %s", taskType)}
	}
}

func executeShell(ctx context.Context, payload []byte) Result {
	var p ShellPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return Result{Err: fmt.Errorf("invalid shell payload: %w", err)}
	}
	if strings.TrimSpace(p.Cmd) == "" {
		return Result{Err: errors.New("shell cmd is required")}
	}

	cmd := exec.CommandContext(ctx, p.Cmd, p.Args...)
	cmd.Env = os.Environ()
	for k, v := range p.Env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, v))
	}

	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out

	err := cmd.Run()
	lines := sanitizeLines(out.String(), 4000)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return Result{
				Lines: append(lines, "task timed out"),
				Err:   fmt.Errorf("shell timeout after context deadline: %w", err),
			}
		}
		return Result{Lines: lines, Err: fmt.Errorf("shell command failed: %w", err)}
	}

	if len(lines) == 0 {
		lines = []string{"shell task finished with no output"}
	}
	return Result{Lines: lines}
}

func executeHTTP(ctx context.Context, payload []byte) Result {
	var p HTTPPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return Result{Err: fmt.Errorf("invalid http payload: %w", err)}
	}
	if strings.TrimSpace(p.URL) == "" {
		return Result{Err: errors.New("http url is required")}
	}
	method := strings.ToUpper(strings.TrimSpace(p.Method))
	if method == "" {
		method = http.MethodGet
	}

	req, err := http.NewRequestWithContext(ctx, method, p.URL, strings.NewReader(p.Body))
	if err != nil {
		return Result{Err: fmt.Errorf("build http request: %w", err)}
	}
	for k, v := range p.Headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return Result{Err: fmt.Errorf("http timeout: %w", err)}
		}
		return Result{Err: fmt.Errorf("execute http request: %w", err)}
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	line := fmt.Sprintf("HTTP %s %s -> %d", method, p.URL, resp.StatusCode)
	lines := []string{line}
	if len(body) > 0 {
		lines = append(lines, sanitizeLines(string(body), 4000)...)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Result{Lines: lines, Err: fmt.Errorf("http task failed with status %d", resp.StatusCode)}
	}
	return Result{Lines: lines}
}

func sanitizeLines(text string, maxChars int) []string {
	if len(text) > maxChars {
		text = text[:maxChars] + "..."
	}
	raw := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	lines := make([]string, 0, len(raw))
	for _, line := range raw {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		lines = append(lines, line)
	}
	return lines
}
