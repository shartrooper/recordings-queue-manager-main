package queue_test

import (
	"context"
	"io"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/dialer"
	"github.com/theccdocs/recordings-queue-manager/internal/queue"
)

func TestManagerCompletesOnSuccess(t *testing.T) {
	dialers := []dialer.Entry{
		{Domain: "host1"},
		{Domain: "host2"},
		{Domain: "host3"},
	}

	executor := &stubExecutor{
		successHostIndex: 2,
	}
	completion := newCaptureCompletion()

	cfg := queue.ManagerConfig{
		WorkerCount:       2,
		QueueSize:         8,
		AttemptInterval:   100 * time.Millisecond,
		MaxAttemptWindow:  2 * time.Second,
		Dialers:           dialers,
		CompletionTimeout: time.Second,
	}

	logger := log.New(io.Discard, "", 0)
	manager, err := queue.NewManager(cfg, executor, completion, logger)
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		manager.Run(ctx)
	}()

	jobPayload := map[string]any{
		"recording_url": "/recordings/file.mp3",
	}
	job := queue.Job{
		Payload:       jobPayload,
		RecordingPath: "/recordings/file.mp3",
		ReceivedAt:    time.Now().UTC(),
	}

	if err := manager.Enqueue(context.Background(), job); err != nil {
		t.Fatalf("enqueue job: %v", err)
	}

	result, ok := completion.wait(750 * time.Millisecond)
	if !ok {
		t.Fatal("timeout waiting for completion")
	}
	if !result.Success {
		t.Fatalf("expected success result, got %+v", result)
	}

	cancel()
	<-runDone

	attempts := executor.snapshot()
	if len(attempts) != 3 {
		t.Fatalf("expected 3 attempts, got %d", len(attempts))
	}

	for i, attempt := range attempts {
		if attempt.HostIndex != i {
			t.Errorf("expected attempt %d to hit host index %d, got %d", i+1, i, attempt.HostIndex)
		}
	}
}

func TestManagerStopsAfterDeadline(t *testing.T) {
	dialers := []dialer.Entry{
		{Domain: "host1"},
		{Domain: "host2"},
	}

	executor := &stubExecutor{
		successHostIndex: -1, // never succeed
	}
	completion := newCaptureCompletion()

	cfg := queue.ManagerConfig{
		WorkerCount:       1,
		QueueSize:         4,
		AttemptInterval:   60 * time.Millisecond,
		MaxAttemptWindow:  140 * time.Millisecond,
		Dialers:           dialers,
		CompletionTimeout: time.Second,
	}

	logger := log.New(io.Discard, "", 0)
	manager, err := queue.NewManager(cfg, executor, completion, logger)
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		manager.Run(ctx)
	}()

	jobPayload := map[string]any{
		"recording_url": "/recordings/file.mp3",
	}
	job := queue.Job{
		Payload:       jobPayload,
		RecordingPath: "/recordings/file.mp3",
		ReceivedAt:    time.Now().UTC(),
	}

	if err := manager.Enqueue(context.Background(), job); err != nil {
		t.Fatalf("enqueue job: %v", err)
	}

	result, ok := completion.wait(600 * time.Millisecond)
	if !ok {
		t.Fatal("timeout waiting for completion")
	}
	if result.Success {
		t.Fatalf("expected failure result, got success: %+v", result)
	}
	if result.ResolvedURL != "" {
		t.Fatalf("expected empty resolved URL on failure, got %q", result.ResolvedURL)
	}

	cancel()
	<-runDone

	attempts := executor.snapshot()
	if len(attempts) < len(dialers) {
		t.Fatalf("expected at least %d attempts, got %d", len(dialers), len(attempts))
	}
}

type stubExecutor struct {
	mu               sync.Mutex
	attempts         []queue.Attempt
	successHostIndex int
}

func (s *stubExecutor) Execute(ctx context.Context, attempt queue.Attempt) queue.Result {
	s.mu.Lock()
	s.attempts = append(s.attempts, attempt)
	s.mu.Unlock()

	if attempt.HostIndex == s.successHostIndex && s.successHostIndex >= 0 {
		return queue.Result{
			Success:     true,
			Retryable:   false,
			ResolvedURL: "success-url",
			Attempts:    attempt.AttemptNumber,
		}
	}

	return queue.Result{
		Success:     false,
		Retryable:   true,
		ResolvedURL: "",
		Attempts:    attempt.AttemptNumber,
	}
}

func (s *stubExecutor) snapshot() []queue.Attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]queue.Attempt, len(s.attempts))
	copy(out, s.attempts)
	return out
}

type captureCompletion struct {
	mu     sync.Mutex
	result queue.Result
	done   chan queue.Result
}

func newCaptureCompletion() *captureCompletion {
	return &captureCompletion{
		done: make(chan queue.Result, 1),
	}
}

func (c *captureCompletion) Handle(ctx context.Context, job queue.Job, result queue.Result) error {
	c.mu.Lock()
	c.result = result
	c.mu.Unlock()

	select {
	case c.done <- result:
	default:
	}
	return nil
}

func (c *captureCompletion) wait(timeout time.Duration) (queue.Result, bool) {
	select {
	case res := <-c.done:
		return res, true
	case <-time.After(timeout):
		return queue.Result{}, false
	}
}

var _ queue.AttemptExecutor = (*stubExecutor)(nil)
var _ queue.CompletionHandler = (*captureCompletion)(nil)
