package queue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/dialer"
)

// ErrQueueClosed indicates the queue can no longer accept jobs.
var ErrQueueClosed = errors.New("queue closed")

// ManagerConfig encapsulates runtime settings for the queue manager.
type ManagerConfig struct {
	WorkerCount       int
	QueueSize         int
	AttemptInterval   time.Duration
	MaxAttemptWindow  time.Duration
	Dialers           []dialer.Entry
	CompletionTimeout time.Duration
}

type jobState struct {
	job           Job
	nextHostIndex int
	attemptNumber int
	deadline      time.Time
}

// Manager coordinates job scheduling and worker execution.
type Manager struct {
	logger     *log.Logger
	cfg        ManagerConfig
	executor   AttemptExecutor
	completion CompletionHandler

	jobs    chan *jobState
	closing chan struct{}
	closed  atomic.Bool

	jobIDSeed atomic.Uint64
}

var _ IngressQueue = (*Manager)(nil)

// NewManager constructs a Manager with the provided configuration.
func NewManager(cfg ManagerConfig, executor AttemptExecutor, completion CompletionHandler, logger *log.Logger) (*Manager, error) {
	if executor == nil {
		return nil, errors.New("attempt executor cannot be nil")
	}
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = 4
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 256
	}
	if cfg.AttemptInterval <= 0 {
		cfg.AttemptInterval = time.Minute
	}
	if cfg.MaxAttemptWindow < cfg.AttemptInterval {
		cfg.MaxAttemptWindow = 15 * time.Minute
	}
	if len(cfg.Dialers) == 0 {
		return nil, errors.New("dialer list cannot be empty")
	}
	if cfg.CompletionTimeout <= 0 {
		cfg.CompletionTimeout = 10 * time.Second
	}
	if logger == nil {
		logger = log.Default()
	}

	m := &Manager{
		logger:     logger,
		cfg:        cfg,
		executor:   executor,
		completion: completion,
		jobs:       make(chan *jobState, cfg.QueueSize),
		closing:    make(chan struct{}),
	}

	return m, nil
}

// Enqueue adds a job to the queue, assigning a unique ID when missing.
func (m *Manager) Enqueue(ctx context.Context, job Job) error {
	if job.Payload == nil {
		return errors.New("job payload cannot be nil")
	}

	if job.ID == "" {
		id := m.jobIDSeed.Add(1)
		job.ID = fmt.Sprintf("job-%d", id)
	}

	if job.ReceivedAt.IsZero() {
		job.ReceivedAt = time.Now().UTC()
	}

	if job.RecordingPath == "" {
		return errors.New("job recording path cannot be empty")
	}

	if m.closed.Load() {
		return ErrQueueClosed
	}

	state := &jobState{
		job:           job,
		nextHostIndex: 0,
		attemptNumber: 0,
		deadline:      job.ReceivedAt.Add(m.cfg.MaxAttemptWindow),
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.closing:
		return ErrQueueClosed
	case m.jobs <- state:
		return nil
	}
}

// Run starts the worker pool and blocks until the context is cancelled.
func (m *Manager) Run(ctx context.Context) {
	m.logger.Printf("queue manager starting with %d workers", m.cfg.WorkerCount)

	var wg sync.WaitGroup
	workerCtx, workerCancel := context.WithCancel(ctx)

	for i := 0; i < m.cfg.WorkerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			m.worker(workerCtx, workerID)
		}(i + 1)
	}

	<-ctx.Done()

	m.closed.Store(true)
	close(m.closing)
	workerCancel()

	wg.Wait()
	m.logger.Println("queue manager stopped")
}

func (m *Manager) worker(ctx context.Context, workerID int) {
	for {
		select {
		case <-ctx.Done():
			return
		case state := <-m.jobs:
			if state == nil {
				continue
			}
			m.processState(ctx, workerID, state)
		}
	}
}

func (m *Manager) processState(ctx context.Context, workerID int, state *jobState) {
	m.logger.Printf("worker-%d processing job %s (attempt #%d)", workerID, state.job.ID, state.attemptNumber+1)

	now := time.Now().UTC()
	if state.deadline.Before(now) {
		m.complete(state.job, Result{
			Success:   false,
			Retryable: false,
			Err:       fmt.Errorf("job %s exceeded deadline before attempts could start", state.job.ID),
			Attempts:  state.attemptNumber,
		})
		return
	}

	dialerCount := len(m.cfg.Dialers)
	for i := 0; i < dialerCount; i++ {
		select {
		case <-ctx.Done():
			return
		default:
		}

		hostIndex := (state.nextHostIndex + i) % dialerCount
		host := m.cfg.Dialers[hostIndex]

		state.attemptNumber++

		attempt := Attempt{
			Job:           state.job,
			Host:          host,
			HostIndex:     hostIndex,
			AttemptNumber: state.attemptNumber,
			Deadline:      state.deadline,
		}

		result := m.executor.Execute(ctx, attempt)
		result.Attempts = state.attemptNumber

		if result.Success {
			if result.ResolvedURL == "" {
				result.ResolvedURL = hostURL(host, state.job.RecordingPath)
			}
			m.complete(state.job, result)
			return
		}

		if !result.Retryable {
			m.complete(state.job, result)
			return
		}

		if time.Now().UTC().After(state.deadline) {
			m.complete(state.job, Result{
				Success:   false,
				Retryable: false,
				Err:       fmt.Errorf("job %s exceeded deadline after %d attempts", state.job.ID, state.attemptNumber),
				Attempts:  state.attemptNumber,
			})
			return
		}
	}

	state.nextHostIndex = (state.nextHostIndex + 1) % dialerCount

	if time.Now().UTC().Add(m.cfg.AttemptInterval).After(state.deadline) {
		m.complete(state.job, Result{
			Success:     false,
			Retryable:   false,
			ResolvedURL: "",
			Err:         fmt.Errorf("job %s deadline reached without success after %d attempts", state.job.ID, state.attemptNumber),
			Attempts:    state.attemptNumber,
		})
		return
	}

	m.scheduleRetry(ctx, state)
}

func (m *Manager) scheduleRetry(ctx context.Context, state *jobState) {
	wait := m.cfg.AttemptInterval
	m.logger.Printf("job %s scheduling retry after %s (attempts=%d)", state.job.ID, wait, state.attemptNumber)

	go func() {
		timer := time.NewTimer(wait)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return
		case <-m.closing:
			return
		case <-timer.C:
		}

		if ctx.Err() != nil || m.closed.Load() {
			return
		}

		select {
		case <-ctx.Done():
		case <-m.closing:
		case m.jobs <- state:
		}
	}()
}

func (m *Manager) complete(job Job, result Result) {
	status := "failed"
	if result.Success {
		status = "succeeded"
	}
	m.logger.Printf("job %s %s after %d attempts (resolved_url=%s, err=%v)", job.ID, status, result.Attempts, result.ResolvedURL, result.Err)

	if m.completion == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.CompletionTimeout)
	defer cancel()

	if err := m.completion.Handle(ctx, job, result); err != nil {
		m.logger.Printf("completion handler error for job %s: %v", job.ID, err)
	}
}

func hostURL(entry dialer.Entry, path string) string {
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		return path
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return fmt.Sprintf("https://%s%s", entry.Domain, path)
}
