package httptransport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/theccdocs/recordings-queue-manager/internal/config"
	"github.com/theccdocs/recordings-queue-manager/internal/queue"
)

const (
	maxBodySize = 2 << 20 // 2 MiB
)

// Server exposes HTTP endpoints for enqueuing verification jobs.
type Server struct {
	cfg       config.Config
	queue     queue.IngressQueue
	logger    *log.Logger
	ensureLog func()
	httpSrv   *http.Server
	startOnce bool
}

// New creates a new HTTP server configured for ingress.
func New(cfg config.Config, q queue.IngressQueue, logger *log.Logger, ensureLog func()) *Server {
	if ensureLog == nil {
		ensureLog = func() {}
	}

	s := &Server{
		cfg:       cfg,
		queue:     q,
		logger:    logger,
		ensureLog: ensureLog,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/v1/jobs", s.handleEnqueue)

	s.httpSrv = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return s
}

// Start begins listening for HTTP requests and blocks until shutdown is triggered.
func (s *Server) Start(ctx context.Context) error {
	errCh := make(chan error, 1)

	go func() {
		s.logger.Printf("http server listening on %s", s.cfg.HTTPAddr)
		if err := s.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownGrace)
		defer cancel()
		if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("http shutdown: %w", err)
		}
		return nil
	case err := <-errCh:
		return err
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.ensureLog()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	s.ensureLog()
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ctx := r.Context()
	body := io.LimitReader(r.Body, maxBodySize)
	defer r.Body.Close()

	decoder := json.NewDecoder(body)
	decoder.UseNumber()

	var payload map[string]any
	if err := decoder.Decode(&payload); err != nil {
		http.Error(w, fmt.Sprintf("invalid JSON payload: %v", err), http.StatusBadRequest)
		return
	}

	rawRecordingURL, ok := payload["recording_url"]
	if !ok {
		http.Error(w, "missing recording_url field", http.StatusBadRequest)
		return
	}

	recordingPath, ok := rawRecordingURL.(string)
	if !ok {
		http.Error(w, "recording_url must be a string", http.StatusBadRequest)
		return
	}

	job := queue.Job{
		Payload:       payload,
		RecordingPath: recordingPath,
		ReceivedAt:    time.Now().UTC(),
	}

	if err := s.queue.Enqueue(ctx, job); err != nil {
		s.logger.Printf("failed to enqueue job: %v", err)
		http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
}
